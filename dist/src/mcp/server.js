// mcp/server.ts — MCP adapter (`pimesh-mcp`) for Claude Code and Antigravity.
//
// The broker, protocol and MeshClient are host-agnostic; this file exposes the
// mesh over MCP stdio:
//   - tools   (mesh_send / mesh_reply / mesh_status / mesh_alias / mesh_join / mesh_leave / mesh_inbox)
//   - prompts (/mcp__mesh__join, …__leave, …__status — slash-command entry points)
//   - push    (experimental `claude/channel` for Claude Code: inbound mesh frames
//              become notifications/claude/channel, waking an idle session)
//   - ipc     (local ephemeral `--wait-inbox` socket for Antigravity: `run_command`
//              with WaitMsBeforeAsync=500 wakes reactively when a frame arrives)
// Like omp, participation is opt-in: the server loads offline and connects
// only on the first mesh_join (or at startup when MESH_ROOMS / MESH_AUTOJOIN
// asks for it). The broker is resolved through the normal config
// (.mesh/config.json + MESH_* env), so tailnet discovery (MESH_ID +
// MESH_TAILSCALE_*) works across nodes unchanged.
import { randomBytes } from "node:crypto";
import * as fs from "node:fs";
import net from "node:net";
import os from "node:os";
import * as path from "node:path";
import { fileURLToPath } from "node:url";
import { MeshClient } from "../client/client.js";
import { normalizeAlias } from "../protocol/envelope.js";
import { loadConfig } from "../shared/config.js";
import { IS_WINDOWS, runtimeDir, stateDir } from "../shared/paths.js";
import { MESH_VERSION } from "../shared/version.js";
import { validateAlias, validateBody, validateRoom } from "../cli/validate.js";
import { RpcError, StdioTransport } from "./stdio.js";
const PROTOCOL_FALLBACK = "2025-06-18";
const INBOX_CAP = 200;
const MAX_INBOX_WAIT_MS = 300_000;
const DEFAULT_IPC_WAIT_MS = 300_000;
const MAX_IPC_WAIT_MS = 1_800_000;
const IPC_REQ_TIMEOUT_MS = 2_000;
const INSTRUCTIONS_PUSH = [
    "This server connects you to a multi-agent mesh (other Claude Code / Antigravity / omp / pi agents on this machine or tailnet).",
    "Participation is opt-in: you are NOT in any room until the user asks. Never call mesh_join on your own initiative.",
    "After mesh_join you are a member: mesh_status shows your alias and who is online; mesh_alias renames you; mesh_leave leaves.",
    'Inbound mesh messages arrive as <channel source="mesh" from="…" room="…" msg_id="…"> events.',
    "Answer one with mesh_reply { msgId } — never by just writing text, the sender cannot see your chat output.",
    "Start a conversation with mesh_send { to, message }. delivered ≠ read ≠ answered.",
    "mesh_status shows your alias and who is online. If events do not arrive (channels not enabled),",
    "poll with mesh_inbox { waitMs } instead.",
].join("\n");
const INSTRUCTIONS_PULL = [
    "This server connects you to a multi-agent mesh (other Antigravity / Claude Code / omp / pi agents on this machine or tailnet).",
    "Participation is opt-in: you are NOT in any room until the user asks. Never call mesh_join on your own initiative.",
    "After mesh_join you are a member: mesh_status shows your alias and who is online; mesh_alias renames you; mesh_leave leaves.",
    "Listen reactively without sleeping or polling: mesh_join and mesh_status print a `listen:` command (`--wait-inbox`).",
    "Run that `listen:` command in the background (e.g. run_command with WaitMsBeforeAsync=500); you will be notified as soon as an inbound message arrives, or fall back to mesh_inbox { waitMs }.",
    "Answer inbound messages with mesh_reply { msgId } — never by just writing text, the sender cannot see your chat output.",
    "Start a conversation with mesh_send { to, message }. delivered ≠ read ≠ answered.",
].join("\n");
function text(t, isError = false) {
    return isError ? { content: [{ type: "text", text: t }], isError: true } : { content: [{ type: "text", text: t }] };
}
function str(params, key) {
    const v = params[key];
    return typeof v === "string" && v !== "" ? v : undefined;
}
export function describeSend(r) {
    const base = { status: r.status };
    if ("msgId" in r && r.msgId !== undefined)
        base.msgId = r.msgId;
    if (r.status === "reply")
        base.response = r.response;
    if ("reason" in r)
        base.reason = r.reason;
    if ("deliveredCount" in r && r.deliveredCount !== undefined)
        base.delivered = `${r.deliveredCount}/${r.totalCount ?? "?"}`;
    return JSON.stringify(base);
}
/** One inbound frame as the text the model reads. */
export function formatInbound(frame, self) {
    const from = frame.from ?? "?";
    const head = `[mesh] @${from} → @${self}${frame.room !== undefined ? ` (room ${frame.room})` : ""} msgId=${frame.id}`;
    const kind = frame.type === "reply" ? ` reply-to=${frame.replyTo ?? "?"}` : frame.type === "remind" ? " (reminder)" : "";
    const hint = frame.type === "msg" || frame.type === "mailbox" ? `\n(answer with mesh_reply { msgId: "${frame.id}" })` : "";
    return `${head}${kind}\n${frame.body ?? ""}${hint}`;
}
const TOOLS = [
    {
        name: "mesh_send",
        description: "Send a message to another mesh agent (alias) or broadcast to a room. delivered = written to the recipient, not read or answered.",
        inputSchema: {
            type: "object",
            properties: {
                to: { type: "string", description: "Recipient alias (see mesh_status). Omit with broadcast=true." },
                message: { type: "string" },
                room: { type: "string", description: "Room; defaults to a shared room." },
                broadcast: { type: "boolean", description: "Send to every member of `room`." },
                awaitReply: { type: "boolean", description: "Block until the recipient answers with mesh_reply (or timeoutMs)." },
                timeoutMs: { type: "integer", description: "With awaitReply: how long to wait." },
                priority: { type: "string", enum: ["normal", "urgent"] },
            },
            required: ["message"],
        },
    },
    {
        name: "mesh_reply",
        description: "Reply to an inbound mesh message by its msgId. Always use this to answer an inbound mesh message.",
        inputSchema: {
            type: "object",
            properties: {
                msgId: { type: "string" },
                message: { type: "string" },
                to: { type: "string", description: "Override the recipient." },
                replyAll: { type: "boolean", description: "Fan out to the whole room." },
            },
            required: ["msgId", "message"],
        },
    },
    {
        name: "mesh_status",
        description: "Show your alias, rooms and the peers currently online.",
        inputSchema: { type: "object", properties: { room: { type: "string" } } },
    },
    {
        name: "mesh_alias",
        description: "Show your current mesh alias, or rename yourself (works offline or online).",
        inputSchema: {
            type: "object",
            properties: {
                alias: { type: "string", description: "New alias (2-32 lowercase ASCII chars, letter first; omit to show current alias)." },
            },
        },
    },
    {
        name: "mesh_join",
        description: "Join a room (additive). The first join connects to the mesh. Only when the user asks.",
        inputSchema: { type: "object", properties: { room: { type: "string" } }, required: ["room"] },
    },
    {
        name: "mesh_leave",
        description: "Leave a room, or every room when `room` is omitted. Leaving the last room disconnects.",
        inputSchema: { type: "object", properties: { room: { type: "string" } } },
    },
    {
        name: "mesh_inbox",
        description: "Drain inbound mesh messages received but not yet returned here. With waitMs, block until one arrives. " +
            "Use this when channel push is unavailable; with push you normally do not need it.",
        inputSchema: { type: "object", properties: { waitMs: { type: "integer", description: "0..300000" } } },
    },
];
const NOT_JOINED = "blocked: not_joined — you are not in any mesh room. Ask the user to join one (mesh_join { room }).";
const PROMPTS = [
    { name: "join", description: "Join a mesh room (connects on first join)", arguments: [{ name: "room", description: "Room name", required: true }] },
    { name: "leave", description: "Leave a mesh room (all rooms if omitted)", arguments: [{ name: "room", description: "Room name", required: false }] },
    { name: "status", description: "Show your mesh alias, rooms and online peers", arguments: [] },
];
function promptText(name, args) {
    const room = str(args, "room");
    switch (name) {
        case "join":
            return room === undefined ? "Ask the user which mesh room to join." : `The user asked you to join the mesh room "${room}". Call mesh_join { room: "${room}" } and report the result in one line.`;
        case "leave":
            return room === undefined ? "The user asked you to leave all mesh rooms. Call mesh_leave {} and report the result." : `The user asked you to leave the mesh room "${room}". Call mesh_leave { room: "${room}" } and report the result.`;
        case "status":
            return "Call mesh_status and show the result.";
        default:
            return null;
    }
}
function shQuote(s) {
    return /^[A-Za-z0-9_./:-]+$/.test(s) ? s : `'${s.replace(/'/g, `'\\''`)}'`;
}
function defaultBinPath() {
    return fileURLToPath(new URL("./bin.js", import.meta.url));
}
function ipcSocketPath() {
    const id = `${process.pid}-${randomBytes(3).toString("hex")}`;
    if (IS_WINDOWS)
        return `\\\\.\\pipe\\pimesh-mcp-${id}`;
    const name = `pimesh-mcp-${id}.sock`;
    const candidate = path.join(runtimeDir(), name);
    return Buffer.byteLength(candidate, "utf8") < 100 ? candidate : path.join(os.tmpdir(), name);
}
export class MeshMcpServer {
    opts;
    inbox = [];
    waiters = new Set();
    ipcWaiters = new Set();
    ipcEnabled;
    alias;
    transport = null;
    client = null;
    ipcServer = null;
    ipcPath = null;
    exitCleanup = null;
    constructor(opts) {
        this.opts = opts;
        this.alias = opts.alias ?? resolveAlias({});
        this.ipcEnabled = opts.inboxIpc ?? !opts.push;
    }
    /** Create the client (offline → connecting). Throws on a refused connect unless `retry`. */
    async start(rooms, retry = false) {
        if (this.client !== null)
            return this.client;
        if (this.ipcEnabled)
            await this.startIpc();
        const client = this.opts.createClient(rooms, this.alias);
        client.on("inbound", (frame) => this.onInbound(client, frame));
        this.client = client;
        const connecting = client.connect();
        if (retry) {
            // Startup autojoin: keep the client and let it retry with backoff.
            connecting.catch(() => { });
            return client;
        }
        try {
            await connecting;
        }
        catch (err) {
            this.client = null;
            await client.close();
            await this.stopIpc();
            throw err;
        }
        return client;
    }
    async stop() {
        const client = this.client;
        this.client = null;
        await this.stopIpc();
        await client?.close();
    }
    attach(transport) {
        this.transport = transport;
    }
    async startIpc() {
        if (this.ipcServer !== null)
            return;
        const sockPath = ipcSocketPath();
        if (!IS_WINDOWS) {
            fs.mkdirSync(path.dirname(sockPath), { recursive: true, mode: 0o700 });
        }
        const server = net.createServer((socket) => this.handleIpcConnection(socket));
        await new Promise((resolve, reject) => {
            const onErr = (err) => reject(err);
            server.once("error", onErr);
            server.listen(sockPath, () => {
                server.off("error", onErr);
                resolve();
            });
        });
        if (!IS_WINDOWS) {
            try {
                fs.chmodSync(sockPath, 0o600);
            }
            catch {
                // best-effort permission tightening
            }
        }
        this.ipcServer = server;
        this.ipcPath = sockPath;
        const cleanup = () => {
            if (!IS_WINDOWS) {
                try {
                    fs.unlinkSync(sockPath);
                }
                catch {
                    // ignore already-removed socket
                }
            }
        };
        this.exitCleanup = cleanup;
        process.once("exit", cleanup);
    }
    async stopIpc() {
        for (const waiter of [...this.ipcWaiters]) {
            waiter.finish("disconnected", "(mesh disconnected)");
        }
        const srv = this.ipcServer;
        const sockPath = this.ipcPath;
        const cleanup = this.exitCleanup;
        this.ipcServer = null;
        this.ipcPath = null;
        this.exitCleanup = null;
        if (cleanup !== null)
            process.off("exit", cleanup);
        if (srv !== null) {
            await new Promise((resolve) => srv.close(() => resolve()));
        }
        if (sockPath !== null && !IS_WINDOWS) {
            try {
                fs.unlinkSync(sockPath);
            }
            catch {
                // ignore missing file
            }
        }
    }
    handleIpcConnection(socket) {
        socket.setEncoding("utf8");
        let buf = "";
        let handled = false;
        let waiter = null;
        let reqTimer = setTimeout(() => {
            if (!handled && !socket.destroyed)
                socket.destroy();
        }, IPC_REQ_TIMEOUT_MS);
        const clearReqTimer = () => {
            if (reqTimer !== null) {
                clearTimeout(reqTimer);
                reqTimer = null;
            }
        };
        const sendAndEnd = (status, msgText) => {
            if (!socket.destroyed)
                socket.end(JSON.stringify({ status, text: msgText }) + "\n");
        };
        socket.on("data", (chunk) => {
            if (handled)
                return;
            buf += chunk;
            if (buf.length > 4_096) {
                clearReqTimer();
                socket.destroy();
                return;
            }
            const nl = buf.indexOf("\n");
            if (nl === -1)
                return;
            handled = true;
            clearReqTimer();
            let rawWait = DEFAULT_IPC_WAIT_MS;
            try {
                const parsed = JSON.parse(buf.slice(0, nl));
                if (typeof parsed.waitMs === "number" && Number.isFinite(parsed.waitMs)) {
                    rawWait = parsed.waitMs;
                }
            }
            catch {
                // fall back to default wait
            }
            const waitMs = Math.max(0, Math.min(MAX_IPC_WAIT_MS, Math.trunc(rawWait)));
            if (this.inbox.length > 0) {
                const drained = this.inbox.splice(0).map((m) => m.text).join("\n\n");
                sendAndEnd("messages", drained);
                return;
            }
            if (this.client === null) {
                sendAndEnd("disconnected", "(mesh disconnected)");
                return;
            }
            if (waitMs === 0) {
                sendAndEnd("timeout", "(no new mesh messages)");
                return;
            }
            let done = false;
            const entry = {
                finish: (status, msgText) => {
                    if (done)
                        return;
                    done = true;
                    clearTimeout(timer);
                    this.ipcWaiters.delete(entry);
                    sendAndEnd(status, msgText);
                },
            };
            waiter = entry;
            const timer = setTimeout(() => entry.finish("timeout", "(no new mesh messages)"), waitMs);
            this.ipcWaiters.add(entry);
        });
        const cleanupSocket = () => {
            clearReqTimer();
            if (waiter !== null)
                waiter.finish("disconnected", "(client closed)");
        };
        socket.on("close", cleanupSocket);
        socket.on("error", cleanupSocket);
    }
    listenCommand() {
        if (this.ipcPath === null)
            return null;
        const bin = this.opts.binPath ?? defaultBinPath();
        return `${shQuote(process.execPath)} ${shQuote(bin)} --wait-inbox ${shQuote(this.ipcPath)}`;
    }
    onInbound(client, frame) {
        const self = client.alias;
        if (frame.from === self || frame.receipt === true)
            return;
        const body = formatInbound(frame, self);
        this.inbox.push({ frame, text: body });
        if (this.inbox.length > INBOX_CAP)
            this.inbox.shift();
        for (const wake of [...this.waiters])
            wake();
        if (this.ipcWaiters.size > 0 && this.inbox.length > 0) {
            const drained = this.inbox.splice(0).map((m) => m.text).join("\n\n");
            const [first] = this.ipcWaiters;
            if (first !== undefined)
                first.finish("messages", drained);
        }
        if (this.opts.push && this.transport !== null) {
            const meta = { from: frame.from ?? "unknown", msg_id: frame.id, kind: frame.type };
            if (frame.room !== undefined)
                meta.room = frame.room;
            if (frame.replyTo !== undefined)
                meta.reply_to = frame.replyTo;
            this.transport.notify("notifications/claude/channel", { content: body, meta });
        }
    }
    async handle(method, params) {
        switch (method) {
            case "initialize": {
                const requested = str(params, "protocolVersion") ?? PROTOCOL_FALLBACK;
                return {
                    protocolVersion: requested,
                    capabilities: {
                        tools: {},
                        prompts: {},
                        ...(this.opts.push ? { experimental: { "claude/channel": {} } } : {}),
                    },
                    serverInfo: { name: "mesh", version: MESH_VERSION },
                    instructions: this.opts.push ? INSTRUCTIONS_PUSH : INSTRUCTIONS_PULL,
                };
            }
            case "ping":
                return {};
            case "tools/list":
                return { tools: TOOLS };
            case "prompts/list":
                return { prompts: PROMPTS };
            case "prompts/get": {
                const name = str(params, "name") ?? "";
                const t = promptText(name, (params.arguments ?? {}));
                if (t === null)
                    throw new RpcError(-32602, `unknown prompt: ${name}`);
                return { description: name, messages: [{ role: "user", content: { type: "text", text: t } }] };
            }
            case "tools/call": {
                const name = str(params, "name") ?? "";
                const args = (params.arguments ?? {});
                try {
                    return await this.callTool(name, args);
                }
                catch (err) {
                    return text(`error: ${err instanceof Error ? err.message : String(err)}`, true);
                }
            }
            default:
                throw new RpcError(-32601, `method not found: ${method}`);
        }
    }
    async callTool(name, args) {
        switch (name) {
            case "mesh_join": {
                const room = str(args, "room") ?? "";
                const rv = validateRoom(room);
                if (!rv.ok)
                    return text(rv.error, true);
                if (this.client === null) {
                    const c = await this.start([room]);
                    this.alias = c.alias;
                    const listen = this.listenCommand();
                    return text(`joined ${room} as @${c.alias} (rooms: ${c.rooms.join(", ")})` +
                        (listen !== null ? `\nlisten: ${listen}` : ""));
                }
                await this.client.join(room);
                const listen = this.listenCommand();
                return text(`joined ${room} (rooms: ${this.client.rooms.join(", ")})` +
                    (listen !== null ? `\nlisten: ${listen}` : ""));
            }
            case "mesh_alias": {
                const raw = str(args, "alias");
                if (raw === undefined) {
                    return text(`you are @${this.client?.alias ?? this.alias}`);
                }
                const target = normalizeAlias(raw);
                const av = validateAlias(target);
                if (!av.ok)
                    return text(av.error, true);
                if (this.client === null) {
                    this.alias = target;
                    return text(`alias set to @${target} (not joined yet)`);
                }
                const res = await this.client.rename(target);
                if (!res.ok)
                    return text(`blocked: ${res.reason}`, true);
                this.alias = res.alias;
                return text(res.unchanged ? `unchanged: @${res.alias}` : `renamed to @${res.alias}`);
            }
            case "mesh_inbox": {
                const raw = typeof args.waitMs === "number" ? args.waitMs : 0;
                const waitMs = Math.max(0, Math.min(MAX_INBOX_WAIT_MS, Math.trunc(raw)));
                if (this.inbox.length === 0 && this.client !== null && waitMs > 0)
                    await this.waitForInbox(waitMs);
                const drained = this.inbox.splice(0);
                if (drained.length === 0)
                    return text(this.client === null ? NOT_JOINED : "(no new mesh messages)");
                return text(drained.map((m) => m.text).join("\n\n"));
            }
            case "mesh_status":
                if (this.client === null)
                    return text("not joined: you are not in any mesh room (mesh_join { room } to join)");
                break;
            default:
                break;
        }
        const client = this.client;
        if (client === null)
            return text(NOT_JOINED, true);
        switch (name) {
            case "mesh_send": {
                const message = str(args, "message") ?? "";
                const bv = validateBody(message);
                if (!bv.ok)
                    return text(bv.error, true);
                const to = str(args, "to")?.replace(/^@/, "").toLowerCase();
                if (to !== undefined) {
                    const av = validateAlias(to);
                    if (!av.ok)
                        return text(av.error, true);
                }
                const room = str(args, "room");
                if (room !== undefined) {
                    const rv = validateRoom(room);
                    if (!rv.ok)
                        return text(rv.error, true);
                }
                const priority = args.priority === "urgent" ? "urgent" : undefined;
                const timeoutMs = typeof args.timeoutMs === "number" ? args.timeoutMs : undefined;
                const r = await client.send({
                    to,
                    message,
                    room,
                    priority,
                    broadcast: args.broadcast === true || undefined,
                    awaitReply: args.awaitReply === true || undefined,
                    timeoutMs,
                });
                return text(describeSend(r), r.status === "blocked" || r.status === "error");
            }
            case "mesh_reply": {
                const msgId = str(args, "msgId");
                const message = str(args, "message") ?? "";
                if (msgId === undefined)
                    return text("missing msgId", true);
                const bv = validateBody(message);
                if (!bv.ok)
                    return text(bv.error, true);
                const r = await client.reply(msgId, message, {
                    to: str(args, "to")?.replace(/^@/, "").toLowerCase(),
                    replyAll: args.replyAll === true || undefined,
                });
                return text(describeSend(r), r.status === "blocked" || r.status === "error");
            }
            case "mesh_status": {
                const snap = await client.status(str(args, "room"));
                const lines = [`you are @${client.alias} (rooms: ${snap.rooms.join(", ") || "none"})`];
                for (const p of snap.peers) {
                    lines.push(`- @${p.alias} [${p.rooms.join(",")}]${p.via !== undefined ? ` via ${p.via}` : ""}${p.activity !== undefined ? ` ${p.activity.state}` : ""}`);
                }
                const listen = this.listenCommand();
                if (listen !== null)
                    lines.push(`listen: ${listen}`);
                return text(lines.join("\n"));
            }
            case "mesh_leave": {
                const room = str(args, "room");
                if (room !== undefined) {
                    const rv = validateRoom(room);
                    if (!rv.ok)
                        return text(rv.error, true);
                }
                const targets = room !== undefined ? [room] : [...client.rooms];
                for (const r of targets)
                    await client.leave(r);
                if (client.rooms.length === 0) {
                    await this.stop();
                    return text(`left ${targets.join(", ")}; no rooms left — disconnected`);
                }
                return text(`left ${targets.join(", ")} (rooms: ${client.rooms.join(", ")})`);
            }
            default:
                return text(`unknown tool: ${name}`, true);
        }
    }
    waitForInbox(ms) {
        return new Promise((resolve) => {
            const done = () => {
                clearTimeout(timer);
                this.waiters.delete(done);
                resolve();
            };
            const timer = setTimeout(done, ms);
            this.waiters.add(done);
        });
    }
}
/** Alias for this MCP session: MESH_ALIAS, else <MESH_ALIAS_PREFIX|claude>-<rand>. */
export function resolveAlias(cfg, env = process.env) {
    const rawPrefix = (env.MESH_ALIAS_PREFIX ?? "claude")
        .trim()
        .replace(/^@/, "")
        .toLowerCase()
        .replace(/[^a-z0-9-]/g, "")
        .slice(0, 25);
    const prefix = /^[a-z][a-z0-9-]*$/.test(rawPrefix) ? rawPrefix : "claude";
    return cfg.alias ?? `${prefix}-${randomBytes(3).toString("hex")}`;
}
export function pushEnabled(env = process.env) {
    return env.MESH_MCP_CHANNEL !== "0" && env.MESH_MCP_CHANNEL !== "false";
}
export function inboxIpcEnabled(env = process.env, push = pushEnabled(env)) {
    if (env.MESH_MCP_INBOX_IPC === "0" || env.MESH_MCP_INBOX_IPC === "false")
        return false;
    if (env.MESH_MCP_INBOX_IPC === "1" || env.MESH_MCP_INBOX_IPC === "true")
        return true;
    return !push;
}
/** Autojoin at startup only when explicitly requested (MESH_ROOMS or MESH_AUTOJOIN). */
export function autojoinRequested(env = process.env) {
    return (env.MESH_ROOMS !== undefined && env.MESH_ROOMS.trim() !== "") || env.MESH_AUTOJOIN === "1" || env.MESH_AUTOJOIN === "true";
}
/** Client helper for `pimesh-mcp --wait-inbox <socket-path> [waitMs]`. */
export function waitInbox(sockPath, waitMs = DEFAULT_IPC_WAIT_MS) {
    const clamped = Number.isFinite(waitMs) ? Math.max(0, Math.min(MAX_IPC_WAIT_MS, Math.trunc(waitMs))) : DEFAULT_IPC_WAIT_MS;
    return new Promise((resolve, reject) => {
        const socket = net.createConnection(sockPath);
        let buf = "";
        let settled = false;
        const fail = (err) => {
            if (settled)
                return;
            settled = true;
            socket.destroy();
            reject(err);
        };
        socket.setEncoding("utf8");
        socket.on("connect", () => {
            socket.write(JSON.stringify({ waitMs: clamped }) + "\n");
        });
        socket.on("data", (chunk) => {
            buf += chunk;
            const nl = buf.indexOf("\n");
            if (nl === -1)
                return;
            const line = buf.slice(0, nl).trim();
            if (settled)
                return;
            settled = true;
            socket.end();
            try {
                const parsed = JSON.parse(line);
                if (typeof parsed.status === "string" && typeof parsed.text === "string") {
                    resolve({ status: parsed.status, text: parsed.text });
                }
                else {
                    reject(new Error("invalid inbox IPC response"));
                }
            }
            catch {
                reject(new Error("malformed inbox IPC response"));
            }
        });
        socket.on("error", (err) => fail(err));
        socket.on("close", () => {
            if (!settled) {
                settled = true;
                reject(new Error("inbox IPC connection closed before response"));
            }
        });
    });
}
export async function main() {
    // Alias is fixed for the process so leave → join keeps the same identity.
    let alias;
    try {
        alias = resolveAlias(loadConfig(stateDir()));
    }
    catch {
        alias = resolveAlias({}); // bad config surfaces at join time, not at startup
    }
    const push = pushEnabled();
    const server = new MeshMcpServer({
        alias,
        push,
        inboxIpc: inboxIpcEnabled(process.env, push),
        createClient: (rooms, currentAlias) => {
            const cfg = loadConfig(stateDir()); // read at join time: config/env errors surface in the tool result
            return new MeshClient({ alias: currentAlias, rooms, config: cfg });
        },
    });
    const transport = new StdioTransport(process.stdin, process.stdout, (method, params) => server.handle(method, params), () => { }, () => void server.stop().finally(() => process.exit(0)));
    server.attach(transport);
    transport.start();
    if (autojoinRequested()) {
        try {
            const client = await server.start(loadConfig(stateDir()).rooms, true);
            process.stderr.write(`mesh: autojoin as @${client.alias} (rooms: ${client.rooms.join(", ")})\n`);
        }
        catch (e) {
            process.stderr.write(`mesh: autojoin failed: ${e instanceof Error ? e.message : String(e)}\n`);
        }
    }
}
