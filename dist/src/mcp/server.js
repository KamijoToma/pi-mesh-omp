// mcp/server.ts — Claude Code adapter: the mesh as an MCP server.
//
// The broker, protocol and MeshClient are host-agnostic; this file is the
// whole Claude Code "extension". Claude Code gets
//   - tools   (mesh_send / mesh_reply / mesh_status / mesh_join / mesh_leave / mesh_inbox)
//   - prompts (/mcp__mesh__join, …__leave, …__status — slash-command entry points)
//   - push    (experimental `claude/channel`: inbound mesh frames become
//              notifications/claude/channel, which wake an idle session)
// Like omp, participation is opt-in: the server loads offline and connects
// only on the first mesh_join (or at startup when MESH_ROOMS / MESH_AUTOJOIN
// asks for it). The broker is resolved through the normal config
// (.mesh/config.json + MESH_* env), so tailnet discovery (MESH_ID +
// MESH_TAILSCALE_*) works exactly as for omp.
import { randomBytes } from "node:crypto";
import { MeshClient } from "../client/client.js";
import { loadConfig } from "../shared/config.js";
import { stateDir } from "../shared/paths.js";
import { MESH_VERSION } from "../shared/version.js";
import { validateAlias, validateBody, validateRoom } from "../cli/validate.js";
import { RpcError, StdioTransport } from "./stdio.js";
const PROTOCOL_FALLBACK = "2025-06-18";
const INBOX_CAP = 200;
const MAX_INBOX_WAIT_MS = 300_000;
const INSTRUCTIONS = [
    "This server connects you to a multi-agent mesh (other Claude Code / omp / pi agents on this machine or tailnet).",
    "Participation is opt-in: you are NOT in any room until the user asks. Never call mesh_join on your own initiative.",
    "After mesh_join you are a member: mesh_status shows your alias and who is online; mesh_leave leaves.",
    'Inbound mesh messages arrive as <channel source="mesh" from="…" room="…" msg_id="…"> events.',
    "Answer one with mesh_reply { msgId } — never by just writing text, the sender cannot see your chat output.",
    "Start a conversation with mesh_send { to, message }. delivered ≠ read ≠ answered.",
    "mesh_status shows your alias and who is online. If events do not arrive (channels not enabled),",
    "poll with mesh_inbox { waitMs } instead.",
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
        description: "Reply to an inbound mesh message by its msgId. This is how you answer a <channel source=\"mesh\"> event.",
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
export class MeshMcpServer {
    opts;
    inbox = [];
    waiters = new Set();
    transport = null;
    client = null;
    constructor(opts) {
        this.opts = opts;
    }
    /** Create the client (offline → connecting). Throws on a refused connect unless `retry`. */
    async start(rooms, retry = false) {
        if (this.client !== null)
            return this.client;
        const client = this.opts.createClient(rooms);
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
            throw err;
        }
        return client;
    }
    async stop() {
        const client = this.client;
        this.client = null;
        await client?.close();
    }
    attach(transport) {
        this.transport = transport;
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
                    instructions: INSTRUCTIONS,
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
                    return text(`joined ${room} as @${c.alias} (rooms: ${c.rooms.join(", ")})`);
                }
                await this.client.join(room);
                return text(`joined ${room} (rooms: ${this.client.rooms.join(", ")})`);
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
/** Alias for this Claude Code session: MESH_ALIAS, else claude-<rand>. */
export function resolveAlias(cfg) {
    return cfg.alias ?? `claude-${randomBytes(3).toString("hex")}`;
}
export function pushEnabled(env = process.env) {
    return env.MESH_MCP_CHANNEL !== "0" && env.MESH_MCP_CHANNEL !== "false";
}
/** Autojoin at startup only when explicitly requested (MESH_ROOMS or MESH_AUTOJOIN). */
export function autojoinRequested(env = process.env) {
    return (env.MESH_ROOMS !== undefined && env.MESH_ROOMS.trim() !== "") || env.MESH_AUTOJOIN === "1" || env.MESH_AUTOJOIN === "true";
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
    const server = new MeshMcpServer({
        push: pushEnabled(),
        createClient: (rooms) => {
            const cfg = loadConfig(stateDir()); // read at join time: config/env errors surface in the tool result
            return new MeshClient({ alias, rooms, config: cfg });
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
