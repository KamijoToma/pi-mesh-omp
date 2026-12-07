// test/mcp-server.test.ts — Claude Code adapter: real broker, real stdio MCP
// process (dist/src/mcp/bin.js), a MeshClient standing in for an omp peer.
import test from "node:test";
import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import * as fs from "node:fs";
import * as path from "node:path";
import { fileURLToPath } from "node:url";
import { createBroker } from "../src/broker/broker.js";
import { DEFAULT_POLICY } from "../src/broker/policy.js";
import { DEFAULT_CONFIG } from "../src/shared/config.js";
import { MeshClient } from "../src/client/client.js";
import type { MeshFrame } from "../src/protocol/envelope.js";
import { makeTempDirs, startTestBroker, waitFor } from "./helpers.js";

interface Rpc {
  child: ChildProcess;
  call(method: string, params?: Record<string, unknown>): Promise<Record<string, unknown>>;
  notifications: { method: string; params: Record<string, unknown> }[];
  stop(): void;
}

function startMcp(env: NodeJS.ProcessEnv): Rpc {
  const bin = fileURLToPath(new URL("../src/mcp/bin.js", import.meta.url));
  const base = { ...process.env };
  for (const k of [
    "MESH_BROKER_URL",
    "MESH_BROKER_TOKEN",
    "MESH_LISTEN",
    "MESH_ID",
    "MESH_ALIAS",
    "MESH_ALIAS_PREFIX",
    "MESH_ROOMS",
    "MESH_AUTOJOIN",
    "MESH_POLICY",
    "MESH_MCP_CHANNEL",
    "MESH_MCP_INBOX_IPC",
    "MESH_TAILSCALE_MODE",
    "MESH_TAILSCALE_SERVICE",
    "MESH_TAILSCALE_HOST",
    "MESH_TAILSCALE_TAG",
    "MESH_TAILSCALE_PORT",
    "MESH_TAILSCALE_EXEC_PATH",
  ]) {
    delete base[k];
  }
  const child = spawn(process.execPath, [bin], { env: { ...base, ...env }, stdio: ["pipe", "pipe", "pipe"] });
  const pending = new Map<number, (m: Record<string, unknown>) => void>();
  const notifications: Rpc["notifications"] = [];
  let buf = "";
  child.stdout!.setEncoding("utf8");
  child.stdout!.on("data", (c: string) => {
    buf += c;
    let nl: number;
    while ((nl = buf.indexOf("\n")) !== -1) {
      const msg = JSON.parse(buf.slice(0, nl)) as { id?: number; method?: string; params?: Record<string, unknown>; result?: Record<string, unknown> };
      buf = buf.slice(nl + 1);
      if (msg.id !== undefined) pending.get(msg.id)?.(msg.result ?? {});
      else if (msg.method !== undefined) notifications.push({ method: msg.method, params: msg.params ?? {} });
    }
  });
  let n = 0;
  return {
    child,
    notifications,
    call: (method, params = {}) =>
      new Promise((resolve) => {
        const id = ++n;
        pending.set(id, resolve);
        child.stdin!.write(JSON.stringify({ jsonrpc: "2.0", id, method, params }) + "\n");
      }),
    stop: () => child.kill(),
  };
}

function toolText(res: Record<string, unknown>): string {
  return (res.content as { text: string }[])[0]!.text;
}

test("mcp: auto-joins, pushes inbound as claude/channel, replies reach the peer", async () => {
  const dirs = makeTempDirs("mcp1-");
  const broker = await startTestBroker(dirs.runtimeDir);
  const peer = new MeshClient({ alias: "omp-peer", runtimeDir: dirs.runtimeDir });
  const peerGot: MeshFrame[] = [];
  peer.on("inbound", (f: MeshFrame) => peerGot.push(f));
  await peer.connect();
  const mcp = startMcp({ MESH_RUNTIME_DIR: dirs.runtimeDir, MESH_STATE_DIR: dirs.stateDir, MESH_ALIAS: "claude-test", MESH_AUTOJOIN: "1" });
  try {
    const init = await mcp.call("initialize", { protocolVersion: "2025-06-18", capabilities: {}, clientInfo: { name: "t", version: "0" } });
    assert.deepEqual((init.capabilities as { experimental: object }).experimental, { "claude/channel": {} });
    const tools = (await mcp.call("tools/list") as { tools: { name: string }[] }).tools.map((t) => t.name);
    assert.ok(tools.includes("mesh_send") && tools.includes("mesh_reply"));

    // auto-join: the peer sees the claude member without any join call
    await waitFor(() => peer.knowsPeer("claude-test"), 8000);
    assert.match(toolText(await mcp.call("tools/call", { name: "mesh_status", arguments: {} })), /omp-peer/);

    // omp → claude: push notification + queued for mesh_inbox
    const sent = await peer.send({ to: "claude-test", message: "ping from omp" });
    assert.equal(sent.status, "delivered");
    await waitFor(() => mcp.notifications.length > 0, 5000);
    const note = mcp.notifications[0]!;
    assert.equal(note.method, "notifications/claude/channel");
    assert.match(String(note.params.content), /ping from omp/);
    const meta = note.params.meta as Record<string, string>;
    assert.equal(meta.from, "omp-peer");

    // claude → omp: reply by msgId
    const rep = await mcp.call("tools/call", { name: "mesh_reply", arguments: { msgId: meta.msg_id, message: "pong from claude" } });
    assert.match(toolText(rep), /delivered/);
    await waitFor(() => peerGot.some((f) => f.type === "reply" && f.body === "pong from claude"), 5000);

    // claude → omp: fresh send
    const snd = await mcp.call("tools/call", { name: "mesh_send", arguments: { to: "omp-peer", message: "hello omp" } });
    assert.match(toolText(snd), /delivered/);
    await waitFor(() => peerGot.some((f) => f.body === "hello omp"), 5000);

    // fallback path: drained once
    assert.match(toolText(await mcp.call("tools/call", { name: "mesh_inbox", arguments: {} })), /ping from omp/);
    assert.match(toolText(await mcp.call("tools/call", { name: "mesh_inbox", arguments: {} })), /no new mesh messages/);
  } finally {
    mcp.stop();
    await peer.close();
    await broker.close();
  }
});

test("mcp: MESH_MCP_CHANNEL=0 advertises no channel and pushes nothing; mesh_inbox waits", async () => {
  const dirs = makeTempDirs("mcp2-");
  const broker = await startTestBroker(dirs.runtimeDir);
  const peer = new MeshClient({ alias: "omp-peer2", runtimeDir: dirs.runtimeDir });
  await peer.connect();
  const mcp = startMcp({ MESH_RUNTIME_DIR: dirs.runtimeDir, MESH_STATE_DIR: dirs.stateDir, MESH_ALIAS: "claude-test2", MESH_MCP_CHANNEL: "0", MESH_AUTOJOIN: "1" });
  try {
    const init = await mcp.call("initialize", { protocolVersion: "2025-06-18", capabilities: {}, clientInfo: { name: "t", version: "0" } });
    assert.equal((init.capabilities as { experimental?: object }).experimental, undefined);
    await waitFor(() => peer.knowsPeer("claude-test2"), 8000);
    const waiting = mcp.call("tools/call", { name: "mesh_inbox", arguments: { waitMs: 8000 } });
    await peer.send({ to: "claude-test2", message: "wake up" });
    assert.match(toolText(await waiting), /wake up/);
    assert.equal(mcp.notifications.length, 0);
  } finally {
    mcp.stop();
    await peer.close();
    await broker.close();
  }
});

test("mcp: tailnet auto-join — discovers the broker via the tailscale CLI and joins with the shared token", async () => {
  const dirs = makeTempDirs("mcp3-");
  const broker = await createBroker({
    config: { ...DEFAULT_CONFIG, meshId: "work", brokerId: "broker-work", brokerToken: "secret" },
    policy: DEFAULT_POLICY,
    tcpListen: { host: "127.0.0.1", port: 0, tls: false },
  });
  const addr = broker.server.address();
  assert.ok(addr !== null && typeof addr !== "string");
  // fake `tailscale`: a Service advertising the broker's TCP port
  const status = { BackendState: "Running", Self: { ID: "s", HostName: "me", DNSName: "me.example.ts.net.", TailscaleIPs: ["100.64.0.1"], Tags: [], Online: true }, Peer: {}, CurrentTailnet: { MagicDNSEnabled: true, MagicDNSSuffix: "example.ts.net" } };
  const services = [{ Name: "svc:pi-mesh-work", DisplayName: "Mesh", Hostname: "pi-mesh-work.example.ts.net", Addrs: ["127.0.0.1"], Ports: [`tcp:${addr.port}`] }];
  fs.writeFileSync(path.join(dirs.root, "status.json"), JSON.stringify(status));
  fs.writeFileSync(path.join(dirs.root, "services.json"), JSON.stringify(services));
  const fake = path.join(dirs.root, "tailscale");
  fs.writeFileSync(fake, `#!/bin/sh\ncase "$*" in\n  "status --json") cat "${dirs.root}/status.json";;\n  "service list --json") cat "${dirs.root}/services.json";;\n  *) exit 2;;\nesac\n`, { mode: 0o755 });

  const peer = new MeshClient({
    alias: "omp-remote",
    config: { ...DEFAULT_CONFIG, meshId: "work", brokerToken: "secret", brokerUrl: `tcp://127.0.0.1:${addr.port}` },
  });
  await peer.connect();
  const mcp = startMcp({
    MESH_RUNTIME_DIR: dirs.runtimeDir,
    MESH_STATE_DIR: dirs.stateDir,
    MESH_ALIAS: "claude-tailnet",
    MESH_AUTOJOIN: "1",
    MESH_ID: "work",
    MESH_BROKER_TOKEN: "secret",
    MESH_TAILSCALE_MODE: "service",
    MESH_TAILSCALE_PORT: String(addr.port),
    MESH_TAILSCALE_EXEC_PATH: fake,
  });
  try {
    await mcp.call("initialize", { protocolVersion: "2025-06-18", capabilities: {}, clientInfo: { name: "t", version: "0" } });
    await waitFor(() => peer.knowsPeer("claude-tailnet"), 10_000);
    const sent = await peer.send({ to: "claude-tailnet", message: "over the tailnet" });
    assert.equal(sent.status, "delivered");
    await waitFor(() => mcp.notifications.some((n) => String(n.params.content).includes("over the tailnet")), 5000);
    // no local broker was spawned: the runtime dir stayed empty
    assert.equal(fs.existsSync(path.join(dirs.runtimeDir, "broker.sock")), false);
  } finally {
    mcp.stop();
    await peer.close();
    await broker.close();
  }
});

test("mcp: offline by default — blocked until mesh_join, prompts exist, leave disconnects", async () => {
  const dirs = makeTempDirs("mcp4-");
  const broker = await startTestBroker(dirs.runtimeDir);
  const peer = new MeshClient({ alias: "omp-peer4", rooms: ["relay"], runtimeDir: dirs.runtimeDir });
  await peer.connect();
  const mcp = startMcp({ MESH_RUNTIME_DIR: dirs.runtimeDir, MESH_STATE_DIR: dirs.stateDir, MESH_ALIAS: "claude-test4" });
  const call = async (name: string, args: Record<string, unknown> = {}): Promise<Record<string, unknown>> =>
    mcp.call("tools/call", { name, arguments: args });
  try {
    const init = await mcp.call("initialize", { protocolVersion: "2025-06-18", capabilities: {}, clientInfo: { name: "t", version: "0" } });
    assert.ok((init.capabilities as { prompts?: object }).prompts !== undefined);
    const prompts = (await mcp.call("prompts/list") as { prompts: { name: string }[] }).prompts.map((p) => p.name);
    assert.deepEqual(prompts, ["join", "leave", "status"]);
    const got = await mcp.call("prompts/get", { name: "join", arguments: { room: "relay" } }) as { messages: { content: { text: string } }[] };
    assert.match(got.messages[0]!.content.text, /mesh_join \{ room: "relay" \}/);

    // not joined: nothing connects, tools are blocked
    await new Promise((r) => setTimeout(r, 600));
    assert.equal(peer.knowsPeer("claude-test4"), false);
    assert.match(toolText(await call("mesh_status")), /not joined/);
    const blocked = await call("mesh_send", { to: "omp-peer4", message: "x" });
    assert.equal(blocked.isError, true);
    assert.match(toolText(blocked), /not_joined/);

    // join connects on demand, into the requested room only
    assert.match(toolText(await call("mesh_join", { room: "relay" })), /joined relay as @claude-test4/);
    await waitFor(() => peer.knowsPeer("claude-test4"), 8000);
    assert.match(toolText(await call("mesh_send", { to: "omp-peer4", message: "hi", room: "relay" })), /delivered/);
    assert.match(toolText(await call("mesh_join", { room: "other" })), /rooms: relay, other/);

    // leaving the last room disconnects; same alias on re-join
    assert.match(toolText(await call("mesh_leave", { room: "other" })), /rooms: relay/);
    assert.match(toolText(await call("mesh_leave")), /disconnected/);
    assert.match(toolText(await call("mesh_status")), /not joined/);
    assert.match(toolText(await call("mesh_join", { room: "relay" })), /as @claude-test4/);
  } finally {
    mcp.stop();
    await peer.close();
    await broker.close();
  }
});

function extractListenSocket(joinOrStatusText: string): string {
  const line = joinOrStatusText.split("\n").find((l) => l.startsWith("listen: "));
  assert.ok(line !== undefined, `expected listen: line in:\n${joinOrStatusText}`);
  const marker = "--wait-inbox ";
  const idx = line.indexOf(marker);
  assert.notEqual(idx, -1, `expected --wait-inbox in: ${line}`);
  const raw = line.slice(idx + marker.length).trim();
  return raw.startsWith("'") && raw.endsWith("'") ? raw.slice(1, -1).replace(/'\\''/g, "'") : raw;
}

function runWaitInbox(sockPath: string, waitMs = 10_000): Promise<{ code: number | null; stdout: string; stderr: string }> {
  const bin = fileURLToPath(new URL("../src/mcp/bin.js", import.meta.url));
  return new Promise((resolve) => {
    const child = spawn(process.execPath, [bin, "--wait-inbox", sockPath, String(waitMs)], { stdio: ["ignore", "pipe", "pipe"] });
    let stdout = "";
    let stderr = "";
    child.stdout!.setEncoding("utf8");
    child.stderr!.setEncoding("utf8");
    child.stdout!.on("data", (d: string) => {
      stdout += d;
    });
    child.stderr!.on("data", (d: string) => {
      stderr += d;
    });
    child.on("close", (code) => resolve({ code, stdout, stderr }));
  });
}

test("mcp: MESH_ALIAS_PREFIX=agy + mesh_alias offline/online rename and leave/rejoin preservation", async () => {
  const dirs = makeTempDirs("mcp5-");
  const broker = await startTestBroker(dirs.runtimeDir);
  const peer = new MeshClient({ alias: "omp-peer5", rooms: ["relay"], runtimeDir: dirs.runtimeDir });
  await peer.connect();
  const mcp = startMcp({
    MESH_RUNTIME_DIR: dirs.runtimeDir,
    MESH_STATE_DIR: dirs.stateDir,
    MESH_MCP_CHANNEL: "0",
    MESH_ALIAS_PREFIX: "agy",
  });
  const call = async (name: string, args: Record<string, unknown> = {}): Promise<Record<string, unknown>> =>
    mcp.call("tools/call", { name, arguments: args });
  try {
    const init = await mcp.call("initialize", { protocolVersion: "2025-06-18", capabilities: {}, clientInfo: { name: "t", version: "0" } });
    assert.match(String(init.instructions), /--wait-inbox/);

    // default alias starts with agy-
    const initial = toolText(await call("mesh_alias"));
    assert.match(initial, /^you are @agy-[0-9a-f]{6}$/);

    // offline rename works and persists into first join
    assert.match(toolText(await call("mesh_alias", { alias: "agy-offline" })), /alias set to @agy-offline/);
    assert.match(toolText(await call("mesh_join", { room: "relay" })), /joined relay as @agy-offline/);
    await waitFor(() => peer.knowsPeer("agy-offline"), 8000);

    // online rename updates broker peer view and survives leave -> rejoin
    assert.match(toolText(await call("mesh_alias", { alias: "agy-reviewer" })), /renamed to @agy-reviewer/);
    await waitFor(() => peer.knowsPeer("agy-reviewer"), 8000);
    assert.match(toolText(await call("mesh_leave")), /disconnected/);
    assert.match(toolText(await call("mesh_join", { room: "relay" })), /joined relay as @agy-reviewer/);
    await waitFor(() => peer.knowsPeer("agy-reviewer"), 8000);
  } finally {
    mcp.stop();
    await peer.close();
    await broker.close();
  }
});

test("mcp: agy --wait-inbox wakes on message, notifies on disconnect, and unlinks socket", async () => {
  const dirs = makeTempDirs("mcp6-");
  const broker = await startTestBroker(dirs.runtimeDir);
  const peer = new MeshClient({ alias: "omp-peer6", rooms: ["relay"], runtimeDir: dirs.runtimeDir });
  await peer.connect();
  const mcp = startMcp({
    MESH_RUNTIME_DIR: dirs.runtimeDir,
    MESH_STATE_DIR: dirs.stateDir,
    MESH_ALIAS: "agy-listener",
    MESH_MCP_CHANNEL: "0",
  });
  const call = async (name: string, args: Record<string, unknown> = {}): Promise<Record<string, unknown>> =>
    mcp.call("tools/call", { name, arguments: args });
  try {
    await mcp.call("initialize", { protocolVersion: "2025-06-18", capabilities: {}, clientInfo: { name: "t", version: "0" } });
    const joined = toolText(await call("mesh_join", { room: "relay" }));
    const sockPath = extractListenSocket(joined);
    if (process.platform !== "win32") assert.equal(fs.existsSync(sockPath), true);
    await waitFor(() => peer.knowsPeer("agy-listener"), 8000);

    // Start background --wait-inbox, then send a message from peer
    const waitMsg = runWaitInbox(sockPath, 10_000);
    await new Promise((r) => setTimeout(r, 150));
    const sent = await peer.send({ to: "agy-listener", message: "hello agy reactive", room: "relay" });
    assert.equal(sent.status, "delivered");
    const gotMsg = await waitMsg;
    assert.equal(gotMsg.code, 0);
    assert.match(gotMsg.stdout, /hello agy reactive/);

    // Second waiter wakes cleanly when leaving the last room, and socket is unlinked
    const waitLeave = runWaitInbox(sockPath, 10_000);
    await new Promise((r) => setTimeout(r, 150));
    assert.match(toolText(await call("mesh_leave")), /disconnected/);
    const gotLeave = await waitLeave;
    assert.equal(gotLeave.code, 0);
    assert.match(gotLeave.stdout, /mesh disconnected/);
    if (process.platform !== "win32") assert.equal(fs.existsSync(sockPath), false);
  } finally {
    mcp.stop();
    await peer.close();
    await broker.close();
  }
});

test("mcp: tailnet cross-node AGY pair — both discover broker via tailscale CLI, join relay, message & reply", async () => {
  const dirs = makeTempDirs("mcp7-");
  const broker = await createBroker({
    config: { ...DEFAULT_CONFIG, meshId: "work", brokerId: "broker-work", brokerToken: "secret" },
    policy: DEFAULT_POLICY,
    tcpListen: { host: "127.0.0.1", port: 0, tls: false },
  });
  const addr = broker.server.address();
  assert.ok(addr !== null && typeof addr !== "string");

  const status = {
    BackendState: "Running",
    Self: { ID: "s", HostName: "node-a", DNSName: "node-a.example.ts.net.", TailscaleIPs: ["100.64.0.1"], Tags: [], Online: true },
    Peer: {},
    CurrentTailnet: { MagicDNSEnabled: true, MagicDNSSuffix: "example.ts.net" },
  };
  const services = [
    { Name: "svc:pi-mesh-work", DisplayName: "Mesh", Hostname: "pi-mesh-work.example.ts.net", Addrs: ["127.0.0.1"], Ports: [`tcp:${addr.port}`] },
  ];
  fs.writeFileSync(path.join(dirs.root, "status.json"), JSON.stringify(status));
  fs.writeFileSync(path.join(dirs.root, "services.json"), JSON.stringify(services));
  const fake = path.join(dirs.root, "tailscale");
  fs.writeFileSync(
    fake,
    `#!/bin/sh\ncase "$*" in\n  "status --json") cat "${dirs.root}/status.json";;\n  "service list --json") cat "${dirs.root}/services.json";;\n  *) exit 2;;\nesac\n`,
    { mode: 0o755 },
  );

  const stateA = path.join(dirs.root, "state-a");
  const stateB = path.join(dirs.root, "state-b");
  const runtimeA = path.join(dirs.root, "rt-a");
  const runtimeB = path.join(dirs.root, "rt-b");
  fs.mkdirSync(stateA, { recursive: true });
  fs.mkdirSync(stateB, { recursive: true });
  fs.mkdirSync(runtimeA, { recursive: true });
  fs.mkdirSync(runtimeB, { recursive: true });

  const commonTailnetEnv: NodeJS.ProcessEnv = {
    MESH_MCP_CHANNEL: "0",
    MESH_ALIAS_PREFIX: "agy",
    MESH_ID: "work",
    MESH_BROKER_TOKEN: "secret",
    MESH_TAILSCALE_MODE: "service",
    MESH_TAILSCALE_PORT: String(addr.port),
    MESH_TAILSCALE_EXEC_PATH: fake,
  };
  const agyA = startMcp({ ...commonTailnetEnv, MESH_RUNTIME_DIR: runtimeA, MESH_STATE_DIR: stateA, MESH_ALIAS: "agy-node-a" });
  const agyB = startMcp({ ...commonTailnetEnv, MESH_RUNTIME_DIR: runtimeB, MESH_STATE_DIR: stateB, MESH_ALIAS: "agy-node-b" });
  const callA = (name: string, args: Record<string, unknown> = {}) => agyA.call("tools/call", { name, arguments: args });
  const callB = (name: string, args: Record<string, unknown> = {}) => agyB.call("tools/call", { name, arguments: args });
  try {
    await agyA.call("initialize", { protocolVersion: "2025-06-18", capabilities: {}, clientInfo: { name: "agy-a", version: "0" } });
    await agyB.call("initialize", { protocolVersion: "2025-06-18", capabilities: {}, clientInfo: { name: "agy-b", version: "0" } });

    const joinA = toolText(await callA("mesh_join", { room: "relay" }));
    const joinB = toolText(await callB("mesh_join", { room: "relay" }));
    assert.match(joinA, /joined relay as @agy-node-a/);
    assert.match(joinB, /joined relay as @agy-node-b/);

    const sockB = extractListenSocket(joinB);
    const sockA = extractListenSocket(joinA);

    await waitFor(async () => /agy-node-b/.test(toolText(await callA("mesh_status"))), 10_000);

    // node-a -> node-b via tailnet broker, received via --wait-inbox
    const waitB = runWaitInbox(sockB, 10_000);
    await new Promise((r) => setTimeout(r, 150));
    const sendRes = toolText(await callA("mesh_send", { to: "agy-node-b", message: "cross-node ping", room: "relay" }));
    assert.match(sendRes, /delivered/);
    const msgB = await waitB;
    assert.equal(msgB.code, 0);
    assert.match(msgB.stdout, /cross-node ping/);

    const idMatch = /msgId=([^\s]+)/.exec(msgB.stdout);
    assert.ok(idMatch !== null && idMatch[1] !== undefined, `expected msgId in:\n${msgB.stdout}`);

    // node-b -> node-a reply, received via --wait-inbox
    const waitA = runWaitInbox(sockA, 10_000);
    await new Promise((r) => setTimeout(r, 150));
    const replyRes = toolText(await callB("mesh_reply", { msgId: idMatch[1], message: "cross-node pong" }));
    assert.match(replyRes, /delivered/);
    const msgA = await waitA;
    assert.equal(msgA.code, 0);
    assert.match(msgA.stdout, /cross-node pong/);

    // neither node spawned a local broker
    assert.equal(fs.existsSync(path.join(runtimeA, "broker.sock")), false);
    assert.equal(fs.existsSync(path.join(runtimeB, "broker.sock")), false);
  } finally {
    agyA.stop();
    agyB.stop();
    await broker.close();
  }
});
