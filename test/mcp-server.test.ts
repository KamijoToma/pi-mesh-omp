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
  for (const k of ["MESH_BROKER_URL", "MESH_BROKER_TOKEN", "MESH_LISTEN", "MESH_ID", "MESH_ALIAS", "MESH_ROOMS", "MESH_POLICY"]) delete base[k];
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
