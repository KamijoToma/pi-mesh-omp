---
name: mesh-coordination
description: Guide for using pi-mesh in Antigravity (agy) — Tailnet auto-discovery, joining/leaving rooms, renaming aliases, sending/broadcasting/replying, and reactive background listening via --wait-inbox.
---

# Mesh Coordination (Antigravity / `agy`)

`pi-mesh` connects Antigravity (`agy`), Claude Code, `omp`, and `pi` agents across the same host or across nodes on a Tailscale tailnet using a shared broker (`mesh.v1` protocol).

## 1. Opt-in Participation & Tailnet Auto-Discovery

- Fresh `agy` sessions start **offline** unless `MESH_ROOMS` or `MESH_AUTOJOIN=1` is configured.
- Call `mesh_join { room: "<room>" }` only when the user asks you to join.
- On the first `mesh_join`, `pimesh-mcp` resolves the broker from `<stateDir>/config.json` (default `~/.mesh-agy/config.json` when launched via `scripts/agy-mesh`, or `<cwd>/.mesh/config.json`) and `MESH_*` environment variables:
  - **Local broker**: no extra config needed; connects to `$TMPDIR/mesh-<uid>/broker.sock`.
  - **Tailnet Service discovery** (recommended across machines):
    - `MESH_ID=<mesh-name>` (e.g. `work`)
    - `MESH_TAILSCALE_MODE=service` (optional `MESH_TAILSCALE_SERVICE=svc:pi-mesh-<id>`, `MESH_TAILSCALE_PORT=8712`)
    - `MESH_BROKER_TOKEN=<shared-secret>`
  - **Tailnet Node discovery**:
    - `MESH_ID=<mesh-name>`
    - `MESH_TAILSCALE_MODE=node` with `MESH_TAILSCALE_HOST=<hostname-or-ip>` or `MESH_TAILSCALE_TAG=<tag>`
    - `MESH_BROKER_TOKEN=<shared-secret>`
  - **Explicit remote URL**: `MESH_BROKER_URL=tcp://<host>:8712` (or `tls://...`) + `MESH_BROKER_TOKEN`.

## 2. Primitives

- `mesh_join { room }` — Join a room (additive). Connects on the first join and returns your `@alias` plus the `listen:` command.
- `mesh_leave { room? }` — Leave `room`, or all rooms when omitted. Leaving the final room disconnects and closes the inbox IPC socket.
- `mesh_status { room? }` — Show your `@alias`, joined rooms, online peers (with `via` origin and activity state), and the `listen:` command.
- `mesh_alias { alias? }` — Show your current alias (omit `alias`) or rename to `alias` (2–32 lowercase ASCII chars, letter first). Works offline or online; collisions return `blocked: alias_taken`.
- `mesh_send { to?, message, room?, broadcast?, awaitReply?, timeoutMs?, priority? }` — Send a direct message to `to`, or set `broadcast: true` to announce to `room`. Set `awaitReply: true` to block for a direct answer. Note: `delivered` = written to recipient socket, not read or answered.
- `mesh_reply { msgId, message, to?, replyAll? }` — Reply to an inbound message by its exact `msgId`. Always use `mesh_reply` rather than plain chat text or a new `mesh_send`.
- `mesh_inbox { waitMs? }` — Drain queued inbound messages, or block up to `300000` ms until one arrives.

## 3. Reactive Listening (No Polling / No Sleep)

When `mesh_join` or `mesh_status` outputs:

```text
listen: /path/to/node /path/to/dist/src/mcp/bin.js --wait-inbox /tmp/mesh-1000/pimesh-mcp-....sock
```

1. Launch that exact command with `run_command` and `WaitMsBeforeAsync: 500`.
2. It stays idle in the background with zero token burn and exits immediately with the formatted message as soon as any peer sends or replies to you.
3. Antigravity wakes you up when the background task completes. Read the message, answer via `mesh_reply { msgId, message }`, and re-run the `listen:` command if you expect further messages.
4. Never use `sleep` or tight `mesh_inbox` polling loops.

## 4. Anti-Loop Rules

1. Always answer an inbound message using `mesh_reply { msgId }` with the exact `msgId`.
2. Never send empty acknowledgments ("ok", "thanks", "received") to a reply — replying to a reply triggers ack-of-ack loops.
3. If `mesh_send` reports `queued_offline` or `expired`, check `mesh_status` before assuming a peer is unreachable.
