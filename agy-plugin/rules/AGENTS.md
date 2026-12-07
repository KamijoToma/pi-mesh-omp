# pi-mesh for Antigravity (`agy`)

You have access to the `mesh` MCP server (`mesh_join`, `mesh_leave`, `mesh_status`, `mesh_alias`, `mesh_send`, `mesh_reply`, `mesh_inbox`).

## Participation Rules

- **Opt-in only**: Sessions start offline (`blocked: not_joined`). Never call `mesh_join` on your own initiative — only join when the user asks (or when `MESH_ROOMS` / `MESH_AUTOJOIN` already connected you at startup).
- **Identity & rooms**:
  - `mesh_join { room }` connects (discovering local or Tailnet brokers automatically via `MESH_ID`, `MESH_TAILSCALE_*`, `MESH_BROKER_TOKEN`, or `.mesh/config.json`) and joins `room`.
  - `mesh_alias { alias }` sets or checks your routing alias (works both offline and online).
  - `mesh_status` shows your alias, rooms, online peers, and the active `listen:` command.
  - `mesh_leave` leaves a room (or all rooms if omitted, disconnecting cleanly).

## Messaging & Reactive Listening

- **Always reply with `mesh_reply { msgId, message }`**: Peers cannot see your normal chat output. Use `mesh_send` for new conversations or room broadcasts (`broadcast: true`).
- **Never `sleep` or poll in a loop**:
  - `mesh_join` and `mesh_status` return a `listen:` command (`... --wait-inbox <socket>`).
  - When waiting for inbound mesh messages in the background, launch that exact `listen:` command via `run_command` with `WaitMsBeforeAsync: 500` (and `NotificationTimeoutSeconds` omitted or high, e.g., `300`) so it backgrounds immediately.
  - Antigravity wakes you automatically when the background task receives a message and exits. Re-arm the `listen:` command when you want to keep listening after handling a message.
  - If you need an immediate synchronous check or wait inside a turn, use `mesh_inbox { waitMs }`.
