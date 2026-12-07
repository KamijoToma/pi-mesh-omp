#!/usr/bin/env node
// mcp/bin.ts — `pimesh-mcp`: stdio MCP server for Claude Code / Antigravity (see server.ts).
import { main, waitInbox } from "./server.js";
if (process.argv[2] === "--wait-inbox") {
    const sockPath = process.argv[3];
    const rawWait = process.argv[4];
    if (!sockPath) {
        process.stderr.write("pimesh-mcp: usage: pimesh-mcp --wait-inbox <socket-path> [wait-ms]\n");
        process.exit(2);
    }
    const waitMs = rawWait !== undefined ? Number(rawWait) : undefined;
    if (waitMs !== undefined && (!Number.isFinite(waitMs) || waitMs < 0)) {
        process.stderr.write(`pimesh-mcp: invalid wait-ms "${rawWait}"\n`);
        process.exit(2);
    }
    waitInbox(sockPath, waitMs)
        .then((res) => {
        process.stdout.write(`${res.text}\n`);
        process.exit(0);
    })
        .catch((err) => {
        process.stderr.write(`pimesh-mcp: ${err instanceof Error ? err.message : String(err)}\n`);
        process.exit(1);
    });
}
else {
    main().catch((err) => {
        process.stderr.write(`pimesh-mcp: ${err instanceof Error ? err.message : String(err)}\n`);
        process.exit(1);
    });
}
