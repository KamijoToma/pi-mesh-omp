#!/usr/bin/env node
// mcp/bin.ts — `pimesh-mcp`: stdio MCP server for Claude Code (see server.ts).
import { main } from "./server.js";

main().catch((err: unknown) => {
  process.stderr.write(`pimesh-mcp: ${err instanceof Error ? err.message : String(err)}\n`);
  process.exit(1);
});
