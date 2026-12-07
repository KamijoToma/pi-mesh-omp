// mcp/stdio.ts — minimal, dependency-free MCP stdio transport (newline-
// delimited JSON-RPC 2.0). The mesh package stays zero-dependency, so this
// implements only what a tools+channel server needs.
import type { Readable, Writable } from "node:stream";

export interface JsonRpcRequest {
  jsonrpc: "2.0";
  id?: string | number;
  method: string;
  params?: Record<string, unknown>;
}

export type RequestHandler = (method: string, params: Record<string, unknown>) => Promise<unknown>;
export type NotificationHandler = (method: string, params: Record<string, unknown>) => void;

export class StdioTransport {
  private buf = "";

  constructor(
    private readonly input: Readable,
    private readonly output: Writable,
    private readonly onRequest: RequestHandler,
    private readonly onNotification: NotificationHandler,
    private readonly onClose: () => void,
  ) {}

  start(): void {
    this.input.setEncoding("utf8");
    this.input.on("data", (chunk: string) => {
      this.buf += chunk;
      let nl: number;
      while ((nl = this.buf.indexOf("\n")) !== -1) {
        const line = this.buf.slice(0, nl).trim();
        this.buf = this.buf.slice(nl + 1);
        if (line !== "") void this.dispatch(line);
      }
    });
    this.input.on("end", this.onClose);
    this.input.on("close", this.onClose);
  }

  /** Server → client notification (e.g. notifications/claude/channel). */
  notify(method: string, params: Record<string, unknown>): void {
    this.write({ jsonrpc: "2.0", method, params });
  }

  private write(message: unknown): void {
    this.output.write(JSON.stringify(message) + "\n");
  }

  private async dispatch(line: string): Promise<void> {
    let msg: JsonRpcRequest;
    try {
      msg = JSON.parse(line) as JsonRpcRequest;
    } catch {
      this.write({ jsonrpc: "2.0", id: null, error: { code: -32700, message: "parse error" } });
      return;
    }
    if (typeof msg.method !== "string") return; // a response to us — we send no requests
    const params = msg.params ?? {};
    if (msg.id === undefined) {
      this.onNotification(msg.method, params);
      return;
    }
    try {
      const result = await this.onRequest(msg.method, params);
      this.write({ jsonrpc: "2.0", id: msg.id, result });
    } catch (err) {
      const code = err instanceof RpcError ? err.code : -32603;
      this.write({ jsonrpc: "2.0", id: msg.id, error: { code, message: err instanceof Error ? err.message : String(err) } });
    }
  }
}

export class RpcError extends Error {
  constructor(readonly code: number, message: string) {
    super(message);
  }
}
