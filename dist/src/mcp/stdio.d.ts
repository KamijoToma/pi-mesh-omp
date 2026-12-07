import type { Readable, Writable } from "node:stream";
export interface JsonRpcRequest {
    jsonrpc: "2.0";
    id?: string | number;
    method: string;
    params?: Record<string, unknown>;
}
export type RequestHandler = (method: string, params: Record<string, unknown>) => Promise<unknown>;
export type NotificationHandler = (method: string, params: Record<string, unknown>) => void;
export declare class StdioTransport {
    private readonly input;
    private readonly output;
    private readonly onRequest;
    private readonly onNotification;
    private readonly onClose;
    private buf;
    constructor(input: Readable, output: Writable, onRequest: RequestHandler, onNotification: NotificationHandler, onClose: () => void);
    start(): void;
    /** Server → client notification (e.g. notifications/claude/channel). */
    notify(method: string, params: Record<string, unknown>): void;
    private write;
    private dispatch;
}
export declare class RpcError extends Error {
    readonly code: number;
    constructor(code: number, message: string);
}
