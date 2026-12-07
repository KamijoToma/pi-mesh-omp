import { MeshClient, type SendResult } from "../client/client.js";
import { type MeshFrame } from "../protocol/envelope.js";
import { type MeshConfig } from "../shared/config.js";
import { StdioTransport } from "./stdio.js";
export interface McpMeshOptions {
    /** Initial alias (defaults to resolveAlias({})). */
    alias?: string;
    /** Build a client for the initial room set (config is read at call time). */
    createClient: (rooms: string[], alias: string) => MeshClient;
    /** Push inbound frames as claude/channel notifications. */
    push: boolean;
    /** Expose a local ephemeral inbox IPC waiter for reactive background listening (defaults to !push). */
    inboxIpc?: boolean;
    /** Path to the pimesh-mcp bin used in `listen:` hints (defaults to resolved ./bin.js). */
    binPath?: string;
}
export declare function describeSend(r: SendResult): string;
/** One inbound frame as the text the model reads. */
export declare function formatInbound(frame: MeshFrame, self: string): string;
export declare class MeshMcpServer {
    private readonly opts;
    private readonly inbox;
    private readonly waiters;
    private readonly ipcWaiters;
    private readonly ipcEnabled;
    private alias;
    private transport;
    private client;
    private ipcServer;
    private ipcPath;
    private exitCleanup;
    constructor(opts: McpMeshOptions);
    /** Create the client (offline → connecting). Throws on a refused connect unless `retry`. */
    start(rooms: string[], retry?: boolean): Promise<MeshClient>;
    stop(): Promise<void>;
    attach(transport: StdioTransport): void;
    private startIpc;
    private stopIpc;
    private handleIpcConnection;
    private listenCommand;
    private onInbound;
    handle(method: string, params: Record<string, unknown>): Promise<unknown>;
    private callTool;
    private waitForInbox;
}
/** Alias for this MCP session: MESH_ALIAS, else <MESH_ALIAS_PREFIX|claude>-<rand>. */
export declare function resolveAlias(cfg: Pick<MeshConfig, "alias">, env?: NodeJS.ProcessEnv): string;
export declare function pushEnabled(env?: NodeJS.ProcessEnv): boolean;
export declare function inboxIpcEnabled(env?: NodeJS.ProcessEnv, push?: boolean): boolean;
/** Autojoin at startup only when explicitly requested (MESH_ROOMS or MESH_AUTOJOIN). */
export declare function autojoinRequested(env?: NodeJS.ProcessEnv): boolean;
export interface InboxWaitResult {
    status: "messages" | "timeout" | "disconnected";
    text: string;
}
/** Client helper for `pimesh-mcp --wait-inbox <socket-path> [waitMs]`. */
export declare function waitInbox(sockPath: string, waitMs?: number): Promise<InboxWaitResult>;
export declare function main(): Promise<void>;
