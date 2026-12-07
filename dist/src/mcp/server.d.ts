import { MeshClient, type SendResult } from "../client/client.js";
import type { MeshFrame } from "../protocol/envelope.js";
import { type MeshConfig } from "../shared/config.js";
import { StdioTransport } from "./stdio.js";
export interface McpMeshOptions {
    /** Build a client for the initial room set (config is read at call time). */
    createClient: (rooms: string[]) => MeshClient;
    /** Push inbound frames as claude/channel notifications. */
    push: boolean;
}
export declare function describeSend(r: SendResult): string;
/** One inbound frame as the text the model reads. */
export declare function formatInbound(frame: MeshFrame, self: string): string;
export declare class MeshMcpServer {
    private readonly opts;
    private readonly inbox;
    private readonly waiters;
    private transport;
    private client;
    constructor(opts: McpMeshOptions);
    /** Create the client (offline → connecting). Throws on a refused connect unless `retry`. */
    start(rooms: string[], retry?: boolean): Promise<MeshClient>;
    stop(): Promise<void>;
    attach(transport: StdioTransport): void;
    private onInbound;
    handle(method: string, params: Record<string, unknown>): Promise<unknown>;
    private callTool;
    private waitForInbox;
}
/** Alias for this Claude Code session: MESH_ALIAS, else claude-<rand>. */
export declare function resolveAlias(cfg: Pick<MeshConfig, "alias">): string;
export declare function pushEnabled(env?: NodeJS.ProcessEnv): boolean;
/** Autojoin at startup only when explicitly requested (MESH_ROOMS or MESH_AUTOJOIN). */
export declare function autojoinRequested(env?: NodeJS.ProcessEnv): boolean;
export declare function main(): Promise<void>;
