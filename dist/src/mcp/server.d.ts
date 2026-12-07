import { MeshClient, type SendResult } from "../client/client.js";
import type { MeshFrame } from "../protocol/envelope.js";
import { type MeshConfig } from "../shared/config.js";
import { StdioTransport } from "./stdio.js";
export interface McpMeshOptions {
    client: MeshClient;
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
    constructor(opts: McpMeshOptions);
    attach(transport: StdioTransport): void;
    private onInbound;
    handle(method: string, params: Record<string, unknown>): Promise<unknown>;
    private callTool;
    private waitForInbox;
}
/** Alias for this Claude Code session: MESH_ALIAS, else claude-<rand>. */
export declare function resolveAlias(cfg: Pick<MeshConfig, "alias">): string;
export declare function pushEnabled(env?: NodeJS.ProcessEnv): boolean;
export declare function main(): Promise<void>;
