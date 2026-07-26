/**
 * Pet Channel Plugin for OpenClaw
 *
 * WebSocket version, supports:
 * - Realtime bidirectional communication
 * - Text messages
 * - Image input (1 image, max 5MB, jpg/png)
 * - Session management via OpenClaw standard APIs
 */
interface AgentEventPayload {
    runId: string;
    seq: number;
    stream: 'lifecycle' | 'tool' | 'assistant' | 'error' | string;
    ts: number;
    data: Record<string, unknown>;
    sessionKey?: string;
}
interface OpenClawPluginApi {
    registerChannel: (channel: any) => void;
    on: (hookName: string, handler: (...args: any[]) => any, options?: {
        priority?: number;
    }) => void;
    runtime?: {
        config?: any;
        channel?: {
            routing?: {
                resolveAgentRoute: (params: any) => {
                    sessionKey: string;
                    agentId: string;
                    accountId?: string;
                } | null;
            };
            session?: {
                resolveStorePath: (store: any, opts: {
                    agentId: string;
                }) => string;
                recordInboundSession: (params: {
                    storePath: string;
                    sessionKey: string;
                    ctx: any;
                    onRecordError: (err: unknown) => void;
                }) => Promise<void>;
                readSessionUpdatedAt?: (params: {
                    storePath: string;
                    sessionKey: string;
                }) => number | undefined;
            };
            reply?: {
                finalizeInboundContext: (params: any) => any;
                dispatchReplyWithBufferedBlockDispatcher: (params: any) => Promise<void>;
            };
            text?: {
                chunkMarkdownText: (text: string, limit: number) => string[];
            };
        };
        events?: {
            onAgentEvent: (listener: (evt: AgentEventPayload) => void) => () => void;
        };
        log?: (msg: string) => void;
        error?: (msg: string) => void;
    };
}
declare const _default: {
    id: string;
    name: string;
    description: string;
    configSchema: {
        type: string;
        additionalProperties: boolean;
        properties: {
            port: {
                type: string;
                default: number;
                description: string;
            };
            host: {
                type: string;
                default: string;
                description: string;
            };
            apiToken: {
                type: string;
                description: string;
            };
        };
    };
    register: (api: OpenClawPluginApi) => void;
};
export default _default;
