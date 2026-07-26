/**
 * Pet Channel Plugin for OpenClaw
 *
 * WebSocket version, supports:
 * - Realtime bidirectional communication
 * - Text messages
 * - Image input (1 image, max 5MB, jpg/png)
 * - Session management via OpenClaw standard APIs
 */

import * as http from 'http';
import * as fs from 'fs';
import * as path from 'path';
import * as crypto from 'crypto';
import { execFile } from 'child_process';
import sharp from 'sharp';
import WebSocket from 'ws';
import Database from 'better-sqlite3';

// Constants
const CHANNEL_ID = 'pet';
const MAX_IMAGE_SIZE_MB = 20;
const MAX_IMAGE_SIZE_BYTES = MAX_IMAGE_SIZE_MB * 1024 * 1024;
const SESSION_TIMEOUT_MS = 30 * 60 * 1000; // 30 minutes
const BATCH_TIMEOUT_MS = 30 * 1000; // 30 seconds — auto-end batch if no activity
// Media download tokens used to expire after 5 min, which was fine for small
// images. Once we started serving generic files (up to 100 MB) over the same
// token system, slow networks hit the cap mid-download. 30 minutes leaves
// plenty of slack for a 100 MB file on a 1 MB/s link with a few retries.
const MEDIA_TOKEN_EXPIRY_MS = 30 * 60 * 1000;
// Outbound generic-file size cap. Larger files are rejected at sendMedia time
// so the agent gets an immediate error string back instead of silently failing
// halfway through a download.
const MAX_OUTBOUND_FILE_SIZE_BYTES = 100 * 1024 * 1024; // 100 MB

// Hot-reload persistence key on globalThis.
// When OpenClaw hot-reloads the plugin, the module is re-evaluated and
// a new PetChannelPlugin instance is created.  Critical runtime state
// (bestKnownConfig, channelRuntime, WebSocket server, client map, etc.)
// would be lost.  We stash it on globalThis so the new instance can
// recover automatically.
const HOT_STATE_KEY = '__pet_channel_hot_state__';
interface HotState {
  bestKnownConfig: any;
  channelRuntime: any;
  runtimeLog: ((msg: string) => void) | undefined;
  runtimeError: ((msg: string) => void) | undefined;
  httpServer: http.Server | null;
  wss: WebSocket.Server | null;
  clients: Map<string, WSClientConnection>;
  lastActivity: Map<string, number>;
  userAgentMap: Map<string, string>;
  userLocations: Map<string, UserLocationData>;
  dispatchQueue: Promise<void>;
  weatherPushTimer: ReturnType<typeof setInterval> | null;
}
function getHotState(): HotState | undefined {
  return (globalThis as any)[HOT_STATE_KEY];
}
function setHotState(state: HotState): void {
  (globalThis as any)[HOT_STATE_KEY] = state;
}

// User location data for weather push
// Key is familyRole (e.g. 'son', 'dad', 'mom') when available, otherwise userId
interface UserLocationData {
  latitude: number;
  longitude: number;
  city: string | null;
  jpushRegistrationId: string | null;
  familyRole: string | null;
  /** Preferred weather push time, e.g. "07:00" or "07:30". Only half-hour or on-the-hour values. */
  weatherPushTime: string | null;
  /** Date string (YYYY-MM-DD) of the last successful weather push, to avoid duplicate pushes. */
  lastWeatherPushDate: string | null;
  updatedAt: string;
}

// Plugin config
interface PetChannelConfig {
  port: number;
  host: string;
  apiToken: string;
}

// Image batch state for a client in batch-receive mode
interface ImageBatchState {
  batchId: string;
  expectedCount: number;
  receivedPaths: string[];
  timeoutTimer: ReturnType<typeof setTimeout> | null;
}

// Outbound media batch state: accumulates multiple sendMedia calls
// from a single OpenClaw deliver loop into one WebSocket message.
interface OutboundMediaBatch {
  caption: string;
  images: Array<{ filePath: string; filename: string; mimeType: string }>;
  timer: ReturnType<typeof setTimeout>;
  flushPromiseResolvers: Array<(value: { channel: string; messageId: string }) => void>;
}

// Outbound generic-file batch — same shape as OutboundMediaBatch but routed
// through file_reply / files_reply instead of image_reply / images_reply.
// We keep it as a parallel structure (rather than reusing OutboundMediaBatch)
// so the image fast-path stays untouched: image rendering on the client expects
// thumbnail-friendly behaviour, while files render as a tappable card with a
// type icon, filename, and size — different UI, different protocol.
interface OutboundFileBatch {
  caption: string;
  files: Array<{ filePath: string; filename: string; mimeType: string; size: number }>;
  timer: ReturnType<typeof setTimeout>;
  flushPromiseResolvers: Array<(value: { channel: string; messageId: string }) => void>;
}

// Temporary token for HTTP media download
interface MediaToken {
  filePath: string;
  mimeType: string;
  expiresAt: number;
}

// Manifest entry for a session-stored image
interface ManifestEntry {
  filename: string;
  path: string;
  savedAt: string;
  fileSize: number;
  batchId: string;
}

// JPush Server API constants
const JPUSH_API_URL = 'https://api.jpush.cn/v3/push';
// JPush credentials are injected via environment variables (e.g. from
// ~/.openclaw/.env), never hard-coded in the repo. See .env.example.
const JPUSH_APP_KEY = process.env.PET_JPUSH_APP_KEY || '';
const JPUSH_MASTER_SECRET = process.env.PET_JPUSH_MASTER_SECRET || '';

// WebSocket client connection
interface WSClientConnection {
  ws: WebSocket;
  userId: string | null;
  sessionKey: string | null;
  agentId: string | null;
  isAuthenticated: boolean;
  /** Active image batch state (null when not in batch mode). */
  batchState: ImageBatchState | null;
  /** Family role identifier (e.g. "son", "mother", "father"). */
  familyRole: string | null;
  /** Display name for the agent to address this user. */
  displayName: string | null;
  /** Conversation ID: unique per conversation, regenerated on new_conversation. */
  conversationId: string | null;
  /** JPush Registration ID for push notifications. */
  jpushRegistrationId: string | null;
  /** User's latitude for weather push. */
  latitude: number | null;
  /** User's longitude for weather push. */
  longitude: number | null;
  /** User's city name for weather push. */
  city: string | null;
  /** Random session suffix: generated on each new_conversation to produce a unique sessionKey. */
  sessionSuffix: string | null;
}

// Agent event payload type (matches OpenClaw's AgentEventPayload)
interface AgentEventPayload {
  runId: string;
  seq: number;
  stream: 'lifecycle' | 'tool' | 'assistant' | 'error' | string;
  ts: number;
  data: Record<string, unknown>;
  sessionKey?: string;
}

// Face detection result for a single image
interface FaceDetectImageResult {
  image: string;
  faces_detected: number;
  members_detected: string[];
  owner_detected: boolean;
  annotated_image?: string;
  faces: Array<{
    index: number;
    matched_member: string | null;
    best_similarity: number | null;
    age: number;
    gender: string;
  }>;
}

interface FaceDetectOutput {
  success: boolean;
  members_found: string[];
  total_faces: number;
  results: FaceDetectImageResult[];
}

// OpenClaw Plugin API (typed for what we use)
interface OpenClawPluginApi {
  registerChannel: (channel: any) => void;
  on: (hookName: string, handler: (...args: any[]) => any, options?: { priority?: number }) => void;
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
        resolveStorePath: (store: any, opts: { agentId: string }) => string;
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

/**
 * Pet Channel Plugin main class
 */
// Face detection script path
const FACE_DETECT_SCRIPT = path.join(process.env.USERPROFILE || process.env.HOME || '', '.openclaw', 'scripts', 'face_detect.py');
// Map from familyRole (as sent by Android app) to face_detect.py --member value
const FAMILY_ROLE_TO_MEMBER: Record<string, string> = {
  'son': 'son',
  'mother': 'mother',
  'father': 'father',
  // Chinese aliases from Android app
  '儿子': 'son',
  '母亲': 'mother',
  '父亲': 'father',
};

class PetChannelPlugin {
  private api: OpenClawPluginApi | null = null;
  /** Pending face detection result to be injected via before_prompt_build hook. */
  private pendingFaceDetectResult: Map<string, { result: FaceDetectOutput; originalPaths: Map<string, string> }> = new Map();
  private config: PetChannelConfig = {
    port: 8767,
    host: '0.0.0.0',
    apiToken: 'pet_default_token_2026',
  };
  private httpServer: http.Server | null = null;
  private wss: WebSocket.Server | null = null;
  private mediaPath: string;

  // WebSocket connection management: userId -> WSClientConnection
  private clients: Map<string, WSClientConnection> = new Map();

  // Track last activity per user for cleanup
  private lastActivity: Map<string, number> = new Map();

  // Track userId -> agentId mapping so we can resolve workspace even after client disconnects
  private userAgentMap: Map<string, string> = new Map();

  // Persisted user location data for weather push (userId -> location)
  private userLocations: Map<string, UserLocationData> = new Map();
  private locationsFilePath: string;

  // Dispatch mutex: serialize dispatchToOpenClaw calls to prevent
  // concurrent dispatches from mutating shared OpenClaw config state.
  private dispatchQueue: Promise<void> = Promise.resolve();

  // Snapshot of the richest (most complete) config ever seen from OpenClaw.
  // Hot-reloads can pass in a stripped-down default config that lacks
  // agents/bindings — we detect this and keep the richer version.
  private bestKnownConfig: any = null;

  // Agent event listener cleanup function
  private agentEventUnsubscribe: (() => void) | null = null;

  // Map sessionKey -> Set<userId> for routing agent events to the right WS clients
  private sessionToUsers: Map<string, Set<string>> = new Map();

  // Map runId -> userId for routing agent events when sessionKey is unavailable.
  // OpenClaw strips sessionKey from events for non-webchat channels (isControlUiVisible=false),
  // so we need a secondary routing strategy based on the agent run ID.
  private runToUser: Map<string, string> = new Map();

  // Set of userIds that currently have an active dispatch in progress.
  // Used to correlate lifecycle "start" events (which carry runId but no sessionKey)
  // with the user who triggered the dispatch.
  private activeDispatches: Map<string, string> = new Map(); // userId -> "pending" marker

  // Accumulated text buffer per runId for stream_delta (to send full text, not just delta)
  private streamTextBuffers: Map<string, string> = new Map();

  // Outbound media batch buffer: userId -> batch (for aggregating multiple sendMedia calls)
  private outboundMediaBatches: Map<string, OutboundMediaBatch> = new Map();

  // Outbound generic-file batch buffer: userId -> batch. Populated when
  // sendMedia is called with a non-image mimeType. Flushed as file_reply /
  // files_reply via flushOutboundFileBatch on the same 200ms idle window.
  private outboundFileBatches: Map<string, OutboundFileBatch> = new Map();

  // Temporary media download tokens: token -> MediaToken
  private mediaTokens: Map<string, MediaToken> = new Map();

  // Weather push scheduler timer reference
  private weatherPushTimer: ReturnType<typeof setInterval> | null = null;

  // Pending cron alarm registry: maps alarmId -> { agentId, triggerAt, reminderText }
  // Used to correlate outbound cron reminder messages with local alarms on the Android client.
  // When the agent's reply contains [CRON_REMINDER:jobId:jobName], we look up the matching
  // alarm by jobName and attach the alarmId to the JPush extras for precise matching.
  private pendingCronAlarms: Map<string, { agentId: string; triggerAt: string; reminderText: string; jobName: string }> = new Map();

  constructor() {
    this.mediaPath = path.join(
      process.env.USERPROFILE || process.env.HOME || '',
      '.openclaw', 'media', 'pet'
    );
    this.locationsFilePath = path.join(
      process.env.USERPROFILE || process.env.HOME || '',
      '.openclaw', 'pet-user-locations.json'
    );
    this.ensureDirectories();
    this.loadUserLocations();

    // Recover state from a previous instance that was discarded by hot-reload
    const prev = getHotState();
    if (prev) {
      console.log('Hot-reload detected: recovering previous runtime state');
      this.bestKnownConfig = prev.bestKnownConfig;
      this.httpServer = prev.httpServer;
      this.wss = prev.wss;
      this.clients = prev.clients;
      this.lastActivity = prev.lastActivity;
      this.userAgentMap = prev.userAgentMap ?? new Map();
      this.userLocations = prev.userLocations ?? this.userLocations;
      this.dispatchQueue = prev.dispatchQueue;
      // Recover weather push timer (clear old one, will be re-started)
      if (prev.weatherPushTimer) {
        clearInterval(prev.weatherPushTimer);
      }
      // Reconstruct this.api.runtime from saved pieces
      // (will be fully assembled once register() is called)
      this._savedChannelRuntime = prev.channelRuntime;
      this._savedRuntimeLog = prev.runtimeLog;
      this._savedRuntimeError = prev.runtimeError;
    }
  }

  // Temporary holders for hot-reload recovery (set in constructor, consumed in register)
  private _savedChannelRuntime: any = null;
  private _savedRuntimeLog: ((msg: string) => void) | undefined = undefined;
  private _savedRuntimeError: ((msg: string) => void) | undefined = undefined;

  /** Ensure directories exist */
  private ensureDirectories(): void {
    if (!fs.existsSync(this.mediaPath)) {
      fs.mkdirSync(this.mediaPath, { recursive: true });
    }
  }

  /** Persist current state to globalThis for hot-reload recovery */
  private persistHotState(): void {
    setHotState({
      bestKnownConfig: this.bestKnownConfig,
      channelRuntime: this.api?.runtime?.channel ?? this._savedChannelRuntime,
      runtimeLog: this.api?.runtime?.log ?? this._savedRuntimeLog,
      runtimeError: this.api?.runtime?.error ?? this._savedRuntimeError,
      httpServer: this.httpServer,
      wss: this.wss,
      clients: this.clients,
      lastActivity: this.lastActivity,
      userAgentMap: this.userAgentMap,
      userLocations: this.userLocations,
      dispatchQueue: this.dispatchQueue,
      weatherPushTimer: this.weatherPushTimer,
    });
  }

  /** Plugin registration entry point */
  register(api: OpenClawPluginApi): void {
    // Preserve existing runtime if we already have one (hot-reload scenario)
    const existingRuntime = this.api?.runtime;
    const existingChannel = existingRuntime?.channel;
    this.api = api;

    // Hot-reload strategy:
    // The new `api` from register() may carry a runtime.channel, but it has NOT
    // been through startAccount() so its internal state (session store, model
    // provider, etc.) may be incomplete.  The channelRuntime from a previous
    // startAccount() call *is* fully initialised.
    //
    // Therefore we ALWAYS prefer:  startAccount runtime  >  saved runtime  >  new api runtime  >  nothing.
    if (existingChannel) {
      // We had a fully-initialised runtime from startAccount — keep it.
      this.api.runtime = {
        ...this.api.runtime,           // keep any new top-level props the new api provides
        config: this.bestKnownConfig,  // always use the richest config
        channel: existingChannel,      // keep the startAccount channel
        log: existingRuntime?.log ?? this.api.runtime?.log,
        error: existingRuntime?.error ?? this.api.runtime?.error,
      };
      console.log('Pet Channel Plugin registered (hot-reload, kept startAccount channel runtime)');
    } else if (this._savedChannelRuntime) {
      // Recovered from globalThis (module was re-evaluated)
      this.api.runtime = {
        ...this.api.runtime,
        config: this.bestKnownConfig,
        channel: this._savedChannelRuntime,
        log: this._savedRuntimeLog ?? this.api.runtime?.log,
        error: this._savedRuntimeError ?? this.api.runtime?.error,
      };
      console.log('Pet Channel Plugin registered (hot-reload, restored from globalThis)');
    } else if (api.runtime?.channel) {
      // First register() where api already has runtime — use it as-is
      if (this.bestKnownConfig) {
        this.api.runtime!.config = this.bestKnownConfig;
      }
      console.log('Pet Channel Plugin registered (first boot, api provided runtime)');
    } else {
      console.log('Pet Channel Plugin registered (first boot, no runtime yet)');
    }
    // Subscribe to agent events for real-time streaming
    this.subscribeToAgentEvents();

    this.persistHotState();

    // Register before_prompt_build hook to inject face detection context
    // Uses userId as key since sessionKey is not yet known at detection time.
    // The dispatch queue serializes per-user, so this is safe.
    api.on('before_prompt_build', (_event: any, ctx: any) => {
      // Try to extract userId from sessionKey pattern: agent:<id>:pet:default:direct:<userId>[:suffix]
      const sk = ctx?.sessionKey || '';
      const skParts = sk.split(':');
      // Find the part after 'direct'
      const directIdx = skParts.indexOf('direct');
      const userId = directIdx >= 0 && directIdx + 1 < skParts.length ? skParts[directIdx + 1] : null;
      if (!userId) return;

      const pending = this.pendingFaceDetectResult.get(userId);
      if (!pending) return;
      // Consume the pending result (one-shot)
      this.pendingFaceDetectResult.delete(userId);

      const { result, originalPaths } = pending;
      // Build context injection
      const lines: string[] = [];
      lines.push('[系统自动人脸检测结果 — 插件已预执行，无需再调用 face_detect.py]');
      lines.push('检测到 ' + result.total_faces + ' 张人脸，识别出家庭成员：' + (result.members_found.length > 0 ? result.members_found.join(', ') : '无'));
      for (const imgResult of result.results) {
        if (imgResult.members_detected.length > 0) {
          const faceDetails = imgResult.faces
            .filter((f: any) => f.matched_member)
            .map((f: any) => '#' + f.index + ' ' + f.matched_member!.toUpperCase() + ' (' + f.gender + ', ~' + f.age + ')')
            .join('; ');
          lines.push('  ' + imgResult.image + ': ' + faceDetails);
        }
      }
      if (originalPaths.size > 0) {
        lines.push('');
        lines.push('⚠️ 注意：你看到的图片已经是标注图（带有成员标记框），原图路径映射如下：');
        for (const [annotated, original] of originalPaths.entries()) {
          lines.push('  标注图: ' + path.basename(annotated) + ' ← 原图: ' + original);
        }
        lines.push('在需要原图的场景（如保存到云盘），请使用上方的原图路径，不要使用标注图。');
      }
      lines.push('');
      lines.push('请根据标注图中的成员标记框（绿色=son，品红=mother，橙色=father）来理解「谁在哪、在做什么」。');
      lines.push('回复时请内化认知，像真人朋友一样自然回复，禁止提及人脸识别/检测等技术词汇。');

      return {
        prependContext: lines.join('\n'),
      };
    }, { priority: 50 });

    api.registerChannel({
      id: CHANNEL_ID,
      meta: {
        id: CHANNEL_ID,
        label: 'Desktop Pet',
        selectionLabel: 'Desktop Pet',
        blurb: 'Desktop pet WebSocket channel plugin',
        order: 90,
      },

      capabilities: {
        chatTypes: ['direct'],
        reactions: false,
        threads: false,
        media: true,
        nativeCommands: false,
        blockStreaming: true,
      },

      config: {
        listAccountIds: () => ['default'],
        resolveAccount: () => ({ accountId: 'default', enabled: true }),
        defaultAccountId: () => 'default',
      },

      messaging: {
        targetResolver: {
          hint: 'Use the WebSocket userId (e.g. "pet-<timestamp>-<random>")',
          looksLikeId: (raw: string) => raw.length > 0,
        },
      },

      outbound: {
        deliveryMode: 'direct',
        textChunkLimit: 2000,
        sendText: async ({ to, text }: { to: string; text: string }) => {
          await this.sendReplyToClient(to, text);
          return { channel: CHANNEL_ID, messageId: 'pet-' + String(Date.now()) };
        },
        sendMedia: async ({ to, text, mediaUrl, mediaLocalRoots }: {
          to: string;
          text?: string;
          mediaUrl?: string;
          mediaLocalRoots?: string[];
        }) => {
          // Aggregate multiple sendMedia calls from a single OpenClaw deliver
          // loop into one WebSocket message.  OpenClaw's deliver.ts calls
          // sendMedia sequentially (await in a for-of loop) for each mediaUrl
          // in a payload.  The first call carries the caption text; subsequent
          // calls have empty text.  We buffer these calls and flush after a
          // short idle window (~200ms) so they arrive as a single images_reply.
          if (!mediaUrl) {
            return { channel: CHANNEL_ID, messageId: 'pet-media-' + String(Date.now()) };
          }

          try {
            // Resolve the media file path immediately (no base64 encoding needed)
            const { filePath, filename, mimeType } = this.resolveMediaFilePath(mediaUrl, mediaLocalRoots);

            // Branch on mime type. Images keep the existing image_reply /
            // images_reply path so the thumbnail-rendering UI on the client
            // is undisturbed. Anything else (pdf, doc, zip, audio, video,
            // octet-stream, …) is funnelled into the generic file pipeline
            // which the client renders as a tappable file card.
            if (!mimeType.startsWith('image/')) {
              // Enforce the outbound size cap up-front so the agent receives
              // a synchronous error it can surface back to the user, instead
              // of pushing 100 MB+ over a token URL only for the client to
              // give up partway through.
              let size = 0;
              try {
                size = fs.statSync(filePath).size;
              } catch {
                /* fall through — handled below */
              }
              if (size > MAX_OUTBOUND_FILE_SIZE_BYTES) {
                throw new Error(
                  '文件 ' + filename + ' 超过 ' +
                  Math.floor(MAX_OUTBOUND_FILE_SIZE_BYTES / (1024 * 1024)) +
                  'MB 上限，无法发送（实际 ' +
                  (size / (1024 * 1024)).toFixed(1) + 'MB）'
                );
              }

              let fbatch = this.outboundFileBatches.get(to);
              if (fbatch) {
                clearTimeout(fbatch.timer);
                fbatch.files.push({ filePath, filename, mimeType, size });
              } else {
                fbatch = {
                  caption: text?.trim() || '',
                  files: [{ filePath, filename, mimeType, size }],
                  timer: null!,
                  flushPromiseResolvers: [],
                };
                this.outboundFileBatches.set(to, fbatch);
              }

              const fileResultPromise = new Promise<{ channel: string; messageId: string }>((resolve) => {
                fbatch!.flushPromiseResolvers.push(resolve);
              });

              const currentFileBatch = fbatch;
              currentFileBatch.timer = setTimeout(() => {
                this.flushOutboundFileBatch(to);
              }, 200);

              return fileResultPromise;
            }

            let batch = this.outboundMediaBatches.get(to);
            if (batch) {
              // Existing batch: append image and reset flush timer
              clearTimeout(batch.timer);
              batch.images.push({ filePath, filename, mimeType });
            } else {
              // New batch: initialise with caption from the first call
              batch = {
                caption: text?.trim() || '',
                images: [{ filePath, filename, mimeType }],
                timer: null!,
                flushPromiseResolvers: [],
              };
              this.outboundMediaBatches.set(to, batch);
            }

            // Return a promise that resolves when the batch is flushed.
            // This keeps OpenClaw's deliver loop waiting, which is fine because
            // the loop is sequential — the next sendMedia won't arrive until
            // we resolve.  But we actually resolve immediately so the next
            // call can come in quickly and join the batch.
            const resultPromise = new Promise<{ channel: string; messageId: string }>((resolve) => {
              batch!.flushPromiseResolvers.push(resolve);
            });

            // Reset the flush timer: flush after 200ms of no new sendMedia calls
            const currentBatch = batch;
            currentBatch.timer = setTimeout(() => {
              this.flushOutboundMediaBatch(to);
            }, 200);

            return resultPromise;
          } catch (err) {
            console.error('pet: sendMedia error for ' + to + ':', err);
            // Fallback: send as text with the media path
            if (text?.trim()) {
              await this.sendReplyToClient(to, text);
            }
            await this.sendReplyToClient(to, '📎 ' + mediaUrl);
            return { channel: CHANNEL_ID, messageId: 'pet-media-' + String(Date.now()) };
          }
        },
      },

      status: {
        probe: async () => ({
          ok: this.wss !== null,
          status: this.wss ? 'connected' : 'disconnected',
        }),
      },

      heartbeat: {
        beat: async () => {
          this.cleanupExpiredConnections();
          this.cleanupExpiredMediaTokens();
          return { ok: true };
        },
      },

      gateway: {
        startAccount: async (ctx: any) => {
          console.log('Pet Channel Gateway starting...');
          // ctx.runtime is RuntimeEnv (log/error/exit only).
          // ctx.channelRuntime is PluginRuntime["channel"] with routing/session/reply APIs.
          // ctx.cfg is the full OpenClaw config.
          if (ctx.channelRuntime) {
            // Detect whether the incoming cfg is "rich" (has agents/bindings)
            // or a default skeleton produced by a hot-reload.
            const incomingCfg = ctx.cfg;
            const hasAgentsList = Array.isArray(incomingCfg?.agents?.list) && incomingCfg.agents.list.length > 0;
            const hasBindings = Array.isArray(incomingCfg?.bindings) && incomingCfg.bindings.length > 0;
            const isRichConfig = hasAgentsList || hasBindings;

            if (isRichConfig || !this.bestKnownConfig) {
              // First boot or a genuinely complete config → adopt it.
              // Store the original reference (not a deep clone) to preserve
              // SecretRef objects and other non-serialisable fields that model
              // providers need for API-key resolution.
              this.bestKnownConfig = incomingCfg;
              console.log('Config adopted (agents.list=' + (incomingCfg?.agents?.list?.length ?? 0) +
                ', bindings=' + (incomingCfg?.bindings?.length ?? 0) + ')');
            } else {
              // Hot-reload passed a stripped-down config — keep the richer one.
              console.warn('Hot-reload config lacks agents/bindings (agents.list=' +
                (incomingCfg?.agents?.list?.length ?? 0) + ', bindings=' +
                (incomingCfg?.bindings?.length ?? 0) + '); keeping previous rich config (agents.list=' +
                (this.bestKnownConfig?.agents?.list?.length ?? 0) + ', bindings=' +
                (this.bestKnownConfig?.bindings?.length ?? 0) + ')');
            }

            this.api = {
              ...this.api!,
              runtime: {
                ...this.api!.runtime,   // preserve existing fields (especially `events`)
                config: this.bestKnownConfig,
                channel: ctx.channelRuntime,
                log: ctx.runtime?.log ?? this.api!.runtime?.log,
                error: ctx.runtime?.error ?? this.api!.runtime?.error,
              },
            };
                        console.log('Channel runtime acquired from Gateway');
                    } else {
                        console.warn('channelRuntime not available in gateway context');
                    }
                    this.persistHotState();

                    // Re-subscribe to agent events now that runtime is fully available
                    this.subscribeToAgentEvents();

                    this.startWebSocketServer();
                    console.log('Pet Channel Gateway started');

          // CRITICAL: Return a Promise that stays pending while the server is alive.
          // If this resolves immediately, OpenClaw thinks the channel crashed and
          // triggers auto-restart, causing EADDRINUSE on the second attempt.
          return new Promise<void>((resolve) => {
            if (this.httpServer) {
              this.httpServer.on('close', () => {
                console.log('Pet Channel HTTP server closed, startAccount promise resolved');
                resolve();
              });
            }
          });
        },

        logoutAccount: async () => {
          console.log('Pet Channel Gateway stopping...');
          if (this.wss) { this.wss.close(); this.wss = null; }
          if (this.httpServer) { this.httpServer.close(); this.httpServer = null; }
          console.log('Pet Channel Gateway stopped');
          return { cleared: true, envToken: false, loggedOut: true };
        },
      },
    });
  }

  /**
   * Subscribe to OpenClaw agent events via the plugin runtime API.
   * This allows us to forward real-time stream deltas, tool calls, and
   * lifecycle events to connected WebSocket clients — matching what the
   * Control UI sees.
   */
  private subscribeToAgentEvents(): void {
    console.log('pet: [diag] subscribeToAgentEvents called, runtime exists=' + !!this.api?.runtime + ', events exists=' + !!this.api?.runtime?.events + ', onAgentEvent exists=' + !!this.api?.runtime?.events?.onAgentEvent);
    const onAgentEvent = this.api?.runtime?.events?.onAgentEvent;
    if (!onAgentEvent) {
      console.log('pet: onAgentEvent not available yet, will retry on startAccount');
      return;
    }

    // Avoid duplicate subscriptions (hot-reload)
    if (this.agentEventUnsubscribe) {
      console.log('pet: [diag] unsubscribing previous agent event listener');
      this.agentEventUnsubscribe();
      this.agentEventUnsubscribe = null;
    }

    this.agentEventUnsubscribe = onAgentEvent((evt: AgentEventPayload) => {
      this.handleAgentEvent(evt);
    });
    console.log('pet: subscribed to agent events (success)');
  }

  /**
   * Handle an incoming agent event and forward to the relevant WS clients.
   */
  private handleAgentEvent(evt: AgentEventPayload): void {
    let targetUserIds: Set<string> | undefined;

    // Strategy 1: Route by sessionKey (when available)
    if (evt.sessionKey) {
      targetUserIds = this.sessionToUsers.get(evt.sessionKey);
    }

    // Strategy 2: Route by runId mapping (when sessionKey is stripped by OpenClaw)
    if ((!targetUserIds || targetUserIds.size === 0) && evt.runId) {
      const userId = this.runToUser.get(evt.runId);
      if (userId) {
        targetUserIds = new Set([userId]);
      }
    }

    // Strategy 3: For lifecycle "start" events, correlate with active dispatches
    if ((!targetUserIds || targetUserIds.size === 0) && evt.stream === 'lifecycle' && evt.runId) {
      const phase = typeof evt.data?.phase === 'string' ? evt.data.phase : '';
      if (phase === 'start') {
        // Find the user with an active dispatch and register this runId
        for (const [userId, marker] of this.activeDispatches) {
          if (marker === 'pending') {
            this.runToUser.set(evt.runId, userId);
            this.activeDispatches.set(userId, evt.runId); // upgrade from pending to runId
            targetUserIds = new Set([userId]);
            break;
          }
        }
      }
    }

    if (!targetUserIds || targetUserIds.size === 0) {
      return;
    }

    // Clean up runId mapping on lifecycle end/error
    if (evt.stream === 'lifecycle' && evt.runId) {
      const phase = typeof evt.data?.phase === 'string' ? evt.data.phase : '';
      if (phase === 'end' || phase === 'error') {
        this.runToUser.delete(evt.runId);
        this.streamTextBuffers.delete(evt.runId);
      }
    }

    for (const userId of targetUserIds) {
      const client = this.clients.get(userId);
      if (!client || client.ws.readyState !== WebSocket.OPEN) continue;

      switch (evt.stream) {
        case 'assistant': {
          // Real-time text delta from the LLM
          const text = typeof evt.data?.text === 'string' ? evt.data.text : '';
          const delta = typeof evt.data?.delta === 'string' ? evt.data.delta : '';
          if (!text && !delta) break;

          // Accumulate text for this run (to send the full text so far)
          const prevText = this.streamTextBuffers.get(evt.runId) || '';
          let mergedText = text || prevText;
          if (delta && !text) {
            mergedText = prevText + delta;
          } else if (text && text.startsWith(prevText)) {
            mergedText = text;
          }
          // We keep the *raw* accumulated text in streamTextBuffers (so the
          // next delta merge stays correct) and only sanitize the snapshot
          // we actually push to the client.  This strips:
          //  1. Fully-formed `MEDIA:<path>` lines — OpenClaw normally peels
          //     these out at final-delivery time, but stream_delta is emitted
          //     straight from the LLM token stream and would otherwise leak
          //     them into the streaming bubble (e.g. the half-line
          //     "MEDIA:C" that we saw stuck in the chat after a file send).
          //  2. A *partial* trailing MEDIA prefix (e.g. "M", "MED", "MEDIA:")
          //     that hasn't accumulated enough characters yet to look like
          //     a full MEDIA line.  Hiding it keeps the stream clean; once
          //     more tokens arrive it will either become a full MEDIA line
          //     (and stay hidden) or turn out not to be MEDIA after all
          //     (and the next stream_delta will reveal the real text).
          this.streamTextBuffers.set(evt.runId, mergedText);
          const visibleText = this.sanitizeStreamText(mergedText);

          this.sendMessage(client.ws, {
            type: 'stream_delta',
            text: visibleText,
            runId: evt.runId,
            agentId: client.agentId,
          });
          break;
        }

        case 'tool': {
          // Tool call lifecycle events — include args detail for richer display
          const phase = typeof evt.data?.phase === 'string' ? evt.data.phase : '';
          const toolName = typeof evt.data?.name === 'string' ? evt.data.name : '';
          const args = evt.data?.args as Record<string, unknown> | undefined;
          const meta = typeof evt.data?.meta === 'string' ? evt.data.meta : '';
          const isError = !!evt.data?.isError;
          const detail = this.extractToolDetail(toolName, args, meta);
          let toolText = '';
          if (phase === 'start') {
            toolText = '🔧 Calling ' + (toolName || 'tool') + (detail ? ': ' + detail : '') + '...';
          } else if (phase === 'result') {
            const statusIcon = isError ? '❌' : '✅';
            const statusLabel = isError ? 'failed' : 'completed';
            toolText = statusIcon + ' ' + (toolName || 'Tool') + (detail ? ': ' + detail : '') + ' (' + statusLabel + ')';
          } else if (phase === 'error') {
            toolText = '❌ ' + (toolName || 'Tool') + (detail ? ': ' + detail : '') + ' failed';
          } else if (phase === 'update') {
            toolText = '⏳ ' + (toolName || 'Tool') + (detail ? ': ' + detail : '') + ' (running)';
          } else {
            toolText = '⚙️ ' + (toolName || 'Tool') + (detail ? ': ' + detail : '') + (phase ? ' (' + phase + ')' : '');
          }
          this.sendMessage(client.ws, {
            type: 'tool_status',
            text: toolText,
            phase,
            toolName,
            runId: evt.runId,
            agentId: client.agentId,
          });

          // --- Local alarm scheduling for cron tool ---
          // When the agent calls the cron tool to create a scheduled reminder,
          // send a `local_alarm` message to the Android client so it can set
          // a local AlarmManager alarm as a fallback (in case JPush doesn't
          // deliver the reminder on time due to network issues).
          if (phase === 'start' && toolName.toLowerCase() === 'cron' && args) {
            try {
              const job = args.job as Record<string, unknown> | undefined;
              const action = (args.action as string || '').toLowerCase();
              if (action === 'add' && job) {
                const schedule = job.schedule as Record<string, unknown> | undefined;
                const payload = job.payload as Record<string, unknown> | undefined;
                const reminderText = (payload?.message as string) || (job.name as string) || '';
                const jobAgentId = (job.agentId as string) || client.agentId || '';

                if (schedule && reminderText) {
                  const kind = (schedule.kind as string || '').toLowerCase();
                  let triggerAt: string | null = null;
                  let localSchedule: Record<string, unknown> | null = null;
                  const tz = (schedule.tz as string) || 'Asia/Shanghai';

                  if (kind === 'at' && typeof schedule.at === 'string') {
                    // One-time alarm: use the exact "at" time
                    triggerAt = schedule.at;
                    localSchedule = { kind: 'once' };
                  } else if (kind === 'cron' && typeof schedule.expr === 'string') {
                    // Recurring cron: compute the next trigger time from the cron expression
                    triggerAt = this.computeNextCronTrigger(schedule.expr, tz);
                    localSchedule = this.simplifyCronSchedule(schedule.expr, tz);
                  } else if (kind === 'every' && typeof schedule.everyMs === 'number') {
                    // Interval-based: first trigger is now + everyMs
                    const everyMs = schedule.everyMs as number;
                    const nextMs = Date.now() + everyMs;
                    triggerAt = new Date(nextMs).toISOString();
                    localSchedule = { kind: 'interval', everyMs };
                  }

                  if (triggerAt) {
                    const alarmId = 'cron-' + Date.now() + '-' + Math.random().toString(36).slice(2, 8);
                    const jobName = (job.name as string) || '';
                    this.sendMessage(client.ws, {
                      type: 'local_alarm',
                      alarmId,
                      triggerAt,
                      agentId: jobAgentId,
                      reminderText,
                      schedule: localSchedule,
                    });
                    // Store in pendingCronAlarms for later correlation with outbound messages
                    this.pendingCronAlarms.set(alarmId, {
                      agentId: jobAgentId,
                      triggerAt,
                      reminderText,
                      jobName,
                    });
                    console.log('pet: local_alarm sent and registered: id=' + alarmId + ', triggerAt=' + triggerAt + ', agentId=' + jobAgentId + ', jobName=' + jobName + ', text=' + reminderText.substring(0, 50));

                    // Auto-cleanup: remove from pendingCronAlarms after triggerAt + 5 minutes
                    const triggerMs = new Date(triggerAt).getTime();
                    const cleanupDelay = Math.max(triggerMs - Date.now() + 5 * 60 * 1000, 60_000);
                    setTimeout(() => {
                      if (this.pendingCronAlarms.has(alarmId)) {
                        this.pendingCronAlarms.delete(alarmId);
                        console.log('pet: pendingCronAlarm auto-cleaned: id=' + alarmId);
                      }
                    }, cleanupDelay);
                  }
                }
              }
            } catch (e) {
              console.warn('pet: failed to send local_alarm for cron tool:', e);
            }
          }

          break;
        }

        case 'lifecycle': {
          const phase = typeof evt.data?.phase === 'string' ? evt.data.phase : '';
          if (phase === 'start') {
            // Agent started thinking
            this.sendMessage(client.ws, {
              type: 'stream_block',
              text: '⏳ Thinking...',
              runId: evt.runId,
              agentId: client.agentId,
            });
          } else if (phase === 'end' || phase === 'error') {
            // Clean up stream text buffer for this run
            this.streamTextBuffers.delete(evt.runId);
          }
          break;
        }

        default:
          break;
      }
    }
  }

  /**
   * Strip OpenClaw's outbound `MEDIA:<path>` markers from a streaming text
   * snapshot before we forward it to clients.
   *
   * Why this is needed: OpenClaw teaches agents to put `MEDIA:<path>` on its
   * own line whenever they want to attach a file/image, and OpenClaw itself
   * peels those lines out at *final delivery* time so the user never sees
   * them — but `stream_delta` events come straight from the LLM token
   * stream, *before* that final-stage cleanup, so the marker leaks into the
   * streaming bubble. The visible symptom is a chat bubble stuck on
   * something like "MEDIA:C" (a truncated MEDIA prefix that happened to be
   * the last accumulated value when the file was finalized and the stream
   * ended).
   *
   * Two cases to handle:
   *   1. Whole MEDIA lines that have already been fully written
   *      (terminated by `\n`). We delete these outright, including the
   *      trailing newline, so the bubble doesn't show a phantom blank line.
   *   2. A *partial* MEDIA prefix at the very end of the buffer that hasn't
   *      finished arriving yet — e.g. the LLM has streamed "M", "ME", up to
   *      "MEDIA:" but the path bytes haven't landed. We hide that tail
   *      tentatively. If more tokens turn it into a full MEDIA line, we'll
   *      strip it on the next pass; if the tokens reveal it was *not* a
   *      MEDIA marker (very rare, since the prefix has to be exactly one of
   *      a small set of strings — ordinary prose words don't pass through
   *      "MED"/"MEDI"/"MEDIA"), the next stream_delta will reveal the real
   *      text. That's safe because stream_delta is cumulative.
   *
   * The whitelist of "looks-like-partial-MEDIA" tail strings is intentionally
   * conservative: only `M`, `ME`, `MED`, `MEDI`, `MEDIA`, `MEDIA:` exactly
   * match (so prose words like "Microsoft", "Mei", "Memorize" are *not*
   * touched). Once we see anything that *starts with* `MEDIA:` we assume
   * the full marker is forming and hide the rest of that line.
   */
  private sanitizeStreamText(input: string): string {
    if (!input) return input;
    // Don't bother with the full pipeline if there's no `M` at all — the
    // overwhelming common case for plain assistant text.
    if (input.indexOf('M') < 0) return input;

    // Step 1: drop full MEDIA lines (line-anchored, case-sensitive — matches
    //         OpenClaw's own parser which is case-sensitive on the marker).
    //         Strip the line *and* its trailing newline so we don't leave a
    //         blank line where the marker used to be.
    let cleaned = input.replace(/^MEDIA:[^\n]*\n?/gm, '');

    // Step 2: peel a half-formed MEDIA marker off the very end. We only act
    //         if the trailing line (everything after the last `\n`, or the
    //         whole string if there's no `\n`) is one of the safe prefixes.
    const lastNl = cleaned.lastIndexOf('\n');
    const tail = lastNl >= 0 ? cleaned.slice(lastNl + 1) : cleaned;
    const PARTIAL_PREFIXES = new Set(['M', 'ME', 'MED', 'MEDI', 'MEDIA', 'MEDIA:']);
    const looksLikePartialMedia =
      PARTIAL_PREFIXES.has(tail) || tail.startsWith('MEDIA:');
    if (looksLikePartialMedia) {
      cleaned = lastNl >= 0 ? cleaned.slice(0, lastNl) : '';
    }

    return cleaned;
  }

  /**
   * Extract a human-readable detail string from tool args.
   * Mirrors the approach used by OpenClaw's resolveToolDisplay, but simplified.
   */
  private extractToolDetail(toolName: string, args?: Record<string, unknown>, meta?: string): string {
    // If meta is already provided (e.g. from 'result' phase), use it
    if (meta) return meta;
    if (!args || typeof args !== 'object') return '';

    const normalized = toolName.trim().toLowerCase();
    const MAX_LEN = 80;

    const truncate = (s: string, max: number = MAX_LEN): string => {
      if (s.length <= max) return s;
      return s.slice(0, max) + '…';
    };

    // Extract the most relevant arg value based on tool name
    switch (normalized) {
      case 'read':
      case 'write':
      case 'edit':
      case 'create': {
        const filePath = (args.path || args.file_path || args.file || '') as string;
        if (filePath) return truncate(filePath);
        break;
      }
      case 'exec':
      case 'bash':
      case 'shell': {
        const cmd = (args.command || args.cmd || '') as string;
        if (cmd) return '`' + truncate(cmd, 60) + '`';
        break;
      }
      case 'search':
      case 'grep':
      case 'find': {
        const query = (args.query || args.pattern || args.keyword || '') as string;
        const dir = (args.directory || args.path || '') as string;
        const parts: string[] = [];
        if (query) parts.push('"' + truncate(query, 40) + '"');
        if (dir) parts.push('in ' + truncate(dir, 40));
        if (parts.length > 0) return parts.join(' ');
        break;
      }
      case 'list':
      case 'ls': {
        const dir = (args.path || args.directory || '') as string;
        if (dir) return truncate(dir);
        break;
      }
      case 'web_search':
      case 'google': {
        const query = (args.query || args.search || args.q || '') as string;
        if (query) return '"' + truncate(query, 60) + '"';
        break;
      }
      case 'cron': {
        const action = (args.action || '') as string;
        const name = (args.name || '') as string;
        const parts: string[] = [];
        if (action) parts.push(action);
        if (name) parts.push('"' + truncate(name, 40) + '"');
        if (parts.length > 0) return parts.join(' ');
        break;
      }
      case 'sessions_send':
      case 'discord_send':
      case 'send_message': {
        const target = (args.target || args.channel || args.channelId || '') as string;
        if (target) return '→ ' + truncate(target, 50);
        break;
      }
      default:
        break;
    }

    // Generic fallback: look for common arg keys and format them
    const priorityKeys = ['path', 'file', 'url', 'query', 'name', 'command', 'action', 'target'];
    for (const key of priorityKeys) {
      if (args[key] && typeof args[key] === 'string') {
        return truncate(args[key] as string);
      }
    }

    return '';
  }

  /**
   * Parse a single cron field (e.g. "0", "*", "1-5", "*&#47;2", "1,3,5") into a
   * sorted list of matching integer values within [min, max]. Returns null on
   * parse error.
   */
  private parseCronField(field: string, min: number, max: number): number[] | null {
    const result = new Set<number>();
    const segments = field.split(',');
    for (const seg of segments) {
      let range = seg;
      let step = 1;
      const slashIdx = seg.indexOf('/');
      if (slashIdx >= 0) {
        range = seg.substring(0, slashIdx);
        step = parseInt(seg.substring(slashIdx + 1), 10);
        if (isNaN(step) || step <= 0) return null;
      }
      let lo: number;
      let hi: number;
      if (range === '*' || range === '') {
        lo = min;
        hi = max;
      } else if (range.includes('-')) {
        const [a, b] = range.split('-');
        lo = parseInt(a, 10);
        hi = parseInt(b, 10);
        if (isNaN(lo) || isNaN(hi)) return null;
      } else {
        const v = parseInt(range, 10);
        if (isNaN(v)) return null;
        lo = v;
        hi = v;
      }
      if (lo < min || hi > max || lo > hi) return null;
      for (let v = lo; v <= hi; v += step) result.add(v);
    }
    return Array.from(result).sort((a, b) => a - b);
  }

  /**
   * Convert a UTC epoch ms to the calendar components (y/mo/d/h/mi/dow) in the
   * given IANA timezone. Works via Intl.DateTimeFormat (no external deps).
   */
  private getZonedParts(ms: number, tz: string): {
    year: number; month: number; day: number;
    hour: number; minute: number; second: number;
    dow: number; // 0=Sun..6=Sat
  } {
    const dtf = new Intl.DateTimeFormat('en-US', {
      timeZone: tz,
      hour12: false,
      year: 'numeric', month: '2-digit', day: '2-digit',
      hour: '2-digit', minute: '2-digit', second: '2-digit',
      weekday: 'short',
    });
    const parts: Record<string, string> = {};
    for (const p of dtf.formatToParts(new Date(ms))) {
      if (p.type !== 'literal') parts[p.type] = p.value;
    }
    const dowMap: Record<string, number> = { Sun: 0, Mon: 1, Tue: 2, Wed: 3, Thu: 4, Fri: 5, Sat: 6 };
    return {
      year: parseInt(parts.year, 10),
      month: parseInt(parts.month, 10),
      day: parseInt(parts.day, 10),
      hour: parseInt(parts.hour === '24' ? '0' : parts.hour, 10),
      minute: parseInt(parts.minute, 10),
      second: parseInt(parts.second, 10),
      dow: dowMap[parts.weekday] ?? 0,
    };
  }

  /**
   * Find the epoch ms for a given (y/mo/d/h/mi) interpreted in the target tz.
   * Uses iterative correction because JS has no direct "zoned time -> epoch" API.
   */
  private zonedTimeToEpochMs(year: number, month: number, day: number, hour: number, minute: number, tz: string): number {
    // First approximation: treat as UTC
    let guess = Date.UTC(year, month - 1, day, hour, minute, 0, 0);
    // Correct up to 2 times (handles DST boundaries)
    for (let i = 0; i < 3; i++) {
      const parts = this.getZonedParts(guess, tz);
      const diffMin = (parts.year - year) * 525600
        + (parts.month - month) * 43800
        + (parts.day - day) * 1440
        + (parts.hour - hour) * 60
        + (parts.minute - minute);
      if (diffMin === 0) break;
      guess -= diffMin * 60_000;
    }
    return guess;
  }

  /**
   * Compute the next N trigger times for a cron expression, starting strictly
   * after `afterMs`. Returns an array of ISO strings, possibly shorter than
   * requested if no matches are found within a reasonable window.
   */
  private expandCronTriggers(expr: string, tz: string, count: number, afterMs?: number): string[] {
    try {
      const parts = expr.trim().split(/\s+/);
      if (parts.length < 5) return [];
      const [minF, hourF, domF, monF, dowF] = parts;

      const minutes = this.parseCronField(minF, 0, 59);
      const hours = this.parseCronField(hourF, 0, 23);
      const doms = this.parseCronField(domF, 1, 31);
      const months = this.parseCronField(monF, 1, 12);
      const dows = this.parseCronField(dowF, 0, 6); // 0=Sun .. 6=Sat
      if (!minutes || !hours || !doms || !months || !dows) return [];

      const anyDom = domF === '*';
      const anyDow = dowF === '*';

      const start = afterMs ?? Date.now();
      const startParts = this.getZonedParts(start, tz);
      // Iterate day-by-day starting from today in tz
      const results: string[] = [];
      // hard cap: scan at most ~5 years to avoid infinite loops on impossible combos
      const maxDaysToScan = 365 * 5;

      // Build starting cursor at (year/month/day, 00:00) in tz
      let cursor = this.zonedTimeToEpochMs(startParts.year, startParts.month, startParts.day, 0, 0, tz);

      for (let dayIdx = 0; dayIdx < maxDaysToScan && results.length < count; dayIdx++) {
        const cp = this.getZonedParts(cursor, tz);
        const inMonth = months.includes(cp.month);
        const domOk = doms.includes(cp.day);
        const dowOk = dows.includes(cp.dow);
        // Standard cron: when both dom and dow are restricted, it's OR; otherwise AND.
        const dayMatch = inMonth && (
          (anyDom && anyDow) ? true
          : (anyDom ? dowOk
          : (anyDow ? domOk
          : (domOk || dowOk)))
        );
        if (dayMatch) {
          for (const h of hours) {
            for (const mi of minutes) {
              const tms = this.zonedTimeToEpochMs(cp.year, cp.month, cp.day, h, mi, tz);
              if (tms > start) {
                results.push(new Date(tms).toISOString());
                if (results.length >= count) break;
              }
            }
            if (results.length >= count) break;
          }
        }
        // advance one day
        cursor += 24 * 60 * 60 * 1000;
      }
      return results;
    } catch (e) {
      console.warn('pet: expandCronTriggers failed for expr=' + expr, e);
      return [];
    }
  }

  /**
   * Compute the next trigger time for a cron expression.
   * Returns an ISO 8601 string or null if unable to compute.
   */
  private computeNextCronTrigger(expr: string, tz: string): string | null {
    const list = this.expandCronTriggers(expr, tz, 1);
    return list.length > 0 ? list[0] : null;
  }

  /**
   * Simplify a cron expression into a structured schedule the Android client
   * can evaluate locally without a cron parser. Falls back to a precomputed
   * trigger list for complex expressions.
   *
   * Recognized patterns:
   *   - "m h * * *"          -> daily
   *   - "m h * * d1,d2,..."  -> weekly  (dow restricted, dom=*)
   *   - "m h D * *"          -> monthly (single dom, dow=*)
   *   - "m * * * *"          -> hourly  (single minute, hour=*)
   * Anything else falls back to { kind: 'list', nextTriggers: [...] } with
   * up to 100 precomputed triggers.
   */
  private simplifyCronSchedule(expr: string, tz: string): Record<string, unknown> | null {
    try {
      const parts = expr.trim().split(/\s+/);
      if (parts.length < 5) return null;
      const [minF, hourF, domF, monF, dowF] = parts;

      const isStar = (s: string) => s === '*';
      const singleInt = (s: string, min: number, max: number): number | null => {
        if (s.includes(',') || s.includes('-') || s.includes('/') || s.includes('*')) return null;
        const v = parseInt(s, 10);
        if (isNaN(v) || v < min || v > max) return null;
        return v;
      };
      const intList = (s: string, min: number, max: number): number[] | null => {
        if (s.includes('/') || s.includes('*')) return null;
        const out: number[] = [];
        for (const seg of s.split(',')) {
          if (seg.includes('-')) {
            const [a, b] = seg.split('-');
            const lo = parseInt(a, 10);
            const hi = parseInt(b, 10);
            if (isNaN(lo) || isNaN(hi) || lo < min || hi > max || lo > hi) return null;
            for (let v = lo; v <= hi; v++) out.push(v);
          } else {
            const v = parseInt(seg, 10);
            if (isNaN(v) || v < min || v > max) return null;
            out.push(v);
          }
        }
        return Array.from(new Set(out)).sort((a, b) => a - b);
      };

      const mOne = singleInt(minF, 0, 59);
      const hOne = singleInt(hourF, 0, 23);

      // Pattern: hourly "m * * * *"
      if (mOne !== null && isStar(hourF) && isStar(domF) && isStar(monF) && isStar(dowF)) {
        return { kind: 'hourly', minute: mOne, tz };
      }

      // Require month=*
      if (!isStar(monF)) {
        // complex: fallback to list
        return { kind: 'list', nextTriggers: this.expandCronTriggers(expr, tz, 100) };
      }

      // Require single minute & single hour for daily/weekly/monthly patterns
      if (mOne === null || hOne === null) {
        return { kind: 'list', nextTriggers: this.expandCronTriggers(expr, tz, 100) };
      }

      // Pattern: daily "m h * * *"
      if (isStar(domF) && isStar(dowF)) {
        return { kind: 'daily', hour: hOne, minute: mOne, tz };
      }

      // Pattern: weekly "m h * * d1,d2,..."
      if (isStar(domF) && !isStar(dowF)) {
        const dows = intList(dowF, 0, 6);
        if (dows && dows.length > 0) {
          return { kind: 'weekly', daysOfWeek: dows, hour: hOne, minute: mOne, tz };
        }
      }

      // Pattern: monthly "m h D * *" (single day-of-month)
      if (!isStar(domF) && isStar(dowF)) {
        const dom = singleInt(domF, 1, 31);
        if (dom !== null) {
          return { kind: 'monthly', dayOfMonth: dom, hour: hOne, minute: mOne, tz };
        }
      }

      // Anything else -> list fallback
      return { kind: 'list', nextTriggers: this.expandCronTriggers(expr, tz, 100) };
    } catch (e) {
      console.warn('pet: simplifyCronSchedule failed for expr=' + expr, e);
      return { kind: 'list', nextTriggers: this.expandCronTriggers(expr, tz, 100) };
    }
  }

  /**
   * Register a userId -> sessionKey mapping so agent events can be routed.
   */
  private bindUserToSession(userId: string, sessionKey: string): void {
    let users = this.sessionToUsers.get(sessionKey);
    if (!users) {
      users = new Set();
      this.sessionToUsers.set(sessionKey, users);
    }
    users.add(userId);
    console.log('pet: [diag] bindUserToSession userId=' + userId + ' -> sessionKey=' + sessionKey + ', totalBindings=' + this.sessionToUsers.size);
  }

  /**
   * Remove a userId from all session mappings.
   */
  private unbindUser(userId: string): void {
    for (const [sessionKey, users] of this.sessionToUsers) {
      users.delete(userId);
      if (users.size === 0) {
        this.sessionToUsers.delete(sessionKey);
      }
    }
  }

  /** Start WebSocket server */
  private startWebSocketServer(): void {
    // Guard against duplicate starts from auto-restart race condition
    if (this.wss || this.httpServer) {
      console.log('WebSocket server already running, skipping duplicate start');
      return;
    }

    this.httpServer = http.createServer(async (req, res) => {
      const url = req.url || '/';

      // Media download endpoint: GET /media/<token>
      const mediaMatch = url.match(/^\/media\/([a-zA-Z0-9_-]+)/);
      if (mediaMatch && req.method === 'GET') {
        const token = mediaMatch[1];
        const entry = this.mediaTokens.get(token);

        if (!entry) {
          res.writeHead(404, { 'Content-Type': 'text/plain' });
          res.end('Not found or expired');
          return;
        }

        // Check expiry
        if (Date.now() > entry.expiresAt) {
          this.mediaTokens.delete(token);
          res.writeHead(410, { 'Content-Type': 'text/plain' });
          res.end('Token expired');
          return;
        }

        // Serve the file
        if (!fs.existsSync(entry.filePath)) {
          res.writeHead(404, { 'Content-Type': 'text/plain' });
          res.end('File not found');
          return;
        }

        // Check for thumbnail request: ?thumb=1
        const mediaUrl = new URL(url, 'http://localhost');
        const wantThumb = mediaUrl.searchParams.get('thumb') === '1';

        if (wantThumb) {
          // Generate a thumbnail on-the-fly using sharp (300px wide, JPEG quality 70)
          try {
            const thumbBuffer = await sharp(entry.filePath)
              .resize(300, 300, { fit: 'cover' })
              .jpeg({ quality: 70 })
              .toBuffer();
            res.writeHead(200, {
              'Content-Type': 'image/jpeg',
              'Content-Length': thumbBuffer.length,
              'Cache-Control': 'private, max-age=600',
            });
            res.end(thumbBuffer);
          } catch (thumbErr) {
            console.error('pet: thumbnail generation failed, falling back to original:', thumbErr);
            // Fallback to original image if sharp fails
            const stat = fs.statSync(entry.filePath);
            res.writeHead(200, {
              'Content-Type': entry.mimeType,
              'Content-Length': stat.size,
              'Cache-Control': 'private, max-age=300',
              'Content-Disposition': 'inline; filename="' + path.basename(entry.filePath) + '"',
            });
            fs.createReadStream(entry.filePath).pipe(res);
          }
          return;
        }

        const stat = fs.statSync(entry.filePath);
        res.writeHead(200, {
          'Content-Type': entry.mimeType,
          'Content-Length': stat.size,
          'Cache-Control': 'private, max-age=300',
          'Content-Disposition': 'inline; filename="' + path.basename(entry.filePath) + '"',
        });
        fs.createReadStream(entry.filePath).pipe(res);
        return;
      }

      // Cloud gallery API: GET /api/cloud/images?page=1&pageSize=20
      if (url.startsWith('/api/cloud/images') && req.method === 'GET') {
        this.handleCloudImagesApi(req, res);
        return;
      }

      // Cloud gallery delete API: DELETE /api/cloud/images
      // Accepts JSON body: { images: [{ filename, owner, savedAt }] }
      if (url.startsWith('/api/cloud/images') && req.method === 'DELETE') {
        await this.handleCloudImagesDeleteApi(req, res);
        return;
      }

      // Handle CORS preflight for cloud images delete
      if (url.startsWith('/api/cloud/images') && req.method === 'OPTIONS') {
        res.writeHead(204, {
          'Access-Control-Allow-Origin': '*',
          'Access-Control-Allow-Methods': 'GET, DELETE, OPTIONS',
          'Access-Control-Allow-Headers': 'Content-Type, Authorization',
          'Access-Control-Max-Age': '86400',
        });
        res.end();
        return;
      }

      // Image upload API: POST /api/upload-image
      // Accepts multipart/form-data with fields: token, userId, image (binary file)
      // Returns JSON: { success, filePath, filename, fileSize }
      if (url.startsWith('/api/upload-image') && req.method === 'POST') {
        await this.handleImageUploadApi(req, res);
        return;
      }

      // Push test API: POST /api/push/weather-test
      // Triggers a weather query via agent and pushes the result to the user's phone
      if (url.startsWith('/api/push/weather-test') && req.method === 'POST') {
        await this.handleWeatherPushTest(req, res);
        return;
      }

      // User locations API: GET /api/user-locations?token=xxx
      // Returns all persisted user locations for weather push
      if (url.startsWith('/api/user-locations') && req.method === 'GET') {
        const urlObj = new URL(url, 'http://localhost');
        const token = urlObj.searchParams.get('token');
        if (token !== this.config.apiToken) {
          res.writeHead(401, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ success: false, error: 'Unauthorized' }));
          return;
        }
        const locations: Record<string, UserLocationData> = {};
        for (const [userId, loc] of this.userLocations) {
          locations[userId] = loc;
        }
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ success: true, locations }));
        return;
      }

      // Default health check endpoint
      res.setHeader('Content-Type', 'application/json');
      res.writeHead(200);
      res.end(JSON.stringify({
        status: 'ok',
        timestamp: new Date().toISOString(),
        connections: this.clients.size,
      }));
    });

    this.wss = new WebSocket.Server({
      server: this.httpServer,
      path: '/ws',
    });

    this.wss.on('connection', (ws: WebSocket, req: http.IncomingMessage) => {
      console.log('New WebSocket connection from ' + (req.socket.remoteAddress || 'unknown'));

      const client: WSClientConnection = {
        ws,
        userId: null,
        sessionKey: null,
        agentId: null,
        isAuthenticated: false,
        batchState: null,
        familyRole: null,
        displayName: null,
      conversationId: null,
      jpushRegistrationId: null,
      latitude: null,
      longitude: null,
      city: null,
      sessionSuffix: null,
    };

      ws.on('message', async (data: WebSocket.RawData) => {
        try {
          const message = JSON.parse(data.toString());
          await this.handleWebSocketMessage(client, message);
        } catch (error) {
          console.error('WebSocket message error:', error);
          this.sendError(ws, 'Invalid message format');
        }
      });

      ws.on('close', () => {
        if (client.userId) {
          // Clean up batch state if in progress
          if (client.batchState?.timeoutTimer) {
            clearTimeout(client.batchState.timeoutTimer);
            client.batchState = null;
          }
          this.clients.delete(client.userId);
          this.unbindUser(client.userId);
        }
      });

      ws.on('error', (error) => {
        console.error('WebSocket error:', error);
      });
    });

    this.httpServer.listen(this.config.port, this.config.host, () => {
      console.log('Pet Channel WebSocket: ws://' + this.config.host + ':' + this.config.port + '/ws');
      // Start the weather push scheduler (checks every 60 seconds)
      this.startWeatherPushScheduler();
    });
  }

  /** Handle WebSocket message */
  private async handleWebSocketMessage(
    client: WSClientConnection,
    message: any,
  ): Promise<void> {
    switch (message.type) {
      case 'auth':
        await this.handleAuth(client, message);
        break;
      case 'message':
        await this.handleClientMessage(client, message);
        break;
      case 'image_batch_start':
        await this.handleImageBatchStart(client, message);
        break;
      case 'image_batch_end':
        await this.handleImageBatchEnd(client);
        break;
      case 'image_batch_uploaded':
        await this.handleImageBatchUploaded(client, message);
        break;
      case 'new_conversation':
        await this.handleNewConversation(client);
        break;
      case 'update_location':
        this.handleUpdateLocation(client, message);
        break;
      case 'update_settings':
        this.handleUpdateSettings(client, message);
        break;
      case 'list_cron_jobs':
        await this.handleListCronJobs(client);
        break;
      case 'ping':
        // Heartbeat ping from client — just ignore (keeps the connection alive)
        break;
      default:
        this.sendError(client.ws, 'Unknown message type: ' + message.type);
    }
  }

  /**
   * Handle list_cron_jobs: read the cron store file directly from disk and
   * return a sanitized snapshot of scheduled jobs to the authenticated client.
   * This avoids routing through the WS gateway and keeps the surface minimal.
   */
  private async handleListCronJobs(client: WSClientConnection): Promise<void> {
    if (!client.isAuthenticated || !client.userId) {
      this.sendError(client.ws, 'Not authenticated');
      return;
    }

    try {
      const jobs = await this.readCronJobsSnapshot();
      this.sendMessage(client.ws, {
        type: 'cron_jobs_reply',
        jobs,
      });
    } catch (error) {
      console.error('pet: list_cron_jobs failed:', error);
      this.sendMessage(client.ws, {
        type: 'cron_jobs_reply',
        jobs: [],
        error: 'Failed to read cron store: ' + (error instanceof Error ? error.message : String(error)),
      });
    }
  }

  /**
   * Read the cron store file from disk and return a sanitized, UI-friendly
   * representation of every scheduled job.
   */
  private async readCronJobsSnapshot(): Promise<any[]> {
    const storePath = this.resolveCronStorePath();
    let raw: string;
    try {
      raw = await fs.promises.readFile(storePath, 'utf-8');
    } catch (err) {
      if ((err as { code?: string }).code === 'ENOENT') {
        return [];
      }
      throw err;
    }

    let parsed: any;
    try {
      // cron store is JSON5-formatted by OpenClaw, but standard JSON parses
      // the happy-path file fine.  If parsing fails, return empty list
      // rather than crashing the channel.
      parsed = JSON.parse(raw);
    } catch {
      try {
        const JSON5 = require('json5');
        parsed = JSON5.parse(raw);
      } catch (parseErr) {
        console.error('pet: failed to parse cron store:', parseErr);
        return [];
      }
    }

    const jobs = Array.isArray(parsed?.jobs) ? parsed.jobs : [];
    return jobs
      .filter((job: any) => job && typeof job === 'object')
      .map((job: any) => this.sanitizeCronJob(job));
  }

  /**
   * Resolve the cron store path using the plugin's best-known config;
   * falls back to the default ~/.openclaw/cron/jobs.json location.
   */
  private resolveCronStorePath(): string {
    const cfg = this.bestKnownConfig || this.api?.runtime?.config;
    const configured = cfg?.cron?.store;
    if (typeof configured === 'string' && configured.trim()) {
      const raw = configured.trim();
      if (raw.startsWith('~')) {
        const home = process.env.USERPROFILE || process.env.HOME || '';
        return path.resolve(path.join(home, raw.slice(1)));
      }
      return path.resolve(raw);
    }
    const home = process.env.USERPROFILE || process.env.HOME || '';
    return path.join(home, '.openclaw', 'cron', 'jobs.json');
  }

  /**
   * Strip sensitive / bulky fields from a cron job record before sending
   * it to the client.  Only keeps what the mobile UI needs to render.
   */
  private sanitizeCronJob(job: any): any {
    const payload = job.payload || {};
    const payloadKind = payload.kind || 'unknown';
    let payloadText = '';
    if (payloadKind === 'systemEvent') {
      payloadText = typeof payload.text === 'string' ? payload.text : '';
    } else if (payloadKind === 'agentTurn') {
      payloadText = typeof payload.message === 'string' ? payload.message : '';
    }
    // Clip overly long payload previews
    if (payloadText.length > 500) {
      payloadText = payloadText.slice(0, 500) + '…';
    }

    const schedule = job.schedule || {};
    const scheduleSummary: Record<string, any> = { kind: schedule.kind || 'unknown' };
    if (schedule.kind === 'at') {
      scheduleSummary.at = typeof schedule.at === 'string' ? schedule.at : null;
    } else if (schedule.kind === 'every') {
      scheduleSummary.everyMs = typeof schedule.everyMs === 'number' ? schedule.everyMs : null;
    } else if (schedule.kind === 'cron') {
      scheduleSummary.expr = typeof schedule.expr === 'string' ? schedule.expr : null;
      if (schedule.tz) scheduleSummary.tz = schedule.tz;
    }

    const delivery = job.delivery || {};
    const deliverySummary = {
      mode: typeof delivery.mode === 'string' ? delivery.mode : 'none',
      channel: typeof delivery.channel === 'string' ? delivery.channel : null,
    };

    const state = job.state || {};
    return {
      id: typeof job.id === 'string' ? job.id : '',
      name: typeof job.name === 'string' ? job.name : '',
      agentId: typeof job.agentId === 'string' ? job.agentId : null,
      enabled: job.enabled !== false,
      schedule: scheduleSummary,
      payload: { kind: payloadKind, text: payloadText },
      delivery: deliverySummary,
      nextRunAtMs: typeof state.nextRunAtMs === 'number' ? state.nextRunAtMs : null,
      lastRunAtMs: typeof state.lastRunAtMs === 'number' ? state.lastRunAtMs : null,
      lastRunStatus: typeof state.lastRunStatus === 'string' ? state.lastRunStatus : null,
      createdAtMs: typeof job.createdAtMs === 'number' ? job.createdAtMs : null,
    };
  }

  /**
   * Build the isolated sessionKey for a given agent and user.
   * When a suffix is provided, appends ':<suffix>' so OpenClaw treats it as a brand-new session.
   */
  private buildSessionKey(agentId: string, userId: string, suffix?: string | null): string {
    let key = 'agent:' + agentId + ':' + CHANNEL_ID + ':default:direct:' + userId;
    if (suffix) {
      key += ':' + suffix;
    }
    return key;
  }

  /**
   * Handle new_conversation: archive the current session transcript and generate
   * a new sessionKey so OpenClaw starts a completely fresh session with no memory.
   *
   * The session transcript is a .jsonl file under the agent's sessions directory.
   * We rename it with a `.reset.<timestamp>` suffix — the same archival convention
   * OpenClaw uses internally — so OpenClaw creates a brand-new transcript next time.
   *
   * Critically, we also generate a random session suffix which changes the sessionKey.
   * This ensures OpenClaw cannot reuse any cached in-memory session state.
   */
  private async handleNewConversation(client: WSClientConnection): Promise<void> {
    if (!client.isAuthenticated || !client.userId) {
      this.sendError(client.ws, 'Not authenticated');
      return;
    }

    const userId = client.userId;
    const agentId = client.agentId;
    const oldSessionKey = client.sessionKey;

    if (!agentId || !oldSessionKey) {
      this.sendError(client.ws, 'Cannot reset: agent/session not resolved');
      return;
    }

    console.log('pet: new_conversation requested by userId=' + userId + ', agentId=' + agentId + ', oldSessionKey=' + oldSessionKey);

    try {
      // Resolve the sessions store directory for this agent
      const core = this.api?.runtime?.channel;
      const cfgSnapshot = this.bestKnownConfig || this.api?.runtime?.config;
      const storePath = core?.session?.resolveStorePath?.(
        cfgSnapshot?.session?.store,
        { agentId },
      );

      if (storePath) {
        // The storePath is the sessions.json file; transcript files live in the same directory.
        // The transcript filename is derived from the sessionKey by replacing ':' with '_' and
        // appending '.jsonl'.  This matches OpenClaw's internal convention.
        const sessionsDir = path.dirname(storePath);
        const transcriptName = oldSessionKey.replace(/:/g, '_') + '.jsonl';
        const transcriptPath = path.join(sessionsDir, transcriptName);

        if (fs.existsSync(transcriptPath)) {
          // Archive with .reset.<timestamp> suffix (same format OpenClaw uses)
          const now = new Date();
          const archiveTimestamp = now.toISOString().replace(/:/g, '-');
          const archivePath = transcriptPath + '.reset.' + archiveTimestamp;
          fs.renameSync(transcriptPath, archivePath);
          console.log('pet: archived transcript ' + transcriptPath + ' -> ' + archivePath);
        } else {
          console.log('pet: no transcript file found at ' + transcriptPath + ', nothing to archive');
        }
      } else {
        console.warn('pet: could not resolve store path for agentId=' + agentId);
      }

      // Also clean up session media directory for a fresh start
      this.cleanupSessionDirectory(userId);

      // Clear stream text buffers and run mappings for this user
      for (const [runId, uid] of this.runToUser) {
        if (uid === userId) {
          this.runToUser.delete(runId);
          this.streamTextBuffers.delete(runId);
        }
      }
      this.activeDispatches.delete(userId);

      // --- Key change: generate a random suffix to produce a unique sessionKey ---
      client.sessionSuffix = crypto.randomUUID().substring(0, 8);
      const newSessionKey = this.buildSessionKey(agentId, userId, client.sessionSuffix);

      // Unbind old session mapping and bind the new one
      this.unbindUser(userId);
      client.sessionKey = newSessionKey;
      this.bindUserToSession(userId, newSessionKey);

      // Generate a new conversationId for the fresh conversation
      client.conversationId = crypto.randomUUID();

      console.log('pet: new_conversation: sessionKey changed from ' + oldSessionKey + ' -> ' + newSessionKey + ' (suffix=' + client.sessionSuffix + ')');

      // Send confirmation to client
      this.sendMessage(client.ws, {
        type: 'new_conversation_ack',
        agentId,
        sessionKey: newSessionKey,
        conversationId: client.conversationId,
      });

      console.log('pet: new_conversation completed for userId=' + userId);
    } catch (error) {
      console.error('pet: new_conversation failed:', error);
      this.sendError(client.ws, 'Failed to reset conversation: ' + String(error));
    }
  }

  /** Handle authentication */
  private async handleAuth(
    client: WSClientConnection,
    message: any,
  ): Promise<void> {
    const { token, userId, familyRole, displayName, jpushRegistrationId, latitude, longitude, city, weatherPushTime } = message;

    if (token !== this.config.apiToken) {
      this.sendError(client.ws, 'Authentication failed');
      client.ws.close();
      return;
    }

    if (!userId || typeof userId !== 'string') {
      this.sendError(client.ws, 'userId is required');
      return;
    }

    client.userId = userId;
    client.isAuthenticated = true;
    client.familyRole = typeof familyRole === 'string' ? familyRole.trim() : null;
    client.displayName = typeof displayName === 'string' ? displayName.trim() : null;
    client.jpushRegistrationId = typeof jpushRegistrationId === 'string' ? jpushRegistrationId.trim() : null;
    client.latitude = typeof latitude === 'number' ? latitude : null;
    client.longitude = typeof longitude === 'number' ? longitude : null;
    client.city = typeof city === 'string' ? city.trim() : null;
    // Parse weatherPushTime: only accept HH:00 or HH:30 format
    const parsedPushTime = typeof weatherPushTime === 'string' ? weatherPushTime.trim() : null;
    if (client.jpushRegistrationId) {
      console.log('Client registered JPush ID: ' + client.jpushRegistrationId);
    }
    // Persist location and push info if location is provided
    // Use familyRole as storage key when available, otherwise fall back to userId
    const locationKey = client.familyRole || userId;
    if (client.latitude !== null && client.longitude !== null) {
      this.updateUserLocation(locationKey, client.latitude, client.longitude, client.city, client.jpushRegistrationId, client.familyRole, parsedPushTime);
    } else if (client.jpushRegistrationId) {
      // Even without location, persist jpushRegistrationId so we can push later
      const existing = this.userLocations.get(locationKey);
      if (existing) {
        existing.jpushRegistrationId = client.jpushRegistrationId;
        existing.familyRole = client.familyRole;
        if (parsedPushTime !== null) {
          existing.weatherPushTime = parsedPushTime;
        }
        existing.updatedAt = new Date().toISOString();
        this.saveUserLocations();
      }
    }
    this.clients.set(userId, client);
    this.lastActivity.set(userId, Date.now());

    // Resolve the standard OpenClaw session key and agentId for this user
    const resolved = this.resolveRouteForUser(userId);
    client.sessionKey = resolved?.sessionKey ?? null;
    client.agentId = resolved?.agentId ?? null;

    // Persist userId -> agentId mapping for session directory resolution after disconnect
    if (client.agentId) {
      this.userAgentMap.set(userId, client.agentId);
    }

    // Bind this user to their session so agent events are forwarded
    if (client.sessionKey) {
      this.bindUserToSession(userId, client.sessionKey);
    }

    // Generate initial conversationId for this connection
    client.conversationId = crypto.randomUUID();

    this.sendMessage(client.ws, {
      type: 'auth_success',
      userId,
      sessionKey: client.sessionKey,
      agentId: client.agentId,
      conversationId: client.conversationId,
    });

    console.log('Client authenticated: ' + userId + ' (agent: ' + (client.agentId || 'unknown') + ', displayName: ' + (client.displayName || 'none') + ', familyRole: ' + (client.familyRole || 'none') + ', jpushId: ' + (client.jpushRegistrationId || 'none') + ', location: ' + (client.latitude !== null ? client.latitude + ',' + client.longitude + ' ' + (client.city || '') : 'none') + ')');
  }

  /**
   * Extract the binding-compatible peer ID from a full userId.
   * E.g. "aya-solo-abc12345" -> "aya-solo", "kasumi-group-def67890" -> "kasumi-group".
   * If the userId doesn't contain a device suffix, return as-is.
   */
  private extractPeerIdForRouting(userId: string): string {
    // Device suffix is always 8 hex chars appended after a '-'
    // e.g. "aya-solo-a1b2c3d4" -> strip "-a1b2c3d4" to get "aya-solo"
    const match = userId.match(/^(.+)-[a-f0-9]{8}$/);
    return match ? match[1] : userId;
  }

  /**
   * Resolve the OpenClaw route (sessionKey + agentId) using the standard routing API.
   * Uses the binding-compatible peer ID for route matching, but the full userId
   * for session key generation to ensure per-device session isolation.
   */
  private resolveRouteForUser(userId: string): { sessionKey: string; agentId: string } | null {
    const core = this.api?.runtime?.channel;
    if (!core?.routing?.resolveAgentRoute) {
      return null;
    }
    const cfgSnapshot = this.bestKnownConfig || this.api!.runtime!.config;

    // Use the base peer ID (without device suffix) for binding match
    const peerIdForRouting = this.extractPeerIdForRouting(userId);

    const route = core.routing.resolveAgentRoute({
      cfg: cfgSnapshot,
      channel: CHANNEL_ID,
      accountId: 'default',
      peer: { kind: 'direct', id: peerIdForRouting },
    });
    if (!route) {
      console.warn('pet: no route found for peerIdForRouting=' + peerIdForRouting + ' (userId=' + userId + ')');
      return null;
    }

    // Override the sessionKey to include the full userId for per-device isolation.
    // The default sessionKey from resolveAgentRoute uses peerIdForRouting which would
    // be shared across devices. We rebuild it with the full userId.
    // Use agent-scoped format so OpenClaw resolves the correct agent workspace/SOUL.
    const isolatedSessionKey = this.buildSessionKey(route.agentId, userId);
    console.log('pet: route resolved for userId=' + userId + ': agentId=' + route.agentId + ', peerForRouting=' + peerIdForRouting + ', isolatedSessionKey=' + isolatedSessionKey);
    return { sessionKey: isolatedSessionKey, agentId: route.agentId };
  }

  /** Handle client message */
  private async handleClientMessage(
    client: WSClientConnection,
    message: any,
  ): Promise<void> {
    if (!client.isAuthenticated || !client.userId) {
      this.sendError(client.ws, 'Not authenticated');
      return;
    }

    const { text, image } = message;
    if (!text && !image) {
      this.sendError(client.ws, 'text or image is required');
      return;
    }

    let imagePath: string | undefined;
    if (image) {
      try {
        const batchId = client.batchState?.batchId ?? 'single-' + Date.now();
        imagePath = await this.saveImageToSession(image, client.userId, batchId);
      } catch (error) {
        this.sendError(
          client.ws,
          'Image processing failed: ' + (error as Error).message,
        );
        return;
      }
    }

    this.lastActivity.set(client.userId, Date.now());

    // If in batch mode, just store the image path and send ack — don't dispatch
    if (client.batchState && image) {
      client.batchState.receivedPaths.push(imagePath!);
      this.sendMessage(client.ws, {
        type: 'image_ack',
        index: client.batchState.receivedPaths.length,
        total: client.batchState.expectedCount,
      });
      // Reset batch timeout timer
      if (client.batchState.timeoutTimer) {
        clearTimeout(client.batchState.timeoutTimer);
      }
      client.batchState.timeoutTimer = setTimeout(() => {
        console.warn('pet: batch timeout for userId=' + client.userId + ', auto-ending batch');
        this.handleImageBatchEnd(client);
      }, BATCH_TIMEOUT_MS);
      console.log('pet: batch image received ' + client.batchState.receivedPaths.length + '/' + client.batchState.expectedCount + ' for userId=' + client.userId);
      return;
    }

    // For single image messages, only send the current image as MediaPath/MediaPaths.
    // For text-only messages, do NOT attach session images — this would cause every
    // plain-text message to consume hundreds/thousands of extra tokens (OpenClaw's
    // native vision injects all MediaPaths as base64 into the LLM context).
    // The Agent can still access session images on demand via the image tool.
    let mediaPaths: string[] | undefined;
    if (imagePath) {
      // Single image: only this image
      mediaPaths = [imagePath];
    }

    // Auto face detection: run face_detect.py on images before dispatching
    if (mediaPaths && mediaPaths.length > 0) {
      try {
        const faceResult = await this.runFaceDetection(client, mediaPaths);
        if (faceResult) {
          mediaPaths = faceResult.updatedPaths;
          imagePath = mediaPaths[0];
        }
      } catch (err) {
        console.error('pet: face detection failed (non-fatal):', err);
      }
    }

    try {
      await this.dispatchToOpenClaw(client, client.userId, text || '[Image]', imagePath, mediaPaths);
    } catch (error) {
      console.error('Failed to dispatch to OpenClaw:', error);
      this.sendError(client.ws, 'Failed to process message');
    }
  }

  /** Handle image_batch_start: enter batch-receive mode */
  private async handleImageBatchStart(
    client: WSClientConnection,
    message: any,
  ): Promise<void> {
    if (!client.isAuthenticated || !client.userId) {
      this.sendError(client.ws, 'Not authenticated');
      return;
    }

    const count = typeof message.count === 'number' ? message.count : 0;
    if (count <= 0) {
      this.sendError(client.ws, 'Invalid batch count');
      return;
    }

    // If already in batch mode, auto-end the previous batch
    if (client.batchState) {
      console.warn('pet: new batch_start while already in batch mode, auto-ending previous batch');
      await this.handleImageBatchEnd(client);
    }

    const batchId = 'batch-' + Date.now() + '-' + Math.random().toString(36).substring(2, 6);
    client.batchState = {
      batchId,
      expectedCount: count,
      receivedPaths: [],
      timeoutTimer: setTimeout(() => {
        console.warn('pet: batch timeout for userId=' + client.userId + ', auto-ending batch');
        this.handleImageBatchEnd(client);
      }, BATCH_TIMEOUT_MS),
    };

    this.lastActivity.set(client.userId, Date.now());
    console.log('pet: batch started for userId=' + client.userId + ', batchId=' + batchId + ', expected=' + count);
  }

  /** Handle image_batch_end: exit batch mode, dispatch summary to Agent */
  private async handleImageBatchEnd(
    client: WSClientConnection,
  ): Promise<void> {
    if (!client.isAuthenticated || !client.userId) {
      this.sendError(client.ws, 'Not authenticated');
      return;
    }

    const batch = client.batchState;
    if (!batch) {
      console.warn('pet: batch_end received but not in batch mode, userId=' + client.userId);
      return;
    }

    // Clear timeout timer
    if (batch.timeoutTimer) {
      clearTimeout(batch.timeoutTimer);
      batch.timeoutTimer = null;
    }

    // Exit batch mode
    client.batchState = null;
    this.lastActivity.set(client.userId, Date.now());

    const receivedCount = batch.receivedPaths.length;
    console.log('pet: batch ended for userId=' + client.userId + ', batchId=' + batch.batchId + ', received=' + receivedCount);

    if (receivedCount === 0) {
      return; // Nothing to dispatch
    }

    // Dispatch a single summary message to Agent with all image paths
    let batchMediaPaths = batch.receivedPaths;
    let batchFirstPath = batchMediaPaths[0];

    // Auto face detection for batch images
    try {
      const faceResult = await this.runFaceDetection(client, batchMediaPaths);
      if (faceResult) {
        batchMediaPaths = faceResult.updatedPaths;
        batchFirstPath = batchMediaPaths[0];
      }
    } catch (err) {
      console.error('pet: face detection failed for batch (non-fatal):', err);
    }

    const summaryText = '[用户上传了' + receivedCount + '张图片到session暂存目录]';
    try {
      await this.dispatchToOpenClaw(client, client.userId, summaryText, batchFirstPath, batchMediaPaths);
    } catch (error) {
      console.error('Failed to dispatch batch summary to OpenClaw:', error);
      this.sendError(client.ws, 'Failed to process image batch');
    }
  }

  /**
   * Handle image_batch_uploaded: client uploaded images via HTTP and is notifying
   * the server to dispatch them to the Agent.
   * Message format: { type: 'image_batch_uploaded', count: number, batchId?: string }
   */
  private async handleImageBatchUploaded(
    client: WSClientConnection,
    message: any,
  ): Promise<void> {
    if (!client.isAuthenticated || !client.userId) {
      this.sendError(client.ws, 'Not authenticated');
      return;
    }

    const count = typeof message.count === 'number' ? message.count : 0;
    const batchId = typeof message.batchId === 'string' ? message.batchId : 'http-batch';
    const userText = typeof message.text === 'string' ? message.text.trim() : '';

    this.lastActivity.set(client.userId, Date.now());

    // Read all image paths from the session manifest
    const allPaths = this.getSessionMediaPaths(client.userId);

    if (allPaths.length === 0) {
      console.warn('pet: image_batch_uploaded but no images found in session for userId=' + client.userId);
      this.sendError(client.ws, 'No uploaded images found in session');
      return;
    }

    // Use the last N images (matching the count) as the batch
    const batchPaths = count > 0 && count <= allPaths.length
      ? allPaths.slice(-count)
      : allPaths;

    console.log('pet: image_batch_uploaded for userId=' + client.userId + ', count=' + batchPaths.length + ', batchId=' + batchId + ', textLen=' + userText.length);

    // Send ack to client
    this.sendMessage(client.ws, {
      type: 'image_batch_uploaded_ack',
      count: batchPaths.length,
      batchId,
    });

    // Auto face detection for HTTP-uploaded batch images
    let httpBatchPaths = batchPaths;
    let httpBatchFirstPath = httpBatchPaths[0];
    try {
      const faceResult = await this.runFaceDetection(client, httpBatchPaths);
      if (faceResult) {
        httpBatchPaths = faceResult.updatedPaths;
        httpBatchFirstPath = httpBatchPaths[0];
      }
    } catch (err) {
      console.error('pet: face detection failed for HTTP batch (non-fatal):', err);
    }

    // Dispatch summary to Agent — include user text if provided
    const imageSummary = '[用户上传了' + batchPaths.length + '张图片到session暂存目录]';
    const summaryText = userText
      ? userText + '\n' + imageSummary
      : imageSummary;
    try {
      await this.dispatchToOpenClaw(client, client.userId, summaryText, httpBatchFirstPath, httpBatchPaths);
    } catch (error) {
      console.error('Failed to dispatch HTTP batch summary to OpenClaw:', error);
      this.sendError(client.ws, 'Failed to process uploaded image batch');
    }
  }

  /**
   * Run face_detect.py on the given image paths.
   * If recognized members are found and annotated images are generated,
   * replaces the original paths in mediaPaths with annotated versions.
   * Stores the detection result for injection via before_prompt_build hook.
   *
   * Returns { updatedPaths } if detection ran and produced annotated images,
   * or null if detection was skipped or found no members.
   */
  private async runFaceDetection(
    client: WSClientConnection,
    imagePaths: string[],
  ): Promise<{ updatedPaths: string[] } | null> {
    // Only run if the script exists
    if (!fs.existsSync(FACE_DETECT_SCRIPT)) {
      console.log('pet: face_detect.py not found, skipping auto face detection');
      return null;
    }

    // Determine the member name from familyRole
    const role = client.familyRole || 'son';
    const member = FAMILY_ROLE_TO_MEMBER[role] || 'son';

    // Filter to only image files
    const imageExts = new Set(['.jpg', '.jpeg', '.png', '.bmp', '.webp']);
    const validPaths = imagePaths.filter(p => imageExts.has(path.extname(p).toLowerCase()));
    if (validPaths.length === 0) {
      return null;
    }

    console.log('pet: running auto face detection on ' + validPaths.length + ' image(s) for member=' + member);
    const t0 = Date.now();

    try {
      const result = await new Promise<FaceDetectOutput>((resolve, reject) => {
        const args = [
          FACE_DETECT_SCRIPT,
          '--member', member,
          '--all-members',
          '--annotate',
          '--images', ...validPaths,
        ];

        execFile('python', args, {
          maxBuffer: 10 * 1024 * 1024, // 10MB
          timeout: 30000, // 30 seconds
          env: {
            ...process.env,
            OPENBLAS_NUM_THREADS: '1',
            OMP_NUM_THREADS: '1',
          },
        }, (error, stdout, stderr) => {
          if (stderr) {
            // face_detect.py logs to stderr, this is normal
            for (const line of stderr.split('\n').slice(-5)) {
              if (line.trim()) console.log('pet: [face_detect] ' + line.trim());
            }
          }
          if (error) {
            reject(new Error('face_detect.py failed: ' + error.message));
            return;
          }
          try {
            const parsed = JSON.parse(stdout);
            resolve(parsed as FaceDetectOutput);
          } catch (parseErr) {
            reject(new Error('face_detect.py output parse error: ' + String(parseErr)));
          }
        });
      });

      const elapsed = Date.now() - t0;
      console.log('pet: face detection completed in ' + elapsed + 'ms, faces=' + result.total_faces + ', members=' + result.members_found.join(','));

      if (!result.success || result.members_found.length === 0) {
        console.log('pet: no recognized members found, skipping annotation replacement');
        return null;
      }

      // Build updated paths: replace original with annotated where available
      const originalPathsMap = new Map<string, string>(); // annotated -> original
      const updatedPaths = imagePaths.map(originalPath => {
        const basename = path.basename(originalPath);
        // Find the matching result
        const imgResult = result.results.find(r => r.image === basename);
        if (imgResult?.annotated_image && fs.existsSync(imgResult.annotated_image)) {
          originalPathsMap.set(imgResult.annotated_image, originalPath);
          return imgResult.annotated_image;
        }
        return originalPath;
      });

      // Store pending result for before_prompt_build hook injection
      if (client.userId && originalPathsMap.size > 0) {
        this.pendingFaceDetectResult.set(client.userId, {
          result,
          originalPaths: originalPathsMap,
        });
        console.log('pet: replaced ' + originalPathsMap.size + ' image(s) with annotated versions');
        return { updatedPaths };
      }

      // Members found but no annotated images (shouldn't happen, but handle gracefully)
      if (client.userId) {
        this.pendingFaceDetectResult.set(client.userId, {
          result,
          originalPaths: new Map(),
        });
      }
      return null;

    } catch (err) {
      const elapsed = Date.now() - t0;
      console.error('pet: face detection error after ' + elapsed + 'ms:', err);
      return null;
    }
  }

  /**
   * Save image from base64 to session-level directory and update manifest.
   * Images are stored at: <agentWorkspace>/media/session/
   * Falls back to: ~/.openclaw/media/pet/<userId>/session/ if workspace cannot be resolved.
   */
  private async saveImageToSession(base64Data: string, userId: string, batchId: string): Promise<string> {
    const match = base64Data.match(
      /^data:(image\/jpeg|image\/png);base64,(.+)$/,
    );
    if (!match) {
      throw new Error('Invalid image format. Only jpg and png are supported');
    }

    const mimeType = match[1];
    const base64Content = match[2];
    const buffer = Buffer.from(base64Content, 'base64');

    if (buffer.length > MAX_IMAGE_SIZE_BYTES) {
      throw new Error('Image too large. Max size is ' + MAX_IMAGE_SIZE_MB + 'MB');
    }

    // Save to agent workspace session directory
    const sessionDir = this.getSessionDir(userId);
    if (!fs.existsSync(sessionDir)) {
      fs.mkdirSync(sessionDir, { recursive: true });
    }

    const ext = mimeType === 'image/jpeg' ? 'jpg' : 'png';
    const filename = 'img_' + Date.now() + '_' + Math.random().toString(36).substring(2, 6) + '.' + ext;
    const filepath = path.join(sessionDir, filename);

    fs.writeFileSync(filepath, buffer);
    console.log('Image saved to session: ' + filepath + ' (' + buffer.length + ' bytes)');

    // Update manifest.json
    this.updateSessionManifest(userId, {
      filename,
      path: filepath,
      savedAt: new Date().toISOString(),
      fileSize: buffer.length,
      batchId,
    });

    return filepath;
  }

  /** Read or create the session manifest file */
  private readSessionManifest(userId: string): ManifestEntry[] {
    const manifestPath = path.join(this.getSessionDir(userId), 'manifest.json');
    try {
      if (fs.existsSync(manifestPath)) {
        const data = fs.readFileSync(manifestPath, 'utf-8');
        return JSON.parse(data) as ManifestEntry[];
      }
    } catch (err) {
      console.error('pet: failed to read manifest for userId=' + userId + ':', err);
    }
    return [];
  }

  /** Append an entry to the session manifest */
  private updateSessionManifest(userId: string, entry: ManifestEntry): void {
    const sessionDir = this.getSessionDir(userId);
    if (!fs.existsSync(sessionDir)) {
      fs.mkdirSync(sessionDir, { recursive: true });
    }
    const manifestPath = path.join(sessionDir, 'manifest.json');
    const manifest = this.readSessionManifest(userId);
    manifest.push(entry);
    try {
      fs.writeFileSync(manifestPath, JSON.stringify(manifest, null, 2), 'utf-8');
    } catch (err) {
      console.error('pet: failed to write manifest for userId=' + userId + ':', err);
    }
  }

  /** Get all image paths from the session manifest */
  private getSessionMediaPaths(userId: string): string[] {
    return this.readSessionManifest(userId).map(e => e.path);
  }

  /**
   * Resolve the agent workspace path for a given userId.
   * Looks up the agentId from the connected client, then finds the workspace
   * from the OpenClaw config (agents.list[].workspace).
   * Returns null if not resolvable.
   */
  private getAgentWorkspace(userId: string): string | null {
    // First try the live client, then fall back to the persisted map
    const client = this.clients.get(userId);
    const agentId = client?.agentId ?? this.userAgentMap.get(userId) ?? null;
    if (!agentId) return null;

    const cfg = this.bestKnownConfig || this.api?.runtime?.config;
    const agents: any[] = cfg?.agents?.list ?? [];
    const agent = agents.find((a: any) => a.id === agentId);
    return agent?.workspace ?? null;
  }

  /**
   * Get the session directory for a given userId.
   * Each userId gets its own isolated sub-folder under the session root:
   *   ~/.openclaw/media/pet/<userId>/session/session<userId>/
   *
   * NOTE: Images MUST be stored under ~/.openclaw/media/ (the stateDir/media
   * directory) because OpenClaw's native vision image loader enforces a
   * local-roots allowlist via assertLocalMediaAllowed(). The per-agent
   * workspace directory (e.g. workspace-aya) is explicitly blocked by a
   * hardcoded "workspace-*" prefix check in that function.
   */
  private getSessionDir(userId: string): string {
    const folderName = 'session' + userId;
    return path.join(this.mediaPath, userId, 'session', folderName);
  }

  /** Clean up session directory for a user */
  private cleanupSessionDirectory(userId: string): void {
    const sessionDir = this.getSessionDir(userId);
    try {
      if (fs.existsSync(sessionDir)) {
        fs.rmSync(sessionDir, { recursive: true, force: true });
        console.log('pet: cleaned up session directory for userId=' + userId);
      }
    } catch (err) {
      console.error('pet: failed to clean up session directory for userId=' + userId + ':', err);
    }
  }

  /**
   * Dispatch message to OpenClaw for processing.
   *
   * Official channel plugin flow:
   *   1. resolveAgentRoute
   *   2. resolveStorePath
   *   3. finalizeInboundContext
   *   4. recordInboundSession   <-- critical for Control UI visibility
   *   5. dispatchReplyWithBufferedBlockDispatcher
   */
  private async dispatchToOpenClaw(
    client: WSClientConnection,
    userId: string,
    text: string,
    imagePath?: string,
    mediaPaths?: string[],
  ): Promise<void> {
    if (!this.api?.runtime?.channel) {
      console.warn('OpenClaw runtime not available, using fallback reply');
      await this.fallbackReply(client, text, imagePath);
      return;
    }

    const core = this.api.runtime.channel;

    if (
      !core.routing?.resolveAgentRoute ||
      !core.session?.resolveStorePath ||
      !core.session?.recordInboundSession ||
      !core.reply?.finalizeInboundContext ||
      !core.reply?.dispatchReplyWithBufferedBlockDispatcher
    ) {
      console.warn('OpenClaw channel APIs not fully available');
      console.warn('  Available:', Object.keys(core).join(', '));
      await this.fallbackReply(client, text, imagePath);
      return;
    }

    // Serialize dispatches through a queue to prevent concurrent
    // calls from mutating shared OpenClaw internal state (which causes
    // "No API key" errors when a new agent's dispatch pollutes the
    // global config/model resolution for all subsequent requests).
    const doDispatch = async (): Promise<void> => {

    try {
      const t0 = Date.now();
      console.log('Dispatching to OpenClaw: ' + userId + ' at ' + new Date(t0).toISOString());

      // Use the original config reference (NOT a deep clone).
      // Official OpenClaw channel implementations (Telegram, Line, Discord, plugin-sdk)
      // all pass the original config object.  JSON.parse(JSON.stringify(...)) strips
      // non-serialisable fields (SecretRef objects, class instances, symbols, etc.)
      // that model providers need for API-key resolution.  The dispatch queue already
      // serialises calls, so concurrent-mutation is not a concern.
      const cfgSnapshot = this.bestKnownConfig || this.api!.runtime!.config;

      // 1. Resolve route (use binding-compatible peer ID for matching)
      const peerIdForRouting = this.extractPeerIdForRouting(userId);
      const route = core.routing.resolveAgentRoute({
        cfg: cfgSnapshot,
        channel: CHANNEL_ID,
        accountId: 'default',
        peer: { kind: 'direct', id: peerIdForRouting },
      });

      if (!route) {
        throw new Error('Failed to resolve agent route for userId=' + userId + ' (peerIdForRouting=' + peerIdForRouting + ')');
      }

      // Override sessionKey with full userId for per-device session isolation.
      // Include sessionSuffix so new_conversation generates a truly fresh session.
      const isolatedSessionKey = this.buildSessionKey(route.agentId, userId, client.sessionSuffix);
      route.sessionKey = isolatedSessionKey;

      console.log('Route resolved: sessionKey=' + route.sessionKey + ', agentId=' + route.agentId + ', accountId=' + (route.accountId || 'N/A') + ', peerForRouting=' + peerIdForRouting + ', suffix=' + (client.sessionSuffix || 'none'));

      // 2. Resolve store path (standard OpenClaw session store)
      const storePath = core.session.resolveStorePath(
        cfgSnapshot?.session?.store,
        { agentId: route.agentId },
      );

      console.log('Store path: ' + storePath);

      // 3. Build inbound message context
      const messageId = 'pet-' + Date.now() + '-' + Math.random().toString(36).substring(2, 8);
      // Resolve display name from the connected client for SenderName
      const connectedClient = this.clients.get(userId);
      const senderDisplayName = connectedClient?.displayName || undefined;

      const ctxPayload = core.reply.finalizeInboundContext({
        Body: text,
        RawBody: text,
        CommandBody: text,
        From: CHANNEL_ID + ':' + userId,
        To: CHANNEL_ID + ':default',
        SenderId: userId,
        SenderName: senderDisplayName,
        MessageSid: messageId,
        SessionKey: route.sessionKey,
        AccountId: 'default',
        ChatType: 'direct',
        ConversationLabel: 'user:' + userId,
        Timestamp: Date.now(),
        Provider: CHANNEL_ID,
        Surface: CHANNEL_ID,
        OriginatingChannel: CHANNEL_ID,
        OriginatingTo: CHANNEL_ID + ':default',
        CommandAuthorized: true,
        OwnerAllowFrom: [userId],
        MediaPath: imagePath,
        MediaPaths: mediaPaths ?? (imagePath ? [imagePath] : undefined),
      });

      // 4. Record inbound session (CRITICAL for Control UI visibility!)
      await core.session.recordInboundSession({
        storePath,
        sessionKey: ctxPayload.SessionKey ?? route.sessionKey,
        ctx: ctxPayload,
        onRecordError: (err: unknown) => {
          console.error('pet: failed recording session meta: ' + String(err));
        },
      });

      const t1 = Date.now();
      console.log('Session recorded in ' + (t1 - t0) + 'ms, dispatching reply...');

      // 5. Dispatch reply
      // OpenClaw may emit multiple "final" deliveries in a single turn
      // (e.g. first a conversational reply, then tool results).
      // Each final is sent as an independent done:true message so the
      // frontend can render them as separate chat bubbles.
      // After all deliveries complete, we send a reply_end signal.
      let finalCount = 0;
      const collectedFinalTexts: string[] = []; // Collect final reply texts for JPush fallback

      let lastFinalText: string | null = null; // Dedup: track last delivered final text

      // Register this userId as having an active dispatch so lifecycle events
      // can be correlated with this user (even when sessionKey is stripped).
      this.activeDispatches.set(userId, 'pending');
      console.log('pet: [diag] calling dispatchReplyWithBufferedBlockDispatcher, sessionKey=' + (ctxPayload.SessionKey ?? route.sessionKey) + ', activeDispatches=' + this.activeDispatches.size);
      const dispatchResult = await core.reply.dispatchReplyWithBufferedBlockDispatcher({
        ctx: ctxPayload,
        cfg: cfgSnapshot,
        dispatcherOptions: {
          deliver: async (payload: any, info: any) => {
            const deliverTime = Date.now();
            console.log('pet: [diag] deliver kind=' + info.kind +
              ' textLen=' + (payload.text || '').length +
              ' elapsed=' + (deliverTime - t0) + 'ms' +
              ' infoKeys=' + Object.keys(info).join(',') +
              ' payloadKeys=' + Object.keys(payload).join(','));

            if (info.kind === 'block') {
              // Streaming block: intermediate reasoning/thinking text
              const blockText = payload.text || '';
              console.log('pet: [diag] deliver block textLen=' + blockText.length + ' wsReady=' + (client.ws.readyState === 1));
              if (blockText) {
                this.sendMessage(client.ws, {
                  type: 'stream_block',
                  text: blockText,
                  agentId: client.agentId,
                });
              }
              return;
            }

            if (info.kind === 'tool') {
              // Tool call status update
              const toolText = payload.text || '';
              console.log('pet: [diag] deliver tool textLen=' + toolText.length + ' wsReady=' + (client.ws.readyState === 1));
              if (toolText.trim()) {
                this.sendMessage(client.ws, {
                  type: 'tool_status',
                  text: toolText,
                  agentId: client.agentId,
                });
              }
              return;
            }

            // kind === 'final'
            const rawText = payload.text || '';

            // --- Extract media paths from payload and/or inline MEDIA: lines ---
            // OpenClaw may provide media URLs in payload.mediaUrls / payload.mediaUrl
            // (extracted from MEDIA: lines by the reply pipeline).  As a fallback,
            // also parse any remaining MEDIA: lines in the text itself — the
            // dispatchReplyWithBufferedBlockDispatcher path may not strip them.
            const payloadMediaUrls: string[] = [];
            if (Array.isArray(payload.mediaUrls)) {
              for (const u of payload.mediaUrls) {
                if (typeof u === 'string' && u.length > 0) payloadMediaUrls.push(u);
              }
            } else if (typeof payload.mediaUrl === 'string' && payload.mediaUrl.length > 0) {
              payloadMediaUrls.push(payload.mediaUrl);
            }

            // Parse inline MEDIA: lines from text (lines starting with "MEDIA:")
            const inlineMediaPaths: string[] = [];
            const cleanedLines: string[] = [];
            for (const line of rawText.split('\n')) {
              const mediaMatch = line.match(/^MEDIA:(.+)$/);
              if (mediaMatch) {
                const mediaPath = mediaMatch[1].trim();
                if (mediaPath) inlineMediaPaths.push(mediaPath);
              } else {
                cleanedLines.push(line);
              }
            }

            // Merge: prefer payload media URLs, fall back to inline MEDIA: paths
            const allMediaPaths = payloadMediaUrls.length > 0 ? payloadMediaUrls : inlineMediaPaths;
            // Use cleaned text (MEDIA: lines removed) if we found inline media;
            // otherwise use original text (payload media was already stripped by OpenClaw)
            const text = inlineMediaPaths.length > 0 ? cleanedLines.join('\n') : rawText;

            console.log('pet: [diag] final deliver: payloadMedia=' + payloadMediaUrls.length +
              ', inlineMedia=' + inlineMediaPaths.length +
              ', totalMedia=' + allMediaPaths.length +
              ', cleanedTextLen=' + text.length);

            // Dedup: skip if this final has the exact same text as the previous one
            // (only when there's no media — media deliveries should always go through)
            if (text.trim() && allMediaPaths.length === 0) {
              if (text === lastFinalText) {
                console.log('pet: skipping duplicate final deliver, textLen=' + text.length);
                return;
              }
            }
            lastFinalText = text;

            // --- Send media as image_reply / images_reply / file_reply / files_reply ---
            // MEDIA: directives can point to either images or arbitrary files.
            // We split them by mimeType: images keep the existing image_reply
            // path (thumbnail rendering on client); anything else is sent as
            // file_reply / files_reply so the client renders a file card.
            if (allMediaPaths.length > 0) {
              try {
                const imageEntries: { url: string; filename: string }[] = [];
                const fileEntries: {
                  url: string;
                  filename: string;
                  mimeType: string;
                  size: number;
                }[] = [];
                for (const mediaPath of allMediaPaths) {
                  // Resolve the file path (expand ~ etc.)
                  let resolvedPath = mediaPath;
                  if (resolvedPath.startsWith('~')) {
                    const home = process.env.USERPROFILE || process.env.HOME || '';
                    resolvedPath = path.join(home, resolvedPath.slice(1));
                  }
                  if (!fs.existsSync(resolvedPath)) {
                    console.warn('pet: media file not found in final deliver: ' + resolvedPath);
                    continue;
                  }
                  const filename = path.basename(resolvedPath);
                  const ext = (filename.split('.').pop() || '').toLowerCase();
                  const mimeType = this.getMimeType(ext);

                  if (mimeType.startsWith('image/')) {
                    const token = crypto.randomBytes(16).toString('hex');
                    this.mediaTokens.set(token, {
                      filePath: resolvedPath,
                      mimeType,
                      expiresAt: Date.now() + MEDIA_TOKEN_EXPIRY_MS,
                    });
                    imageEntries.push({ url: '/media/' + token, filename });
                  } else {
                    // Non-image: enforce outbound size cap, then mint a token.
                    let size = 0;
                    try {
                      size = fs.statSync(resolvedPath).size;
                    } catch {
                      /* fall through — handled below */
                    }
                    if (size > MAX_OUTBOUND_FILE_SIZE_BYTES) {
                      console.warn(
                        'pet: skipping oversized file in final deliver: ' + filename +
                        ' (' + (size / (1024 * 1024)).toFixed(1) + 'MB > ' +
                        Math.floor(MAX_OUTBOUND_FILE_SIZE_BYTES / (1024 * 1024)) + 'MB cap)'
                      );
                      continue;
                    }
                    const token = crypto.randomBytes(16).toString('hex');
                    this.mediaTokens.set(token, {
                      filePath: resolvedPath,
                      mimeType,
                      expiresAt: Date.now() + MEDIA_TOKEN_EXPIRY_MS,
                    });
                    fileEntries.push({ url: '/media/' + token, filename, mimeType, size });
                  }
                }

                const sentSomething = imageEntries.length > 0 || fileEntries.length > 0;
                if (sentSomething) {
                  // Caption attaches to whichever group is non-empty; if both
                  // are present we prefer the image group (backward-compatible
                  // with the old single-group behaviour) and send files with
                  // no caption.
                  const caption = text.trim() || undefined;
                  let captionConsumed = false;

                  if (imageEntries.length > 0) {
                    finalCount++;
                    collectedFinalTexts.push(caption ? '[图片] ' + caption : '[图片]');
                    if (imageEntries.length === 1) {
                      this.sendMessage(client.ws, {
                        type: 'image_reply',
                        url: imageEntries[0].url,
                        filename: imageEntries[0].filename,
                        caption,
                        agentId: client.agentId,
                      });
                    } else {
                      this.sendMessage(client.ws, {
                        type: 'images_reply',
                        images: imageEntries.map(e => ({ url: e.url, filename: e.filename })),
                        caption,
                        agentId: client.agentId,
                      });
                    }
                    console.log('pet: sent ' + imageEntries.length + ' media image(s) from final deliver to ' + userId);
                    captionConsumed = true;
                  }

                  if (fileEntries.length > 0) {
                    finalCount++;
                    const fileCaption = captionConsumed ? undefined : caption;
                    collectedFinalTexts.push(fileCaption ? '[文件] ' + fileCaption : '[文件]');
                    if (fileEntries.length === 1) {
                      const entry = fileEntries[0];
                      this.sendMessage(client.ws, {
                        type: 'file_reply',
                        url: entry.url,
                        filename: entry.filename,
                        mimeType: entry.mimeType,
                        size: entry.size,
                        caption: fileCaption,
                        agentId: client.agentId,
                      });
                    } else {
                      this.sendMessage(client.ws, {
                        type: 'files_reply',
                        files: fileEntries,
                        caption: fileCaption,
                        agentId: client.agentId,
                      });
                    }
                    console.log('pet: sent ' + fileEntries.length + ' media file(s) from final deliver to ' + userId);
                  }

                  return; // Media message already includes caption text, no need to send separate reply
                }
              } catch (mediaErr) {
                console.error('pet: error processing media in final deliver:', mediaErr);
                // Fall through to send as text
              }
            }

            // --- Send text-only reply ---
            if (text.trim()) {
              finalCount++;
              collectedFinalTexts.push(text);
              // Each final gets its own done:true so frontend creates a new bubble.
              this.sendMessage(client.ws, {
                type: 'reply',
                text,
                done: true,
                agentId: client.agentId,
              });
            }
          },
          onError: (err: Error) => {
            console.error('OpenClaw reply error:', err);
            this.sendError(client.ws, 'Failed to generate reply');
          },
        },
      });
      const t2 = Date.now();

      // Signal that the entire reply turn is complete.
      if (finalCount === 0) {
        console.warn('pet: no final reply was delivered after ' + (Date.now() - t0) + 'ms, sending fallback. userId=' + userId + ', agentId=' + route.agentId + ', sessionKey=' + route.sessionKey);
        this.sendMessage(client.ws, {
          type: 'reply',
          text: '(No response was generated. Please try again.)',
          done: true,
          agentId: client.agentId,
        });
      }
      // Always send reply_end so the frontend knows the turn is over.
      this.sendMessage(client.ws, { type: 'reply_end', agentId: client.agentId });

      // --- JPush fallback: push notification when WebSocket is disconnected ---
      // If the client's WebSocket is no longer open (app went to background),
      // send a push notification via JPush so the user knows there's a new reply.
      if (client.ws.readyState !== WebSocket.OPEN && collectedFinalTexts.length > 0) {
        const jpushId = client.jpushRegistrationId || this.findJPushIdForUser(userId);
        if (jpushId) {
          const fullText = collectedFinalTexts.join('\n');
          // Truncate to 100 chars for push notification body
          const alertText = fullText.length > 100 ? fullText.substring(0, 100) + '...' : fullText;
          const pushTitle = (client.displayName ? client.displayName + '，' : '') + '你有一条新消息';
          this.sendJPush(jpushId, pushTitle, alertText, { type: 'chat_reply', agentId: client.agentId || '' }).then((result) => {
            if (result.success) {
              console.log('JPush chat reply sent to ' + userId + ' (ws disconnected)');
            } else {
              console.warn('JPush chat reply failed for ' + userId + ': ' + result.error);
            }
          });
        } else {
          console.log('No JPush ID found for offline user ' + userId + ', cannot push reply notification');
        }
      }

      // Clean up active dispatch marker with a delay so that any late
      // outbound.sendText calls from OpenClaw (which may arrive after
      // dispatchReplyWithBufferedBlockDispatcher resolves) are still
      // suppressed by the activeDispatches guard in sendReplyToClient.
      // Without this delay, a race condition can cause duplicate replies.
      setTimeout(() => {
        this.activeDispatches.delete(userId);
        console.log('pet: activeDispatches cleaned up for userId=' + userId + ' (delayed)');
      }, 5000);

      console.log('Reply dispatched, finalCount=' + finalCount);

    } catch (error) {
      console.error('OpenClaw dispatch error:', error);
      this.activeDispatches.delete(userId);
      await this.fallbackReply(client, text, imagePath);
    }

    }; // end doDispatch

    // Chain onto the dispatch queue so only one dispatch runs at a time
    this.dispatchQueue = this.dispatchQueue.then(doDispatch, doDispatch);
    await this.dispatchQueue;
  }

  // ─── User Location Management ──────────────────────────────────────────────

  /**
   * Handle WebSocket 'update_location' message.
   * Updates the user's location for weather push.
   */
  private handleUpdateLocation(client: WSClientConnection, message: any): void {
    if (!client.isAuthenticated || !client.userId) {
      this.sendError(client.ws, 'Not authenticated');
      return;
    }

    const { latitude, longitude, city } = message;
    if (typeof latitude !== 'number' || typeof longitude !== 'number') {
      this.sendError(client.ws, 'latitude and longitude are required numbers');
      return;
    }

    client.latitude = latitude;
    client.longitude = longitude;
    client.city = typeof city === 'string' ? city.trim() : null;

    const locationKey = client.familyRole || client.userId;
    this.updateUserLocation(
      locationKey,
      latitude,
      longitude,
      client.city,
      client.jpushRegistrationId,
      client.familyRole,
    );

    this.sendMessage(client.ws, {
      type: 'location_updated',
      latitude,
      longitude,
      city: client.city,
    });

    console.log('Location updated for ' + client.userId + ': ' + latitude + ',' + longitude + ' ' + (client.city || ''));
  }

  /**
   * Handle WebSocket 'update_settings' message.
   * Updates the user's familyRole, displayName, and/or weatherPushTime without requiring reconnection.
   */
  private handleUpdateSettings(client: WSClientConnection, message: any): void {
    if (!client.isAuthenticated || !client.userId) {
      this.sendError(client.ws, 'Not authenticated');
      return;
    }

    const { familyRole, displayName, weatherPushTime } = message;

    // Track old familyRole for location key migration
    const oldLocationKey = client.familyRole || client.userId;

    // Update client fields if provided
    if (typeof familyRole === 'string') {
      client.familyRole = familyRole.trim() || null;
    }
    if (typeof displayName === 'string') {
      client.displayName = displayName.trim() || null;
    }

    // Parse weatherPushTime: only accept HH:00 or HH:30 format, or empty to clear
    let parsedPushTime: string | null | undefined = undefined;
    if (typeof weatherPushTime === 'string') {
      parsedPushTime = weatherPushTime.trim() || null;
    }

    // Update persisted location data with new settings
    const newLocationKey = client.familyRole || client.userId;

    // If familyRole changed, migrate location data from old key to new key
    if (oldLocationKey !== newLocationKey) {
      const oldData = this.userLocations.get(oldLocationKey);
      if (oldData) {
        this.userLocations.delete(oldLocationKey);
        oldData.familyRole = client.familyRole;
        if (parsedPushTime !== undefined) {
          oldData.weatherPushTime = parsedPushTime;
        }
        oldData.updatedAt = new Date().toISOString();
        this.userLocations.set(newLocationKey, oldData);
        this.saveUserLocations();
      }
    } else {
      // Same key — just update fields in place
      const existing = this.userLocations.get(newLocationKey);
      if (existing) {
        existing.familyRole = client.familyRole;
        if (parsedPushTime !== undefined) {
          existing.weatherPushTime = parsedPushTime;
        }
        existing.updatedAt = new Date().toISOString();
        this.saveUserLocations();
      }
    }

    this.sendMessage(client.ws, {
      type: 'settings_updated',
      familyRole: client.familyRole,
      displayName: client.displayName,
      weatherPushTime: parsedPushTime !== undefined ? parsedPushTime : undefined,
    });

    console.log('Settings updated for ' + client.userId + ': familyRole=' + (client.familyRole || 'none') + ', displayName=' + (client.displayName || 'none') + (parsedPushTime !== undefined ? ', weatherPushTime=' + (parsedPushTime || 'disabled') : ''));
  }

  /**
   * Update and persist a user's location data.
   */
  private updateUserLocation(
    key: string,
    latitude: number,
    longitude: number,
    city: string | null,
    jpushRegistrationId: string | null,
    familyRole: string | null,
    weatherPushTime?: string | null,
  ): void {
    const existing = this.userLocations.get(key);
    this.userLocations.set(key, {
      latitude,
      longitude,
      city,
      jpushRegistrationId,
      familyRole,
      weatherPushTime: weatherPushTime !== undefined ? weatherPushTime : (existing?.weatherPushTime ?? null),
      lastWeatherPushDate: existing?.lastWeatherPushDate ?? null,
      updatedAt: new Date().toISOString(),
    });
    this.saveUserLocations();
  }

  /**
   * Load persisted user locations from disk.
   */
  private loadUserLocations(): void {
    try {
      if (fs.existsSync(this.locationsFilePath)) {
        const raw = fs.readFileSync(this.locationsFilePath, 'utf-8');
        const data = JSON.parse(raw) as Record<string, UserLocationData>;
        this.userLocations = new Map(Object.entries(data));
        console.log('Loaded ' + this.userLocations.size + ' user location(s) from disk');
      }
    } catch (err) {
      console.error('Failed to load user locations:', err);
    }
  }

  /**
   * Save user locations to disk as JSON.
   */
  private saveUserLocations(): void {
    try {
      const data: Record<string, UserLocationData> = {};
      for (const [userId, loc] of this.userLocations) {
        data[userId] = loc;
      }
      fs.writeFileSync(this.locationsFilePath, JSON.stringify(data, null, 2), 'utf-8');
    } catch (err) {
      console.error('Failed to save user locations:', err);
    }
  }

  /**
   * Get all persisted user locations (for scheduled weather push).
   */
  getUserLocations(): Map<string, UserLocationData> {
    return this.userLocations;
  }

  /**
   * Find JPush Registration ID for a given userId.
   * Searches the client object, userLocations (keyed by familyRole or userId),
   * and other connected clients with the same familyRole.
   */
  private findJPushIdForUser(userId: string): string | null {
    // 1. Check the client object directly (may still be in clients map even if ws closed)
    const client = this.clients.get(userId);
    if (client?.jpushRegistrationId) {
      return client.jpushRegistrationId;
    }

    // 2. Check userLocations by userId key
    const locByUserId = this.userLocations.get(userId);
    if (locByUserId?.jpushRegistrationId) {
      return locByUserId.jpushRegistrationId;
    }

    // 3. Check userLocations by familyRole key
    const familyRole = client?.familyRole;
    if (familyRole) {
      const locByRole = this.userLocations.get(familyRole);
      if (locByRole?.jpushRegistrationId) {
        return locByRole.jpushRegistrationId;
      }
    }

    return null;
  }

  /**
   * Find JPush Registration ID for an outbound `to` address.
   * Unlike findJPushIdForUser (which takes a userId), this handles
   * OpenClaw's outbound address format (e.g. "pet:default") and falls
   * back to scanning all known sources for a JPush ID.
   */
  private findJPushIdForOutbound(to: string): string | null {
    // 1. Try treating `to` as a direct userId
    const directResult = this.findJPushIdForUser(to);
    if (directResult) return directResult;

    // 2. Try extracting userId from "channel:accountId" format (e.g. "pet:default")
    if (to.includes(':')) {
      const parts = to.split(':');
      if (parts.length >= 2) {
        const accountId = parts.slice(1).join(':');
        const result = this.findJPushIdForUser(accountId);
        if (result) return result;
      }
    }

    // 3. Scan all clients (including disconnected ones still in the map)
    for (const [, client] of this.clients) {
      if (client.jpushRegistrationId) {
        return client.jpushRegistrationId;
      }
    }

    // 4. Scan all persisted userLocations
    for (const [, loc] of this.userLocations) {
      if (loc.jpushRegistrationId) {
        return loc.jpushRegistrationId;
      }
    }

    return null;
  }

  /**
   * Resolve agentId for an outbound `to` address.
   * Supports formats:
   *   - "pet:accountId:agentId" (three-segment, preferred for cron delivery)
   *   - "pet:accountId" (two-segment, legacy)
   *   - direct userId
   * Checks connected clients and the persisted userAgentMap.
   */
  private resolveAgentIdForOutbound(to: string): string | null {
    // 0. Parse "channel:accountId:agentId" three-segment format
    //    e.g. "pet:default:aya" → agentId = "aya"
    const segments = to.split(':');
    if (segments.length >= 3) {
      const embeddedAgentId = segments.slice(2).join(':');
      if (embeddedAgentId) return embeddedAgentId;
    }

    // 1. Direct match in clients
    const client = this.clients.get(to);
    if (client?.agentId) return client.agentId;

    // 2. Check userAgentMap
    const fromMap = this.userAgentMap.get(to);
    if (fromMap) return fromMap;

    // 3. Parse "channel:accountId" format
    if (to.includes(':')) {
      const accountId = segments[1] || segments.slice(1).join(':');
      const c = this.clients.get(accountId);
      if (c?.agentId) return c.agentId;
      const m = this.userAgentMap.get(accountId);
      if (m) return m;
    }

    // 4. Fallback: scan all clients
    for (const [, c] of this.clients) {
      if (c.agentId) return c.agentId;
    }

    // 5. Fallback: scan userAgentMap
    for (const [, agentId] of this.userAgentMap) {
      return agentId;
    }

    return null;
  }

  // ─── JPush Server API ─────────────────────────────────────────────────────

  /**
   * Send a push notification via JPush REST API.
   * @param registrationId  Target device's JPush Registration ID
   * @param title           Notification title
   * @param alert           Notification body text
   * @param extras          Optional extra key-value data
   */
  private async sendJPush(
    registrationId: string,
    title: string,
    alert: string,
    extras?: Record<string, string>,
  ): Promise<{ success: boolean; error?: string }> {
    if (!JPUSH_APP_KEY || !JPUSH_MASTER_SECRET) {
      console.warn('pet: JPush not configured (PET_JPUSH_APP_KEY / PET_JPUSH_MASTER_SECRET missing); skipping push');
      return { success: false, error: 'JPush not configured' };
    }
    const auth = Buffer.from(JPUSH_APP_KEY + ':' + JPUSH_MASTER_SECRET).toString('base64');
    // For outbound_reply (cron/announce), use custom message instead of
    // notification to avoid duplicate display: the system notification bar
    // shows one and the Android app creates another from extras.
    // Custom messages are silent — only the app receives them and controls
    // notification display.
    const isOutboundReply = extras?.type === 'outbound_reply';
    const payload: Record<string, unknown> = {
      platform: 'android',
      audience: {
        registration_id: [registrationId],
      },
      options: {
        time_to_live: 86400, // 24 hours
      },
    };
    if (isOutboundReply) {
      // Custom message: no system notification, app handles display
      payload.message = {
        msg_content: alert,
        title,
        extras: extras || {},
      };
    } else {
      // Standard notification for chat replies etc.
      payload.notification = {
        android: {
          alert,
          title,
          style: 1,
          big_text: alert,
          extras: extras || {},
        },
      };
    }

    return new Promise((resolve) => {
      const postData = JSON.stringify(payload);
      const options = {
        hostname: 'api.jpush.cn',
        port: 443,
        path: '/v3/push',
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'Authorization': 'Basic ' + auth,
          'Content-Length': Buffer.byteLength(postData),
        },
      };

      // Use https module
      import('https').then((https) => {
        const req = https.request(options, (res: any) => {
          let body = '';
          res.on('data', (chunk: string) => { body += chunk; });
          res.on('end', () => {
            if (res.statusCode === 200) {
              console.log('JPush sent successfully: ' + body);
              resolve({ success: true });
            } else {
              console.error('JPush API error: status=' + res.statusCode + ', body=' + body);
              resolve({ success: false, error: 'JPush API returned ' + res.statusCode + ': ' + body });
            }
          });
        });
        req.on('error', (err: Error) => {
          console.error('JPush request error:', err);
          resolve({ success: false, error: err.message });
        });
        req.write(postData);
        req.end();
      }).catch((err) => {
        console.error('Failed to import https module:', err);
        resolve({ success: false, error: 'Failed to import https module' });
      });
    });
  }

  /**
   * Handle POST /api/push/weather-test
   * Triggers a weather query via the agent and pushes the result to the user's phone.
   *
   * Request body: { token: string, familyRole: string }
   * - familyRole: e.g. 'son', 'dad', 'mom' — used to look up location and jpushRegistrationId
   */
  private async handleWeatherPushTest(
    req: http.IncomingMessage,
    res: http.ServerResponse,
  ): Promise<void> {
    // Parse request body
    const body = await new Promise<string>((resolve) => {
      let data = '';
      req.on('data', (chunk: string) => { data += chunk; });
      req.on('end', () => resolve(data));
    });

    let parsed: any;
    try {
      parsed = JSON.parse(body);
    } catch {
      res.writeHead(400, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ success: false, error: 'Invalid JSON' }));
      return;
    }

    const { token, familyRole } = parsed;

    // Authenticate
    if (token !== this.config.apiToken) {
      res.writeHead(401, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ success: false, error: 'Unauthorized' }));
      return;
    }

    if (!familyRole) {
      res.writeHead(400, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ success: false, error: 'familyRole is required' }));
      return;
    }

    // Look up persisted location data by familyRole
    const locationData = this.userLocations.get(familyRole);
    if (!locationData) {
      res.writeHead(404, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ success: false, error: 'No location data found for familyRole: ' + familyRole }));
      return;
    }

    const jpushId = locationData.jpushRegistrationId;
    if (!jpushId) {
      // Fallback: try to get jpushRegistrationId from the currently connected client
      let fallbackJpushId: string | null = null;
      for (const [, c] of this.clients) {
        if (c.isAuthenticated && c.familyRole === familyRole && c.jpushRegistrationId) {
          fallbackJpushId = c.jpushRegistrationId;
          // Also persist it so future requests don't need this fallback
          locationData.jpushRegistrationId = fallbackJpushId;
          this.saveUserLocations();
          break;
        }
      }
      if (!fallbackJpushId) {
        res.writeHead(404, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ success: false, error: 'No JPush Registration ID found for familyRole: ' + familyRole }));
        return;
      }
    }

    // Find a connected client for this familyRole to dispatch the agent query
    let dispatchUserId: string | null = null;
    for (const [uid, c] of this.clients) {
      if (c.isAuthenticated && c.familyRole === familyRole) {
        dispatchUserId = uid;
        break;
      }
    }
    // Fallback: use any authenticated client
    if (!dispatchUserId) {
      for (const [uid, c] of this.clients) {
        if (c.isAuthenticated) {
          dispatchUserId = uid;
          break;
        }
      }
    }
    if (!dispatchUserId) {
      res.writeHead(404, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ success: false, error: 'No connected client available for dispatch' }));
      return;
    }

    await this.executeWeatherPushTest(
      res,
      dispatchUserId,
      familyRole,
      locationData.jpushRegistrationId!,
      locationData.latitude,
      locationData.longitude,
      locationData.city,
    );
  }

  /**
   * Execute the weather push test: dispatch to agent, collect reply, push via JPush.
   * Uses latitude/longitude to query weather via the daily-weather-push skill.
   */
  private async executeWeatherPushTest(
    res: http.ServerResponse,
    userId: string,
    familyRole: string,
    jpushRegistrationId: string,
    latitude: number,
    longitude: number,
    city?: string | null,
  ): Promise<void> {
    const client = this.clients.get(userId);
    if (!client || !client.isAuthenticated) {
      res.writeHead(404, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ success: false, error: 'Client not connected' }));
      return;
    }

    const cityName = city || '未知城市';
    // Build the weather query using lat/lng, instructing the agent to use the daily-weather-push skill
    const weatherQuery = '请使用 daily-weather-push 技能查询今天的天气。'
      + '用户位置经纬度：' + latitude + ', ' + longitude
      + (city ? '（' + cityName + '）' : '')
      + '。请用 daily-weather-push 技能中规定的固定格式输出天气摘要，包含温度、天气状况、穿衣建议、雨具提醒和活动建议。'
      + '只输出天气摘要内容，不要有其他多余的话。';

    try {
      // Collect the agent's reply text (using familyRole as pushKey for isolated session)
      const replyText = await this.dispatchAndCollectReply(client.displayName || familyRole, familyRole, weatherQuery);

      if (!replyText) {
        res.writeHead(500, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ success: false, error: 'Agent returned no reply' }));
        return;
      }

      // Send push notification via JPush
      const pushResult = await this.sendJPush(
        jpushRegistrationId,
        '🌅 ' + cityName + '今日天气',
        replyText,
        { type: 'weather', city: cityName, lat: String(latitude), lng: String(longitude) },
      );

      if (pushResult.success) {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ success: true, weather: replyText }));
      } else {
        res.writeHead(500, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ success: false, error: pushResult.error, weather: replyText }));
      }
    } catch (err) {
      console.error('Weather push test error:', err);
      res.writeHead(500, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ success: false, error: String(err) }));
    }
  }

  // ─── Scheduled Weather Push ─────────────────────────────────────────────────

  /**
   * Start the weather push scheduler.
   * Checks every 60 seconds whether the current time matches any user's
   * configured weatherPushTime (only on-the-hour or half-hour, e.g. "07:00", "07:30").
   */
  private startWeatherPushScheduler(): void {
    if (this.weatherPushTimer) {
      clearInterval(this.weatherPushTimer);
    }
    // Check every 60 seconds
    this.weatherPushTimer = setInterval(() => {
      this.checkAndPushWeather();
    }, 60_000);
    console.log('pet: Weather push scheduler started (checking every 60s)');
    this.persistHotState();
  }

  /**
   * Check if the current time (HH:mm) matches any user's weatherPushTime,
   * and if so, trigger a weather push for that user.
   * Only triggers on exact half-hour or on-the-hour marks.
   */
  private checkAndPushWeather(): void {
    const now = new Date();
    const minutes = now.getMinutes();
    // Only check at :00 or :30
    if (minutes !== 0 && minutes !== 30) {
      return;
    }
    const currentTime = String(now.getHours()).padStart(2, '0') + ':' + String(minutes).padStart(2, '0');
    const todayDate = now.getFullYear() + '-' + String(now.getMonth() + 1).padStart(2, '0') + '-' + String(now.getDate()).padStart(2, '0');

    for (const [key, loc] of this.userLocations) {
      if (!loc.weatherPushTime || !loc.jpushRegistrationId) {
        continue;
      }
      // Check if push time matches
      if (loc.weatherPushTime !== currentTime) {
        continue;
      }
      // Check if already pushed today
      if (loc.lastWeatherPushDate === todayDate) {
        continue;
      }
      console.log('pet: Scheduled weather push triggered for ' + key + ' at ' + currentTime);
      this.executeScheduledWeatherPush(key, loc, todayDate);
    }
  }

  /**
   * Execute a scheduled weather push for a specific user.
   * Unlike executeWeatherPushTest, this does not require an HTTP response object.
   * Does NOT require an active WebSocket connection — dispatches directly to the agent.
   */
  private async executeScheduledWeatherPush(
    locationKey: string,
    locationData: UserLocationData,
    todayDate: string,
  ): Promise<void> {
    const jpushId = locationData.jpushRegistrationId;
    if (!jpushId) return;

    const cityName = locationData.city || '未知城市';
    const weatherQuery = '请使用 daily-weather-push 技能查询今天的天气。'
      + '用户位置经纬度：' + locationData.latitude + ', ' + locationData.longitude
      + (locationData.city ? '（' + cityName + '）' : '')
      + '。请用 daily-weather-push 技能中规定的固定格式输出天气摘要，包含温度、天气状况、穿衣建议、雨具提醒和活动建议。'
      + '只输出天气摘要内容，不要有其他多余的话。';

    try {
      const senderName = locationData.familyRole || locationKey;
      const replyText = await this.dispatchAndCollectReply(senderName, locationKey, weatherQuery);

      if (!replyText) {
        console.error('pet: Scheduled weather push for ' + locationKey + ': agent returned no reply');
        return;
      }

      const pushResult = await this.sendJPush(
        jpushId,
        '🌅 ' + cityName + '今日天气',
        replyText,
        { type: 'weather', city: cityName, lat: String(locationData.latitude), lng: String(locationData.longitude) },
      );

      if (pushResult.success) {
        // Mark as pushed today to avoid duplicate pushes
        locationData.lastWeatherPushDate = todayDate;
        this.saveUserLocations();
        console.log('pet: Scheduled weather push for ' + locationKey + ' succeeded');
      } else {
        console.error('pet: Scheduled weather push for ' + locationKey + ' JPush failed: ' + pushResult.error);
      }
    } catch (err) {
      console.error('pet: Scheduled weather push for ' + locationKey + ' error:', err);
    }
  }

  /**
   * Dispatch a message to the agent and collect the final reply text.
   * Uses an isolated session (push-weather-{pushKey}) so it does NOT pollute
   * the user's normal chat history.  Agent is always fixed to 'aya'.
   *
   * @param client   - A connected WSClientConnection (needed for display name only)
   * @param pushKey  - A stable key for the push session, e.g. familyRole like 'son'
   * @param text     - The prompt text to send to the agent
   */
  private async dispatchAndCollectReply(
    senderDisplayName: string | undefined,
    pushKey: string,
    text: string,
  ): Promise<string | null> {
    if (!this.api?.runtime?.channel) {
      return null;
    }

    const core = this.api.runtime.channel;
    if (
      !core.routing?.resolveAgentRoute ||
      !core.session?.resolveStorePath ||
      !core.session?.recordInboundSession ||
      !core.reply?.finalizeInboundContext ||
      !core.reply?.dispatchReplyWithBufferedBlockDispatcher
    ) {
      return null;
    }

    return new Promise<string | null>((resolve) => {
      const doDispatch = async (): Promise<void> => {
        try {
          const cfgSnapshot = this.bestKnownConfig || this.api!.runtime!.config;

          // Fixed agent: always use 'aya'
          const fixedAgentId = 'aya';

          // Build an isolated session key dedicated to weather push.
          // Format: agent:aya:pet:default:direct:push-weather-{pushKey}
          // This keeps push conversations completely separate from user chat.
          const isolatedSessionKey = 'agent:' + fixedAgentId + ':' + CHANNEL_ID + ':default:direct:push-weather-' + pushKey;

          // We still need a route-like object for the dispatch pipeline
          const route = { agentId: fixedAgentId, sessionKey: isolatedSessionKey };

          const storePath = core.session!.resolveStorePath(
            cfgSnapshot?.session?.store,
            { agentId: fixedAgentId },
          );

          const messageId = 'pet-push-' + Date.now() + '-' + Math.random().toString(36).substring(2, 8);

          const ctxPayload = core.reply!.finalizeInboundContext({
            Body: text,
            RawBody: text,
            CommandBody: text,
            From: CHANNEL_ID + ':push-weather-' + pushKey,
            To: CHANNEL_ID + ':default',
            SenderId: 'push-weather-' + pushKey,
            SenderName: senderDisplayName,
            MessageSid: messageId,
            SessionKey: isolatedSessionKey,
            AccountId: 'default',
            ChatType: 'direct',
            ConversationLabel: 'push-weather:' + pushKey,
            Timestamp: Date.now(),
            Provider: CHANNEL_ID,
            Surface: CHANNEL_ID,
            OriginatingChannel: CHANNEL_ID,
            OriginatingTo: CHANNEL_ID + ':default',
            CommandAuthorized: true,
          });

          await core.session!.recordInboundSession({
            storePath,
            sessionKey: ctxPayload.SessionKey ?? route.sessionKey,
            ctx: ctxPayload,
            onRecordError: (err: unknown) => {
              console.error('pet: push dispatch session record error: ' + String(err));
            },
          });

          let collectedText = '';

          await core.reply!.dispatchReplyWithBufferedBlockDispatcher({
            ctx: ctxPayload,
            cfg: cfgSnapshot,
            dispatcherOptions: {
              deliver: async (payload: any, info: any) => {
                if (info.kind === 'final') {
                  const t = payload.text || '';
                  if (t.trim()) {
                    collectedText += (collectedText ? '\n' : '') + t;
                  }
                }
                // Do NOT forward to WebSocket — this is a background push,
                // we don't want to pollute the user's chat UI.
              },
              onError: (err: Error) => {
                console.error('Push dispatch reply error:', err);
              },
            },
          });

          resolve(collectedText || null);
        } catch (err) {
          console.error('dispatchAndCollectReply error:', err);
          resolve(null);
        }
      };

      this.dispatchQueue = this.dispatchQueue.then(doDispatch, doDispatch);
    });
  }

  /** Fallback reply when OpenClaw API is not available */
  private async fallbackReply(
    client: WSClientConnection,
    text: string,
    _imagePath?: string,
  ): Promise<void> {
    this.sendMessage(client.ws, {
      type: 'reply',
      text: 'Thinking...',
      done: false,
      agentId: client.agentId,
    });

    await new Promise((resolve) => setTimeout(resolve, 1000));

    const reply =
      'Woof! Message received!\n\n' +
      'You said: "' + text.substring(0, 50) + (text.length > 50 ? '...' : '') + '"\n\n' +
      'Note: This is a fallback reply. The real OpenClaw API is temporarily unavailable.';

    this.sendMessage(client.ws, {
      type: 'reply',
      text: reply,
      done: true,
      agentId: client.agentId,
    });
  }

  /**
   * Flush the outbound media batch for a given userId.
   * Sends a single image_reply (1 image) or images_reply (multiple images)
   * via WebSocket and resolves all pending promises from the deliver loop.
   */
  private flushOutboundMediaBatch(to: string): void {
    const batch = this.outboundMediaBatches.get(to);
    if (!batch) return;
    this.outboundMediaBatches.delete(to);

    const client = this.resolveWsClient(to);
    const messageId = 'pet-media-' + String(Date.now());

    if (client && client.ws.readyState === WebSocket.OPEN) {
      // Generate temporary download tokens for each image.
      // Only send the path portion (/media/<token>); the client already
      // knows the server host:port from its WebSocket connection URL.
      const imageEntries = batch.images.map(img => {
        const token = crypto.randomBytes(16).toString('hex');
        this.mediaTokens.set(token, {
          filePath: img.filePath,
          mimeType: img.mimeType,
          expiresAt: Date.now() + MEDIA_TOKEN_EXPIRY_MS,
        });
        return {
          url: '/media/' + token,
          filename: img.filename,
        };
      });

      if (imageEntries.length === 1) {
        // Single image: use image_reply format
        this.sendMessage(client.ws, {
          type: 'image_reply',
          url: imageEntries[0].url,
          filename: imageEntries[0].filename,
          caption: batch.caption || undefined,
          agentId: client.agentId,
        });
        console.log('pet: flushed single image URL to ' + to + ', filename=' + imageEntries[0].filename);
      } else {
        // Multiple images: send as images_reply message type
        this.sendMessage(client.ws, {
          type: 'images_reply',
          images: imageEntries.map(entry => ({
            url: entry.url,
            filename: entry.filename,
          })),
          caption: batch.caption || undefined,
          agentId: client.agentId,
        });
        console.log('pet: flushed ' + imageEntries.length + ' image URLs to ' + to + ' as images_reply');
      }
    } else {
      console.warn('pet: flushOutboundMediaBatch target not connected: ' + to);
    }

    // Resolve all pending promises so OpenClaw's deliver loop can proceed
    for (const resolve of batch.flushPromiseResolvers) {
      resolve({ channel: CHANNEL_ID, messageId });
    }
  }

  /**
   * Flush the outbound generic-file batch for a given userId.
   *
   * Mirrors flushOutboundMediaBatch but emits file_reply / files_reply instead
   * of image_reply / images_reply, and carries mimeType + size so the client
   * can render a typed file card (icon by mime, "12.3 MB" label, etc.) without
   * having to HEAD the URL first.
   *
   * Why a separate method instead of one polymorphic flush:
   *  - the protocol shapes differ (image messages have no size/mimeType field)
   *  - the client renders them with completely different UI (thumbnail bubble
   *    vs. tappable file card), so keeping the wire formats distinct keeps
   *    each branch obvious for both server and client maintainers.
   */
  private flushOutboundFileBatch(to: string): void {
    const batch = this.outboundFileBatches.get(to);
    if (!batch) return;
    this.outboundFileBatches.delete(to);

    const client = this.resolveWsClient(to);
    const messageId = 'pet-file-' + String(Date.now());

    if (client && client.ws.readyState === WebSocket.OPEN) {
      // Mint per-file token URLs reusing the same /media/<token> endpoint.
      // The HTTP server already streams arbitrary mime types byte-for-byte,
      // so no server-side changes are needed beyond emitting these URLs.
      const fileEntries = batch.files.map(f => {
        const token = crypto.randomBytes(16).toString('hex');
        this.mediaTokens.set(token, {
          filePath: f.filePath,
          mimeType: f.mimeType,
          expiresAt: Date.now() + MEDIA_TOKEN_EXPIRY_MS,
        });
        return {
          url: '/media/' + token,
          filename: f.filename,
          mimeType: f.mimeType,
          size: f.size,
        };
      });

      if (fileEntries.length === 1) {
        const entry = fileEntries[0];
        this.sendMessage(client.ws, {
          type: 'file_reply',
          url: entry.url,
          filename: entry.filename,
          mimeType: entry.mimeType,
          size: entry.size,
          caption: batch.caption || undefined,
          agentId: client.agentId,
        });
        console.log(
          'pet: flushed single file URL to ' + to +
          ', filename=' + entry.filename +
          ', mime=' + entry.mimeType +
          ', size=' + entry.size
        );
      } else {
        this.sendMessage(client.ws, {
          type: 'files_reply',
          files: fileEntries,
          caption: batch.caption || undefined,
          agentId: client.agentId,
        });
        console.log('pet: flushed ' + fileEntries.length + ' file URLs to ' + to + ' as files_reply');
      }
    } else {
      console.warn('pet: flushOutboundFileBatch target not connected: ' + to);
    }

    // Unblock OpenClaw's deliver loop.
    for (const resolve of batch.flushPromiseResolvers) {
      resolve({ channel: CHANNEL_ID, messageId });
    }
  }

  /**
   * Resolve a media URL/path to an absolute local file path.
   * For local files, resolves relative paths against mediaLocalRoots.
   * For remote URLs, downloads to a temp file first.
   */
  private resolveMediaFilePath(
    mediaUrl: string,
    mediaLocalRoots?: string[],
  ): { filePath: string; filename: string; mimeType: string } {
    if (mediaUrl.startsWith('http://') || mediaUrl.startsWith('https://')) {
      // Remote URLs are not supported in the URL-serving mode;
      // fall back to using the URL directly (client can fetch it)
      const urlPath = new URL(mediaUrl).pathname;
      const filename = path.basename(urlPath) || 'image.png';
      const ext = (filename.split('.').pop() || '').toLowerCase();
      const mimeType = this.getMimeType(ext);
      // We can't serve remote URLs through our token system, but the
      // client can load them directly. Return a sentinel.
      throw new Error('Remote media URLs should be sent directly to client, not through token system: ' + mediaUrl);
    }

    // Expand ~ to user home directory (Windows: %USERPROFILE%, Unix: $HOME)
    let resolvedPath = mediaUrl;
    if (resolvedPath.startsWith('~')) {
      const home = process.env.USERPROFILE || process.env.HOME || '';
      resolvedPath = path.join(home, resolvedPath.slice(1));
    }

    // Local file path: resolve against mediaLocalRoots if relative
    if (!path.isAbsolute(resolvedPath) && mediaLocalRoots && mediaLocalRoots.length > 0) {
      for (const root of mediaLocalRoots) {
        const candidate = path.join(root, resolvedPath);
        if (fs.existsSync(candidate)) {
          resolvedPath = candidate;
          break;
        }
      }
    }

    if (!fs.existsSync(resolvedPath)) {
      throw new Error('Media file not found: ' + resolvedPath);
    }

    const filename = path.basename(resolvedPath);
    const ext = (filename.split('.').pop() || '').toLowerCase();
    const mimeType = this.getMimeType(ext);

    return { filePath: resolvedPath, filename, mimeType };
  }

  /**
   * Get MIME type from file extension.
   *
   * The default fallback is intentionally `application/octet-stream` rather
   * than an image type — generic files now flow through this same helper, and
   * lying about an unknown extension being a PNG would make the client try to
   * render arbitrary blobs as images. The image-only callers explicitly
   * verify `mimeType.startsWith('image/')` before treating the result as an
   * image, so this is safe.
   */
  private getMimeType(ext: string): string {
    const mimeMap: Record<string, string> = {
      // Images
      jpg: 'image/jpeg',
      jpeg: 'image/jpeg',
      png: 'image/png',
      gif: 'image/gif',
      webp: 'image/webp',
      svg: 'image/svg+xml',
      bmp: 'image/bmp',
      // Documents
      pdf: 'application/pdf',
      txt: 'text/plain',
      md: 'text/markdown',
      markdown: 'text/markdown',
      csv: 'text/csv',
      json: 'application/json',
      xml: 'application/xml',
      html: 'text/html',
      htm: 'text/html',
      // Office
      doc: 'application/msword',
      docx: 'application/vnd.openxmlformats-officedocument.wordprocessingml.document',
      xls: 'application/vnd.ms-excel',
      xlsx: 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
      ppt: 'application/vnd.ms-powerpoint',
      pptx: 'application/vnd.openxmlformats-officedocument.presentationml.presentation',
      // Archives
      zip: 'application/zip',
      rar: 'application/vnd.rar',
      '7z': 'application/x-7z-compressed',
      tar: 'application/x-tar',
      gz: 'application/gzip',
      // Audio
      mp3: 'audio/mpeg',
      wav: 'audio/wav',
      ogg: 'audio/ogg',
      m4a: 'audio/mp4',
      flac: 'audio/flac',
      // Video
      mp4: 'video/mp4',
      webm: 'video/webm',
      mov: 'video/quicktime',
      avi: 'video/x-msvideo',
      mkv: 'video/x-matroska',
    };
    return mimeMap[ext] || 'application/octet-stream';
  }

  /**
   * Get the first available agent workspace from the config.
   * Used by HTTP API endpoints that don't have a WebSocket userId context.
   */
  private getFirstAgentWorkspace(): string | null {
    const cfg = this.bestKnownConfig || this.api?.runtime?.config;
    const agents: any[] = cfg?.agents?.list ?? [];
    for (const agent of agents) {
      if (agent.workspace) return agent.workspace;
    }
    return null;
  }

  /**
   * Handle GET /api/cloud/images?member=son&page=1&pageSize=20
   * Returns paginated cloud gallery images sorted by savedAt descending.
   * Each image entry includes a temporary media download token URL.
   *
   * The `member` query parameter specifies which family member's cloud folder to read:
   *   - "son" | "mother" | "father"
   * If omitted, all members' manifests are merged (backward compatible).
   */
  /**
   * Handle HTTP image upload: POST /api/upload-image
   * Accepts multipart/form-data with:
   *   - token: API token for authentication
   *   - userId: the userId of the uploading client
   *   - batchId: (optional) batch identifier for grouping images
   *   - image: binary image file (jpg/png)
   *
   * Returns JSON: { success, filePath, filename, fileSize }
   */
  private async handleImageUploadApi(req: http.IncomingMessage, res: http.ServerResponse): Promise<void> {
    // CORS headers
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.setHeader('Access-Control-Allow-Methods', 'POST, OPTIONS');
    res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization');
    res.setHeader('Content-Type', 'application/json');

    if (req.method === 'OPTIONS') {
      res.writeHead(204);
      res.end();
      return;
    }

    try {
      const contentType = req.headers['content-type'] || '';
      if (!contentType.includes('multipart/form-data')) {
        res.writeHead(400);
        res.end(JSON.stringify({ success: false, error: 'Content-Type must be multipart/form-data' }));
        return;
      }

      // Extract boundary from Content-Type header
      const boundaryMatch = contentType.match(/boundary=(.+)/);
      if (!boundaryMatch) {
        res.writeHead(400);
        res.end(JSON.stringify({ success: false, error: 'Missing multipart boundary' }));
        return;
      }
      const boundary = boundaryMatch[1].trim();

      // Read the entire request body (limit to 20MB)
      const MAX_UPLOAD_SIZE = 50 * 1024 * 1024;
      const bodyBuffer = await new Promise<Buffer>((resolve, reject) => {
        const chunks: Buffer[] = [];
        let totalSize = 0;
        req.on('data', (chunk: Buffer) => {
          totalSize += chunk.length;
          if (totalSize > MAX_UPLOAD_SIZE) {
            reject(new Error('Upload too large (max 20MB)'));
            req.destroy();
            return;
          }
          chunks.push(chunk);
        });
        req.on('end', () => resolve(Buffer.concat(chunks)));
        req.on('error', reject);
      });

      // Parse multipart form data
      const parts = this.parseMultipart(bodyBuffer, boundary);

      // Extract fields
      const token = parts.fields['token'];
      const userId = parts.fields['userId'];
      const batchId = parts.fields['batchId'] || 'upload-' + Date.now();
      const imageFile = parts.files['image'];

      // Validate token
      if (!token || token !== this.config.apiToken) {
        res.writeHead(401);
        res.end(JSON.stringify({ success: false, error: 'Authentication failed' }));
        return;
      }

      // Validate userId
      if (!userId) {
        res.writeHead(400);
        res.end(JSON.stringify({ success: false, error: 'userId is required' }));
        return;
      }

      // Validate image
      if (!imageFile) {
        res.writeHead(400);
        res.end(JSON.stringify({ success: false, error: 'image file is required' }));
        return;
      }

      // Validate file type
      const mimeType = imageFile.contentType || 'application/octet-stream';
      if (!mimeType.startsWith('image/jpeg') && !mimeType.startsWith('image/png')) {
        res.writeHead(400);
        res.end(JSON.stringify({ success: false, error: 'Only JPEG and PNG images are supported' }));
        return;
      }

      // Validate file size
      if (imageFile.data.length > MAX_IMAGE_SIZE_BYTES) {
        res.writeHead(400);
        res.end(JSON.stringify({ success: false, error: 'Image too large. Max size is ' + MAX_IMAGE_SIZE_MB + 'MB' }));
        return;
      }

      // Save to session directory
      const sessionDir = this.getSessionDir(userId);
      if (!fs.existsSync(sessionDir)) {
        fs.mkdirSync(sessionDir, { recursive: true });
      }

      const ext = mimeType.includes('png') ? 'png' : 'jpg';
      const filename = 'img_' + Date.now() + '_' + Math.random().toString(36).substring(2, 6) + '.' + ext;
      const filepath = path.join(sessionDir, filename);

      fs.writeFileSync(filepath, imageFile.data);
      console.log('Image uploaded via HTTP: ' + filepath + ' (' + imageFile.data.length + ' bytes)');

      // Update manifest
      this.updateSessionManifest(userId, {
        filename,
        path: filepath,
        savedAt: new Date().toISOString(),
        fileSize: imageFile.data.length,
        batchId,
      });

      this.lastActivity.set(userId, Date.now());

      res.writeHead(200);
      res.end(JSON.stringify({
        success: true,
        filePath: filepath,
        filename,
        fileSize: imageFile.data.length,
      }));
    } catch (error) {
      console.error('Image upload failed:', error);
      res.writeHead(500);
      res.end(JSON.stringify({ success: false, error: 'Upload failed: ' + (error as Error).message }));
    }
  }

  /**
   * Parse multipart/form-data body into fields and files.
   * Lightweight parser — no external dependencies needed.
   */
  private parseMultipart(body: Buffer, boundary: string): {
    fields: Record<string, string>;
    files: Record<string, { data: Buffer; contentType: string; filename: string }>;
  } {
    const fields: Record<string, string> = {};
    const files: Record<string, { data: Buffer; contentType: string; filename: string }> = {};

    const boundaryBuffer = Buffer.from('--' + boundary);
    const endBoundaryBuffer = Buffer.from('--' + boundary + '--');

    // Split body by boundary
    let start = 0;
    const parts: Buffer[] = [];

    while (true) {
      const idx = body.indexOf(boundaryBuffer, start);
      if (idx === -1) break;

      if (start > 0) {
        // Extract the part between previous boundary and current boundary
        // Skip the \r\n after the boundary line
        const partData = body.subarray(start, idx);
        if (partData.length > 4) { // Must have at least \r\n...\r\n
          parts.push(partData);
        }
      }

      start = idx + boundaryBuffer.length;
      // Skip \r\n or -- after boundary
      if (body[start] === 0x0d && body[start + 1] === 0x0a) {
        start += 2;
      } else if (body[start] === 0x2d && body[start + 1] === 0x2d) {
        break; // End boundary
      }
    }

    for (const part of parts) {
      // Find the header/body separator (\r\n\r\n)
      const headerEnd = part.indexOf('\r\n\r\n');
      if (headerEnd === -1) continue;

      const headerStr = part.subarray(0, headerEnd).toString('utf-8');
      // Body starts after \r\n\r\n, and ends before trailing \r\n
      let bodyData = part.subarray(headerEnd + 4);
      // Remove trailing \r\n
      if (bodyData.length >= 2 &&
          bodyData[bodyData.length - 2] === 0x0d &&
          bodyData[bodyData.length - 1] === 0x0a) {
        bodyData = bodyData.subarray(0, bodyData.length - 2);
      }

      // Parse Content-Disposition
      const nameMatch = headerStr.match(/name="([^"]+)"/);
      const filenameMatch = headerStr.match(/filename="([^"]+)"/);
      const contentTypeMatch = headerStr.match(/Content-Type:\s*(.+)/i);

      const fieldName = nameMatch ? nameMatch[1] : '';

      if (filenameMatch) {
        // File field
        files[fieldName] = {
          data: bodyData,
          contentType: contentTypeMatch ? contentTypeMatch[1].trim() : 'application/octet-stream',
          filename: filenameMatch[1],
        };
      } else {
        // Text field
        fields[fieldName] = bodyData.toString('utf-8');
      }
    }

    return { fields, files };
  }

  /**
   * Get or create the cloud gallery SQLite database.
   * Database is stored at ~/.openclaw/cloud/gallery.db
   */
  private getCloudGalleryDb(): InstanceType<typeof Database> {
    const openclawRoot = path.join(
      process.env.USERPROFILE || process.env.HOME || '',
      '.openclaw'
    );
    const cloudRoot = path.join(openclawRoot, 'cloud');
    if (!fs.existsSync(cloudRoot)) {
      fs.mkdirSync(cloudRoot, { recursive: true });
    }
    const dbPath = path.join(cloudRoot, 'gallery.db');
    const db = new Database(dbPath);
    db.pragma('journal_mode = WAL');
    // Create table if not exists
    db.exec(`
      CREATE TABLE IF NOT EXISTS cloud_images (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        filename TEXT NOT NULL,
        date_folder TEXT NOT NULL,
        path TEXT NOT NULL,
        original_filename TEXT NOT NULL,
        keywords TEXT NOT NULL DEFAULT '[]',
        saved_at TEXT NOT NULL,
        file_size INTEGER DEFAULT 0,
        source_batch_id TEXT,
        owner TEXT NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_cloud_images_owner ON cloud_images(owner);
      CREATE INDEX IF NOT EXISTS idx_cloud_images_date ON cloud_images(date_folder);
      CREATE INDEX IF NOT EXISTS idx_cloud_images_saved_at ON cloud_images(saved_at);
      CREATE UNIQUE INDEX IF NOT EXISTS idx_cloud_images_orig ON cloud_images(owner, original_filename);
    `);
    return db;
  }

  private handleCloudImagesApi(req: http.IncomingMessage, res: http.ServerResponse): void {
    try {
      // CORS headers for cross-origin requests from Android app
      res.setHeader('Access-Control-Allow-Origin', '*');
      res.setHeader('Access-Control-Allow-Methods', 'GET, OPTIONS');
      res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization');
      res.setHeader('Content-Type', 'application/json');

      // Parse query parameters
      const urlObj = new URL(req.url || '/', 'http://localhost');
      const page = Math.max(1, parseInt(urlObj.searchParams.get('page') || '1', 10));
      const pageSize = Math.min(50, Math.max(1, parseInt(urlObj.searchParams.get('pageSize') || '20', 10)));
      const memberParam = urlObj.searchParams.get('member') || '';

      const VALID_MEMBERS = ['son', 'mother', 'father'];

      const db = this.getCloudGalleryDb();
      try {
        // Build query based on member filter
        let countSql: string;
        let querySql: string;
        const params: any[] = [];

        if (memberParam && VALID_MEMBERS.includes(memberParam)) {
          countSql = 'SELECT COUNT(*) as total FROM cloud_images WHERE owner = ?';
          querySql = 'SELECT * FROM cloud_images WHERE owner = ? ORDER BY saved_at DESC LIMIT ? OFFSET ?';
          params.push(memberParam);
        } else {
          countSql = 'SELECT COUNT(*) as total FROM cloud_images';
          querySql = 'SELECT * FROM cloud_images ORDER BY saved_at DESC LIMIT ? OFFSET ?';
        }

        const totalRow = db.prepare(countSql).get(...(memberParam && VALID_MEMBERS.includes(memberParam) ? [memberParam] : [])) as any;
        const total = totalRow?.total || 0;

        if (total === 0) {
          res.writeHead(200);
          res.end(JSON.stringify({ images: [], total: 0, page, pageSize, totalPages: 0 }));
          return;
        }

        const totalPages = Math.ceil(total / pageSize);
        const offset = (page - 1) * pageSize;

        const queryParams = memberParam && VALID_MEMBERS.includes(memberParam)
          ? [memberParam, pageSize, offset]
          : [pageSize, offset];
        const rows = db.prepare(querySql).all(...queryParams) as any[];

        // Generate temporary media tokens for each image
        const images = rows.map((row: any) => {
          const filePath = row.path;
          const ext = (path.extname(filePath).replace('.', '') || 'jpg').toLowerCase();
          const mimeType = this.getMimeType(ext);

          const token = crypto.randomBytes(16).toString('hex');
          this.mediaTokens.set(token, {
            filePath,
            mimeType,
            expiresAt: Date.now() + 30 * 60 * 1000,
          });

          let keywords: string[] = [];
          try { keywords = JSON.parse(row.keywords || '[]'); } catch { keywords = []; }

          return {
            url: '/media/' + token,
            thumbnailUrl: '/media/' + token + '?thumb=1',
            filename: row.filename || path.basename(filePath),
            dateFolder: row.date_folder || '',
            keywords,
            savedAt: row.saved_at || '',
            fileSize: row.file_size || 0,
            owner: row.owner || '',
          };
        });

        res.writeHead(200);
        res.end(JSON.stringify({ images, total, page, pageSize, totalPages }));

        console.log('pet: cloud gallery API responded with ' + images.length + ' images (member: ' + (memberParam || 'all') + ', page ' + page + '/' + totalPages + ', total ' + total + ')');
      } finally {
        db.close();
      }
    } catch (err) {
      console.error('pet: cloud gallery API error:', err);
      res.writeHead(500);
      res.end(JSON.stringify({ error: 'Internal server error' }));
    }
  }

  /**
   * Handle DELETE /api/cloud/images
   * Accepts JSON body: { images: [{ filename, owner, savedAt }] }
   * Deletes the specified images from disk and removes their entries from the manifest.
   */
  private async handleCloudImagesDeleteApi(req: http.IncomingMessage, res: http.ServerResponse): Promise<void> {
    // CORS headers
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.setHeader('Access-Control-Allow-Methods', 'GET, DELETE, OPTIONS');
    res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization');
    res.setHeader('Content-Type', 'application/json');

    try {
      // Read request body
      const body = await new Promise<string>((resolve, reject) => {
        let data = '';
        req.on('data', (chunk: Buffer) => { data += chunk.toString(); });
        req.on('end', () => resolve(data));
        req.on('error', reject);
      });

      const parsed = JSON.parse(body);
      const imagesToDelete: Array<{ filename: string; owner: string; savedAt: string }> = parsed.images;

      if (!Array.isArray(imagesToDelete) || imagesToDelete.length === 0) {
        res.writeHead(400);
        res.end(JSON.stringify({ success: false, error: 'images array is required and must not be empty' }));
        return;
      }

      // Limit batch size to prevent abuse
      if (imagesToDelete.length > 50) {
        res.writeHead(400);
        res.end(JSON.stringify({ success: false, error: 'Cannot delete more than 50 images at once' }));
        return;
      }

      const VALID_MEMBERS = ['son', 'mother', 'father'];
      let deletedCount = 0;
      let failedCount = 0;
      const errors: string[] = [];

      const db = this.getCloudGalleryDb();
      try {
        // Use a transaction for atomicity
        const deleteTransaction = db.transaction(() => {
          for (const img of imagesToDelete) {
            const owner = img.owner || '';
            if (!VALID_MEMBERS.includes(owner)) {
              errors.push('Invalid owner: ' + owner + ' for file ' + img.filename);
              failedCount++;
              continue;
            }

            // Find the entry in DB to get the file path
            const row = db.prepare(
              'SELECT id, path FROM cloud_images WHERE filename = ? AND owner = ? AND saved_at = ?'
            ).get(img.filename, owner, img.savedAt) as any;

            if (!row) {
              errors.push('Image not found in database: ' + img.filename);
              failedCount++;
              continue;
            }

            // Delete file from disk
            const filePath = row.path;
            if (filePath && fs.existsSync(filePath)) {
              try {
                fs.unlinkSync(filePath);
                console.log('pet: deleted cloud image file: ' + filePath);
              } catch (unlinkErr) {
                errors.push('Failed to delete file: ' + filePath);
                failedCount++;
                continue;
              }
            } else {
              console.log('pet: cloud image file not found on disk (removed from db): ' + (filePath || 'unknown'));
            }

            // Delete from database
            db.prepare('DELETE FROM cloud_images WHERE id = ?').run(row.id);
            deletedCount++;
          }
        });

        deleteTransaction();

        res.writeHead(200);
        res.end(JSON.stringify({
          success: true,
          deletedCount,
          failedCount,
          errors: errors.length > 0 ? errors : undefined,
        }));

        console.log('pet: cloud images delete API: deleted ' + deletedCount + ', failed ' + failedCount);
      } finally {
        db.close();
      }
    } catch (err) {
      console.error('pet: cloud images delete API error:', err);
      res.writeHead(500);
      res.end(JSON.stringify({ success: false, error: 'Internal server error' }));
    }
  }

  /** Clean up expired media tokens (called from heartbeat) */
  private cleanupExpiredMediaTokens(): void {
    const now = Date.now();
    let cleaned = 0;
    for (const [token, entry] of this.mediaTokens) {
      if (now > entry.expiresAt) {
        this.mediaTokens.delete(token);
        cleaned++;
      }
    }
    if (cleaned > 0) {
      console.log('pet: cleaned up ' + cleaned + ' expired media tokens');
    }
  }

  /**
   * Resolve a WebSocket client from an OpenClaw outbound `to` address.
   * OpenClaw passes `to` as "pet:default" (channel:accountId), but our
   * clients Map is keyed by WebSocket userId (e.g. "kasumi-solo").
   * Falls back to scanning activeDispatches for a connected userId.
   *
   * Supports three-segment format "pet:accountId:agentId" — when an agentId
   * is embedded in the address, only clients matching that agentId are
   * considered (prevents cron delivery from landing on the wrong agent).
   */
  private resolveWsClient(to: string): WSClientConnection | undefined {
    // 0. Extract embedded agentId from three-segment format
    //    e.g. "pet:default:chisato" → targetAgentId = "chisato"
    const segments = to.split(':');
    const targetAgentId = segments.length >= 3 ? segments.slice(2).join(':') : null;
    if (targetAgentId) {
      console.log('pet: resolveWsClient targetAgentId=' + targetAgentId + ' (from to=' + to + ')');
    }

    // 1. Direct match (exact userId)
    const direct = this.clients.get(to);
    if (direct && direct.ws.readyState === WebSocket.OPEN) {
      return direct;
    }

    // 2. If targetAgentId is specified, find a connected client with matching agentId.
    //    Only match solo connections — cron/announce deliveries should land
    //    in the solo chat tab; group connections are ignored.
    if (targetAgentId) {
      for (const [userId, c] of this.clients) {
        if (c.ws.readyState === WebSocket.OPEN && c.agentId === targetAgentId && userId.includes('-solo-')) {
          console.log('pet: resolveWsClient matched agentId=' + targetAgentId + ' → userId=' + userId + ' (solo)');
          return c;
        }
      }
      // No solo connection found — return undefined so the caller uses JPush fallback.
      console.log('pet: resolveWsClient no solo client with agentId=' + targetAgentId + ', will try JPush fallback');
      return undefined;
    }

    // 3. Check activeDispatches: find a userId that has an active dispatch
    //    and is still connected.  This covers the common case where
    //    OpenClaw passes "pet:default" as `to`.
    for (const [userId] of this.activeDispatches) {
      const c = this.clients.get(userId);
      if (c && c.ws.readyState === WebSocket.OPEN) {
        return c;
      }
    }

    // 4. Last resort: find any connected client (single-user common case)
    for (const [, c] of this.clients) {
      if (c.ws.readyState === WebSocket.OPEN) {
        return c;
      }
    }

    return undefined;
  }

  /** Send reply to client */
  private async sendReplyToClient(to: string, text: string): Promise<void> {
    // --- Parse [CRON_REMINDER:jobId:jobName] tag from agent reply ---
    // When a cron job fires, the agent's reply starts with this tag (enforced by SKILL.md).
    // We extract the jobId/jobName, look up the matching pendingCronAlarm, and:
    // 1. Attach the alarmId to JPush extras for precise matching on the Android side
    // 2. Strip the tag from the text so the user sees clean content
    let cleanText = text;
    let matchedAlarmId: string | null = null;
    const cronReminderMatch = text.match(/^\[CRON_REMINDER:([^:]+):([^\]]+)\]\s*/);
    if (cronReminderMatch) {
      const cronJobId = cronReminderMatch[1];
      const cronJobName = cronReminderMatch[2];
      cleanText = text.slice(cronReminderMatch[0].length);
      console.log('pet: sendReplyToClient detected CRON_REMINDER tag: jobId=' + cronJobId + ', jobName=' + cronJobName);

      // Look up matching pendingCronAlarm by jobName (primary) or by agentId + time window (fallback)
      const agentId = this.resolveAgentIdForOutbound(to);
      matchedAlarmId = this.findMatchingCronAlarm(cronJobName, agentId);
      if (matchedAlarmId) {
        console.log('pet: sendReplyToClient matched pendingCronAlarm: alarmId=' + matchedAlarmId + ' for jobName=' + cronJobName);
        this.pendingCronAlarms.delete(matchedAlarmId);
      } else {
        console.log('pet: sendReplyToClient no pendingCronAlarm found for jobName=' + cronJobName);
      }
    }

    const client = this.resolveWsClient(to);
    if (client && client.ws.readyState === WebSocket.OPEN) {
      // Skip if a dispatch is active for this user — the deliver callback
      // inside dispatchReplyWithBufferedBlockDispatcher already sent the
      // final reply via WebSocket.  Without this guard, OpenClaw's internal
      // outbound.sendText call would duplicate the message.
      if (client.userId && this.activeDispatches.has(client.userId)) {
        console.log('pet: sendReplyToClient suppressed (dispatch active) for userId=' + client.userId + ', textLen=' + text.length);
        return;
      }
      // Use the agentId from the three-segment address if available,
      // otherwise fall back to the client's own agentId.
      const segments = to.split(':');
      const addressAgentId = segments.length >= 3 ? segments.slice(2).join(':') : null;
      const effectiveAgentId = addressAgentId || client.agentId;
      console.log('pet: sendReplyToClient sending reply to userId=' + (client.userId || to) + ', agentId=' + effectiveAgentId + ', textLen=' + cleanText.length);
      // Send clean text (tag stripped) + alarmId if matched
      const replyMsg: Record<string, unknown> = { type: 'reply', text: cleanText, done: true, agentId: effectiveAgentId };
      if (matchedAlarmId) {
        replyMsg.cronAlarmId = matchedAlarmId;
      }
      this.sendMessage(client.ws, replyMsg);
    } else {
      // --- JPush fallback for outbound delivery (e.g. cron/announce) ---
      // When no WebSocket client is connected, try to push via JPush
      // so the user still receives the message as a system notification.
      // The extras carry the full message body so the Android client can
      // persist it into the local Room database before the user opens the app.
      const jpushId = this.findJPushIdForOutbound(to);
      if (jpushId) {
        const alertText = cleanText.length > 100 ? cleanText.substring(0, 100) + '...' : cleanText;
        const agentId = this.resolveAgentIdForOutbound(to);
        const pushTitle = '你有一条新消息';
        const extras: Record<string, string> = {
          type: 'outbound_reply',
          agentId: agentId || '',
          fullText: cleanText,
          messageType: 'TEXT',
        };
        // Attach alarmId for precise local alarm matching on Android
        if (matchedAlarmId) {
          extras.cronAlarmId = matchedAlarmId;
        }
        this.sendJPush(jpushId, pushTitle, alertText, extras).then((result) => {
          if (result.success) {
            console.log('pet: sendReplyToClient JPush fallback sent for to=' + to + ', agentId=' + agentId + (matchedAlarmId ? ', cronAlarmId=' + matchedAlarmId : ''));
          } else {
            console.warn('pet: sendReplyToClient JPush fallback failed for to=' + to + ': ' + result.error);
          }
        });
      } else {
        console.log('pet: sendReplyToClient no WS client and no JPush ID for to=' + to + ', message dropped');
      }
    }
  }

  /**
   * Find a matching pending cron alarm by jobName (exact match) or agentId + time window.
   * Returns the alarmId if found, null otherwise.
   */
  private findMatchingCronAlarm(jobName: string, agentId: string | null): string | null {
    const now = Date.now();

    // Primary: exact match by jobName
    for (const [alarmId, info] of this.pendingCronAlarms) {
      if (info.jobName === jobName) {
        return alarmId;
      }
    }

    // Fallback: match by agentId + time window (within 2 minutes of triggerAt)
    if (agentId) {
      for (const [alarmId, info] of this.pendingCronAlarms) {
        if (info.agentId === agentId) {
          const triggerMs = new Date(info.triggerAt).getTime();
          if (Math.abs(now - triggerMs) < 2 * 60 * 1000) {
            return alarmId;
          }
        }
      }
    }

    return null;
  }

  /** Send media (image) to client as base64 data URL */
  private async sendMediaToClient(
    to: string,
    mediaUrl: string,
    mediaLocalRoots?: string[],
  ): Promise<void> {
    const client = this.resolveWsClient(to);
    if (!client || client.ws.readyState !== WebSocket.OPEN) {
      // --- JPush fallback for outbound media delivery ---
      const jpushId = this.findJPushIdForOutbound(to);
      if (jpushId) {
        const agentId = this.resolveAgentIdForOutbound(to);
        this.sendJPush(jpushId, '你有一条新消息', '[图片]', {
          type: 'outbound_reply',
          agentId: agentId || '',
          fullText: '[图片]',
          messageType: 'IMAGE_REPLY',
        }).then((result) => {
          if (result.success) {
            console.log('pet: sendMediaToClient JPush fallback sent for to=' + to + ', agentId=' + agentId);
          } else {
            console.warn('pet: sendMediaToClient JPush fallback failed for to=' + to + ': ' + result.error);
          }
        });
      } else {
        console.warn('pet: sendMedia target not connected and no JPush ID: ' + to);
      }
      return;
    }

    try {
      const { dataUrl, filename } = await this.readMediaAsDataUrl(mediaUrl, mediaLocalRoots);
      this.sendMessage(client.ws, {
        type: 'image_reply',
        image: dataUrl,
        filename,
        agentId: client.agentId,
      });
      console.log('pet: sent image_reply to ' + to + ', filename=' + filename);
    } catch (err) {
      console.error('pet: failed to send media to ' + to + ':', err);
      // Fallback: send the URL as text
      this.sendMessage(client.ws, {
        type: 'reply',
        text: '📎 ' + mediaUrl,
        done: true,
        agentId: client.agentId,
      });
    }
  }

  /**
   * Read a media file (local path or URL) and convert to base64 data URL.
   * Supports local file paths and http/https URLs.
   */
  private async readMediaAsDataUrl(
    mediaUrl: string,
    mediaLocalRoots?: string[],
  ): Promise<{ dataUrl: string; filename: string }> {
    let buffer: Buffer;
    let filename: string;

    if (mediaUrl.startsWith('http://') || mediaUrl.startsWith('https://')) {
      // Remote URL: download the file
      const result = await this.downloadFile(mediaUrl);
      buffer = result.buffer;
      filename = result.filename;
    } else {
      // Local file path: resolve against mediaLocalRoots if relative
      let resolvedPath = mediaUrl;

      if (!path.isAbsolute(mediaUrl) && mediaLocalRoots && mediaLocalRoots.length > 0) {
        for (const root of mediaLocalRoots) {
          const candidate = path.join(root, mediaUrl);
          if (fs.existsSync(candidate)) {
            resolvedPath = candidate;
            break;
          }
        }
      }

      if (!fs.existsSync(resolvedPath)) {
        throw new Error('Media file not found: ' + resolvedPath);
      }

      buffer = fs.readFileSync(resolvedPath);
      filename = path.basename(resolvedPath);
    }

    // Determine MIME type from file extension
    const ext = (filename.split('.').pop() || '').toLowerCase();
    const mimeMap: Record<string, string> = {
      jpg: 'image/jpeg',
      jpeg: 'image/jpeg',
      png: 'image/png',
      gif: 'image/gif',
      webp: 'image/webp',
      svg: 'image/svg+xml',
      bmp: 'image/bmp',
    };
    const mimeType = mimeMap[ext] || 'image/png';

    const base64 = buffer.toString('base64');
    const dataUrl = 'data:' + mimeType + ';base64,' + base64;

    return { dataUrl, filename };
  }

  /**
   * Download a file from a URL and return its buffer + filename.
   */
  private downloadFile(url: string): Promise<{ buffer: Buffer; filename: string }> {
    return new Promise((resolve, reject) => {
      const protocol = url.startsWith('https') ? require('https') : http;
      protocol.get(url, (res: http.IncomingMessage) => {
        if (res.statusCode && res.statusCode >= 300 && res.statusCode < 400 && res.headers.location) {
          // Follow redirect
          this.downloadFile(res.headers.location).then(resolve).catch(reject);
          return;
        }
        if (res.statusCode && res.statusCode !== 200) {
          reject(new Error('HTTP ' + res.statusCode + ' downloading ' + url));
          return;
        }
        const chunks: Buffer[] = [];
        res.on('data', (chunk: Buffer) => chunks.push(chunk));
        res.on('end', () => {
          const buffer = Buffer.concat(chunks);
          // Extract filename from URL or Content-Disposition
          const disposition = res.headers['content-disposition'];
          let filename = 'image.png';
          if (disposition) {
            const match = disposition.match(/filename="?([^"\s;]+)"?/);
            if (match) filename = match[1];
          } else {
            const urlPath = new URL(url).pathname;
            const basename = path.basename(urlPath);
            if (basename && basename.includes('.')) filename = basename;
          }
          resolve({ buffer, filename });
        });
        res.on('error', reject);
      }).on('error', reject);
    });
  }

  /** Send message to WebSocket client */
  private sendMessage(ws: WebSocket, message: any): void {
    if (ws.readyState === WebSocket.OPEN) {
      ws.send(JSON.stringify(message));
    }
  }

  /** Send error to WebSocket client */
  private sendError(ws: WebSocket, error: string): void {
    this.sendMessage(ws, { type: 'error', error });
  }

  /** Clean up expired connections */
  private cleanupExpiredConnections(): void {
    const now = Date.now();
    let cleaned = 0;

    for (const [userId, lastTime] of this.lastActivity.entries()) {
      if (now - lastTime > SESSION_TIMEOUT_MS) {
        const client = this.clients.get(userId);
        if (client) {
          // Clean up batch state if in progress
          if (client.batchState?.timeoutTimer) {
            clearTimeout(client.batchState.timeoutTimer);
            client.batchState = null;
          }
          client.ws.close();
          this.clients.delete(userId);
        }
        this.lastActivity.delete(userId);
        // Remove persisted agentId mapping after cleanup
        this.userAgentMap.delete(userId);
        cleaned++;
      }
    }

    if (cleaned > 0) {
      console.log('Cleaned up ' + cleaned + ' expired connections');
    }
  }
}

// Create plugin instance
const plugin = new PetChannelPlugin();

// Export plugin
export default {
  id: 'pet-channel',
  name: 'Desktop Pet Channel',
  description: 'WebSocket channel for desktop pet with image support',
  configSchema: {
    type: 'object',
    additionalProperties: false,
    properties: {
      port: {
        type: 'number',
        default: 8767,
        description: 'WebSocket server port',
      },
      host: {
        type: 'string',
        default: '0.0.0.0',
        description: 'WebSocket server host',
      },
      apiToken: {
        type: 'string',
        description: 'API authentication token',
      },
    },
  },
  register: plugin.register.bind(plugin),
};
