/**
 * @module pubsub
 * @description Horizontal Multi-Node Fan-Out Bus for ChronoCanvas.
 *
 * ## Architectural Overview: Multi-Node CRDT Fan-Out & Anti-Entropy
 *
 * In a horizontally scaled WebSocket deployment behind an L4/L7 load balancer, peers in the
 * same collaboration room (`roomId`) may land on different ChronoCanvas server processes.
 * Whenever Node A ingests an incremental Yjs update or ephemeral Awareness update from a
 * connected client, it must broadcast that frame to:
 *   1. All other local WebSocket peers in `roomId` connected to Node A.
 *   2. All remote ChronoCanvas server nodes currently hosting `roomId` via Redis Pub/Sub.
 *
 * ### Why At-Most-Once Pub/Sub Is Safe for Yjs State Updates
 * Yjs implements a state-based / operation-based hybrid CRDT derived from the YATA
 * (Yet Another Transformation Approach) algorithm. Every `Y.Doc` update binary is:
 *   - **Commutative**: `apply(apply(S, u1), u2) === apply(apply(S, u2), u1)`
 *   - **Associative**: Grouping updates via `Y.mergeUpdates` yields identical state.
 *   - **Idempotent**: Re-applying an update whose `(clientID, clock)` range is already
 *     dominated by the target `Y.Doc`'s **State Vector** is an `O(1)` no-op.
 *
 * Because updates are idempotent and causal dependencies (left/right origin `ID` pointers)
 * are buffered automatically in Yjs's `PendingStructs` queue until missing predecessors
 * arrive, Redis Pub/Sub does not require heavyweight consensus (Raft/Paxos) for live fan-out:
 *   - Transient network partitions or brief Redis failovers are healed via durable storage
 *     re-hydration and Yjs **Sync Step 1 / Sync Step 2** state-vector anti-entropy handshakes.
 *   - Loop prevention is enforced strictly via `originNodeId`: each server instance stamps
 *     outbound envelopes with a random UUIDv4 `nodeId` and drops self-originated frames.
 */

import { EventEmitter } from 'node:events';
import { randomUUID } from 'node:crypto';
import { Redis, type RedisOptions } from 'ioredis';

/** Discriminates durable CRDT document deltas from ephemeral peer presence/cursor updates. */
export type PubSubFrameKind = 'sync-update' | 'awareness-update';

/**
 * Wire envelope serialized onto Redis Pub/Sub channels (`chronocanvas:room:<roomId>`)
 * or dispatched over the standalone in-process `EventEmitter` fallback bus.
 */
export interface PubSubEnvelope {
  /** Unique identifier of the publishing ChronoCanvas server node (prevents echo loops). */
  originNodeId: string;
  /** Isolated room identifier. */
  roomId: string;
  /** Frame category (`sync-update` vs `awareness-update`). */
  kind: PubSubFrameKind;
  /** Base64-encoded binary payload (raw Yjs update or y-protocols awareness update). */
  payloadBase64: string;
  /** Optional actor identity associated with the update. */
  actor?: string;
  /** Epoch timestamp (ms) when the originating server published this frame. */
  publishedAtMs: number;
}

export type RoomMessageHandler = (
  envelope: PubSubEnvelope,
  binaryPayload: Uint8Array,
  propagationLatencyMs: number
) => void | Promise<void>;

export interface PubSubDiagnostics {
  mode: 'redis' | 'local-event-emitter';
  nodeId: string;
  connected: boolean;
  subscribedRooms: number;
  publishedFrames: number;
  receivedFrames: number;
  suppressedSelfEchoes: number;
}

export interface PubSubBus {
  readonly nodeId: string;
  readonly mode: 'redis' | 'local-event-emitter';
  publish(
    roomId: string,
    kind: PubSubFrameKind,
    payload: Uint8Array,
    actor?: string
  ): Promise<void>;
  subscribeRoom(roomId: string, handler: RoomMessageHandler): Promise<void>;
  unsubscribeRoom(roomId: string, handler?: RoomMessageHandler): Promise<void>;
  getDiagnostics(): PubSubDiagnostics;
  close(): Promise<void>;
}

export interface CreatePubSubOptions {
  /** Redis connection URL (`redis://...` or `rediss://...`). Defaults to `process.env.REDIS_URL`. */
  redisUrl?: string;
  /** Optional deterministic node ID (auto-generated UUIDv4 if omitted). */
  nodeId?: string;
  /**
   * Optional shared `EventEmitter` hub for local mode.
   * Standalone production defaults to a private `EventEmitter`, while multi-node tests
   * can pass a shared `EventEmitter` across multiple `SyncEngine` instances to simulate
   * multi-instance horizontal fan-out in memory without a live Redis daemon.
   */
  localHub?: EventEmitter;
  /** Callback invoked whenever a cross-node frame arrives to record propagation latency. */
  onLatencySample?: (latencyMs: number) => void;
  /** Optional ioredis overrides. */
  redisOptions?: RedisOptions;
}

const CHANNEL_PREFIX = 'chronocanvas:room:';

function roomChannel(roomId: string): string {
  return `${CHANNEL_PREFIX}${roomId}`;
}

/**
 * Zero-dependency in-process `EventEmitter` Pub/Sub implementation.
 * Automatically selected when `REDIS_URL` is unset so ChronoCanvas runs standalone out of the box.
 */
export class LocalEventPubSubBus implements PubSubBus {
  public readonly nodeId: string;
  public readonly mode = 'local-event-emitter' as const;

  private readonly hub: EventEmitter;
  private readonly roomHandlers = new Map<string, Set<RoomMessageHandler>>();
  private readonly hubListeners = new Map<string, (raw: string) => void>();
  private readonly onLatencySample?: (latencyMs: number) => void;

  private publishedFrames = 0;
  private receivedFrames = 0;
  private suppressedSelfEchoes = 0;
  private closed = false;

  constructor(options: CreatePubSubOptions = {}) {
    this.nodeId = options.nodeId ?? randomUUID();
    this.hub = options.localHub ?? new EventEmitter();
    this.hub.setMaxListeners(0);
    this.onLatencySample = options.onLatencySample;
  }

  public async publish(
    roomId: string,
    kind: PubSubFrameKind,
    payload: Uint8Array,
    actor?: string
  ): Promise<void> {
    if (this.closed) return;

    const envelope: PubSubEnvelope = {
      originNodeId: this.nodeId,
      roomId,
      kind,
      payloadBase64: Buffer.from(payload).toString('base64'),
      actor,
      publishedAtMs: Date.now(),
    };

    this.publishedFrames += 1;
    const serialized = JSON.stringify(envelope);
    // Dispatch asynchronously on next microtask to mirror network pub/sub ordering semantics.
    queueMicrotask(() => {
      if (!this.closed) {
        this.hub.emit(roomChannel(roomId), serialized);
      }
    });
  }

  public async subscribeRoom(roomId: string, handler: RoomMessageHandler): Promise<void> {
    if (this.closed) return;

    let handlers = this.roomHandlers.get(roomId);
    if (!handlers) {
      handlers = new Set();
      this.roomHandlers.set(roomId, handlers);

      const channel = roomChannel(roomId);
      const listener = (raw: string): void => {
        this.dispatchRawMessage(roomId, raw);
      };
      this.hubListeners.set(roomId, listener);
      this.hub.on(channel, listener);
    }

    handlers.add(handler);
  }

  public async unsubscribeRoom(roomId: string, handler?: RoomMessageHandler): Promise<void> {
    const handlers = this.roomHandlers.get(roomId);
    if (!handlers) return;

    if (handler) {
      handlers.delete(handler);
    } else {
      handlers.clear();
    }

    if (handlers.size === 0) {
      this.roomHandlers.delete(roomId);
      const listener = this.hubListeners.get(roomId);
      if (listener) {
        this.hub.off(roomChannel(roomId), listener);
        this.hubListeners.delete(roomId);
      }
    }
  }

  public getDiagnostics(): PubSubDiagnostics {
    return {
      mode: this.mode,
      nodeId: this.nodeId,
      connected: !this.closed,
      subscribedRooms: this.roomHandlers.size,
      publishedFrames: this.publishedFrames,
      receivedFrames: this.receivedFrames,
      suppressedSelfEchoes: this.suppressedSelfEchoes,
    };
  }

  public async close(): Promise<void> {
    this.closed = true;
    for (const [roomId, listener] of this.hubListeners.entries()) {
      this.hub.off(roomChannel(roomId), listener);
    }
    this.hubListeners.clear();
    this.roomHandlers.clear();
  }

  private dispatchRawMessage(roomId: string, raw: string): void {
    let envelope: PubSubEnvelope;
    try {
      envelope = JSON.parse(raw) as PubSubEnvelope;
    } catch {
      return;
    }

    if (envelope.originNodeId === this.nodeId) {
      this.suppressedSelfEchoes += 1;
      return;
    }

    const handlers = this.roomHandlers.get(roomId);
    if (!handlers || handlers.size === 0) return;

    this.receivedFrames += 1;
    const latencyMs = Math.max(0, Date.now() - envelope.publishedAtMs);
    this.onLatencySample?.(latencyMs);

    const binaryPayload = new Uint8Array(Buffer.from(envelope.payloadBase64, 'base64'));
    for (const handler of handlers) {
      void Promise.resolve(handler(envelope, binaryPayload, latencyMs)).catch((err) => {
        console.error(`[PubSub:Local] Handler error in room "${roomId}":`, err);
      });
    }
  }
}

/**
 * Production Redis Pub/Sub bus powered by `ioredis`.
 * Maintains dedicated publisher and subscriber TCP connections and subscribes selectively
 * only to rooms actively hosted by this server node (`chronocanvas:room:<roomId>`).
 */
export class RedisPubSubBus implements PubSubBus {
  public readonly nodeId: string;
  public readonly mode = 'redis' as const;

  private readonly pubClient: Redis;
  private readonly subClient: Redis;
  private readonly roomHandlers = new Map<string, Set<RoomMessageHandler>>();
  private readonly onLatencySample?: (latencyMs: number) => void;

  private publishedFrames = 0;
  private receivedFrames = 0;
  private suppressedSelfEchoes = 0;
  private closed = false;

  constructor(redisUrl: string, options: CreatePubSubOptions = {}) {
    this.nodeId = options.nodeId ?? randomUUID();
    this.onLatencySample = options.onLatencySample;

    const sharedOpts: RedisOptions = {
      maxRetriesPerRequest: null,
      enableReadyCheck: true,
      retryStrategy: (times: number) => Math.min(times * 100, 3_000),
      ...options.redisOptions,
    };

    this.pubClient = new Redis(redisUrl, sharedOpts);
    this.subClient = new Redis(redisUrl, sharedOpts);

    this.pubClient.on('error', (err) => {
      console.error(`[PubSub:Redis:Pub:${this.nodeId.slice(0, 8)}] Connection error:`, err.message);
    });
    this.subClient.on('error', (err) => {
      console.error(`[PubSub:Redis:Sub:${this.nodeId.slice(0, 8)}] Connection error:`, err.message);
    });

    this.subClient.on('message', (channel: string, rawMessage: string) => {
      if (!channel.startsWith(CHANNEL_PREFIX)) return;
      const roomId = channel.slice(CHANNEL_PREFIX.length);
      this.handleIncomingRedisMessage(roomId, rawMessage);
    });
  }

  public async publish(
    roomId: string,
    kind: PubSubFrameKind,
    payload: Uint8Array,
    actor?: string
  ): Promise<void> {
    if (this.closed) return;

    const envelope: PubSubEnvelope = {
      originNodeId: this.nodeId,
      roomId,
      kind,
      payloadBase64: Buffer.from(payload).toString('base64'),
      actor,
      publishedAtMs: Date.now(),
    };

    this.publishedFrames += 1;
    await this.pubClient.publish(roomChannel(roomId), JSON.stringify(envelope));
  }

  public async subscribeRoom(roomId: string, handler: RoomMessageHandler): Promise<void> {
    if (this.closed) return;

    let handlers = this.roomHandlers.get(roomId);
    const isFirstForRoom = !handlers;
    if (!handlers) {
      handlers = new Set();
      this.roomHandlers.set(roomId, handlers);
    }
    handlers.add(handler);

    if (isFirstForRoom) {
      await this.subClient.subscribe(roomChannel(roomId));
    }
  }

  public async unsubscribeRoom(roomId: string, handler?: RoomMessageHandler): Promise<void> {
    const handlers = this.roomHandlers.get(roomId);
    if (!handlers) return;

    if (handler) {
      handlers.delete(handler);
    } else {
      handlers.clear();
    }

    if (handlers.size === 0) {
      this.roomHandlers.delete(roomId);
      if (!this.closed) {
        await this.subClient.unsubscribe(roomChannel(roomId));
      }
    }
  }

  public getDiagnostics(): PubSubDiagnostics {
    const isReady =
      !this.closed &&
      this.pubClient.status === 'ready' &&
      this.subClient.status === 'ready';

    return {
      mode: this.mode,
      nodeId: this.nodeId,
      connected: isReady,
      subscribedRooms: this.roomHandlers.size,
      publishedFrames: this.publishedFrames,
      receivedFrames: this.receivedFrames,
      suppressedSelfEchoes: this.suppressedSelfEchoes,
    };
  }

  public async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    this.roomHandlers.clear();

    await Promise.allSettled([this.subClient.quit(), this.pubClient.quit()]);
  }

  private handleIncomingRedisMessage(roomId: string, rawMessage: string): void {
    let envelope: PubSubEnvelope;
    try {
      envelope = JSON.parse(rawMessage) as PubSubEnvelope;
    } catch {
      return;
    }

    if (envelope.originNodeId === this.nodeId) {
      this.suppressedSelfEchoes += 1;
      return;
    }

    const handlers = this.roomHandlers.get(roomId);
    if (!handlers || handlers.size === 0) return;

    this.receivedFrames += 1;
    const latencyMs = Math.max(0, Date.now() - envelope.publishedAtMs);
    this.onLatencySample?.(latencyMs);

    const binaryPayload = new Uint8Array(Buffer.from(envelope.payloadBase64, 'base64'));
    for (const handler of handlers) {
      void Promise.resolve(handler(envelope, binaryPayload, latencyMs)).catch((err) => {
        console.error(`[PubSub:Redis] Handler error in room "${roomId}":`, err);
      });
    }
  }
}

/**
 * Factory that constructs a horizontal `RedisPubSubBus` when `REDIS_URL` is configured,
 * or transparently falls back to a standalone `LocalEventPubSubBus` when `REDIS_URL` is unset.
 */
export function createPubSubBus(options: CreatePubSubOptions = {}): PubSubBus {
  const redisUrl = (options.redisUrl ?? process.env.REDIS_URL ?? '').trim();
  if (redisUrl.length > 0) {
    return new RedisPubSubBus(redisUrl, options);
  }
  return new LocalEventPubSubBus(options);
}
