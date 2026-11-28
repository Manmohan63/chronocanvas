/**
 * @module syncEngine
 * @description Room-Isolated Yjs CRDT Synchronization & Awareness Engine for ChronoCanvas.
 *
 * ## Architectural Deep-Dive: Yjs State Vectors, Sync Protocol & Causal Convergence
 *
 * ### 1. Yjs State Vectors (`Map<clientID, clock>`)
 * Every independent `Y.Doc` replica generates a random 53-bit integer `clientID` and assigns
 * monotonically increasing logical struct clocks (`0, 1, 2, ...`) to every character or CRDT
 * item inserted by that replica. Because clocks per `clientID` are dense and contiguous, the
 * entire causal knowledge of any replica can be summarized as a compact **State Vector**:
 *
 *   `StateVector = { [clientID_A]: nextExpectedClock_A, [clientID_B]: nextExpectedClock_B, ... }`
 *
 * In binary form (`Y.encodeStateVector(doc)`), this map encodes in just `O(active_clients)`
 * variable-length integers (typically a few dozen bytes even for documents with 100,000+ edits!).
 *
 * ### 2. Binary Synchronization Handshake (`y-protocols/sync`)
 * All wire frames begin with an outer `lib0` `VarUint` channel discriminator:
 *   - `0` (`MESSAGE_SYNC`): Durable CRDT document synchronization (`y-protocols/sync`).
 *   - `1` (`MESSAGE_AWARENESS`): Ephemeral cursor/selection/user presence (`y-protocols/awareness`).
 *   - `3` (`MESSAGE_QUERY_AWARENESS`): On-demand request for full room awareness snapshot.
 *
 * Inside `MESSAGE_SYNC` (`0`), the inner `y-protocols/sync` state machine executes:
 *   1. **Sync Step 1 (`messageYjsSyncStep1 = 0`)**:
 *      Sender transmits its compact binary **State Vector**. Both server and newly connected
 *      client send Sync Step 1 upon WebSocket connection establishment so reconciliation is
 *      bidirectional (client learns missing server history; server learns client offline edits).
 *   2. **Sync Step 2 (`messageYjsSyncStep2 = 1`)**:
 *      Receiver decodes the remote State Vector `SV_remote` and calls
 *      `Y.encodeStateAsUpdate(localDoc, SV_remote)`. Yjs slices its struct store to serialize
 *      **only** `Item`s with `clock >= SV_remote[clientID]` plus the current `DeleteSet`
 *      (tombstone ranges), returning the minimal binary diff required to bring the peer up to date.
 *   3. **Incremental Update (`messageYjsUpdate = 2`)**:
 *      After initial handshake convergence, live mutations emit compact incremental binary deltas
 *      (`doc.on('update')`) pushed immediately to local room peers (`O(peers_in_room)`), fanned
 *      out horizontally across server instances via `PubSubBus`, and persisted asynchronously to
 *      `StorageEngine`.
 *
 * ### 3. Conflict Resolution & Tombstone Determinism
 * Concurrent conflicting edits—such as two architects simultaneously editing the same component
 * `Y.Map` key (`last-writer-wins` ordered deterministically by `clientID` tie-breaking) or
 * inserting/deleting items at the exact same position in a `Y.Array`/`Y.Text` (ordered via YATA's
 * non-interleaving `origin` / `rightOrigin` rule over retained tombstones)—converge to
 * byte-for-byte identical state regardless of network arrival order.
 */

import { randomUUID } from 'node:crypto';
import { performance } from 'node:perf_hooks';
import * as Y from 'yjs';
import * as syncProtocol from 'y-protocols/sync';
import * as awarenessProtocol from 'y-protocols/awareness';
import * as encoding from 'lib0/encoding';
import * as decoding from 'lib0/decoding';
import type { WebSocket } from 'ws';

import { type PubSubBus, type PubSubEnvelope } from './pubsub.js';
import { type StorageEngine, materializeYDocToJson } from './storage.js';
import type { AiArchitectGraphPlan } from './aiArchitect.js';

interface NamedActorOrigin {
  readonly __namedActorOrigin: true;
  readonly actor: string;
  readonly customActionSummary?: string;
}

/** Outer wire protocol frame type discriminators (compatible with `y-websocket`). */
export const MESSAGE_SYNC = 0;
export const MESSAGE_AWARENESS = 1;
export const MESSAGE_QUERY_AWARENESS = 3;

const METRICS_WINDOW_MS = 10_000;
const MAX_LATENCY_SAMPLES = 1_000;

export interface PeerSocket {
  readonly readyState: number;
  send(data: Uint8Array, cb?: (err?: Error) => void): void;
  close(code?: number, reason?: string): void;
  on(event: 'message', listener: (data: Buffer | ArrayBuffer | Buffer[]) => void): this;
  on(event: 'close', listener: () => void): this;
  on(event: 'error', listener: (err: Error) => void): this;
}

interface PeerConnection {
  readonly peerId: string;
  readonly roomId: string;
  readonly socket: PeerSocket;
  actor: string;
  readonly controlledClientIds: Set<number>;
  readonly connectedAtMs: number;
}

interface RoomContext {
  readonly roomId: string;
  readonly doc: Y.Doc;
  readonly awareness: awarenessProtocol.Awareness;
  readonly peers: Map<string, PeerConnection>;
  readonly clientActorDirectory: Map<number, string>;
  persistenceChain: Promise<void>;
  cumulativeRawDeltaBytes: number;
  latestCompactedBytes: number;
  equivalentJsonHistoryBytes: number;
  lastActivityMs: number;
  evictionTimer: NodeJS.Timeout | null;
  readonly pubsubHandler: (
    envelope: PubSubEnvelope,
    binaryPayload: Uint8Array,
    propagationLatencyMs: number
  ) => void;
  readonly docUpdateHandler: (
    update: Uint8Array,
    origin: unknown,
    doc: Y.Doc,
    tr: Y.Transaction
  ) => void;
  readonly awarenessUpdateHandler: (
    changes: { added: number[]; updated: number[]; removed: number[] },
    origin: unknown
  ) => void;
}

export interface BinaryCompressionMetrics {
  /** Sum of raw incremental Yjs binary update bytes observed/persisted. */
  rawDeltaBytes: number;
  /** Sum of compacted `Y.Doc` binary state bytes (`Y.encodeStateAsUpdate`). */
  compactedStateBytes: number;
  /** Estimated UTF-8 JSON equivalent bytes across state snapshots & mutation events. */
  equivalentJsonBytes: number;
  /** Bytes saved by Yjs snapshot compaction (`rawDeltaBytes - compactedStateBytes`). */
  compactionSavedBytes: number;
  /** Percentage saved by Yjs snapshot compaction vs uncompacted binary deltas (`0..100`). */
  compactionSavingsPercent: number;
  /** Percentage saved by compacted Yjs binary state vs equivalent JSON representation (`0..100`). */
  vsJsonSavingsPercent: number;
}

export interface SyncMetricsSnapshot {
  activeRooms: number;
  connectedPeers: number;
  messagesPerSec: number;
  totalMessagesProcessed: number;
  avgSyncPropagationLatencyMs: number;
  p95SyncPropagationLatencyMs: number;
  binaryCompressionSavings: BinaryCompressionMetrics;
  uptimeSec: number;
  pubsub: ReturnType<PubSubBus['getDiagnostics']>;
  storageBackend: StorageEngine['adapter']['backend'];
}

export interface SyncEngineOptions {
  storage: StorageEngine;
  pubsub: PubSubBus;
  /**
   * Milliseconds to retain an idle in-memory `RoomContext` after the last peer disconnects
   * before flushing & evicting it (re-hydrating on demand from `StorageEngine`).
   * Set to `0` to disable automatic eviction. Defaults to `60_000` (60s).
   */
  idleRoomEvictionMs?: number;
}

/** Socket `OPEN` readyState constant (`WebSocket.OPEN === 1`). */
const WS_OPEN = 1;

/**
 * Summarizes the CRDT structures touched inside a `Y.Transaction` into a concise,
 * human-readable architectural action description for the Time-Travel scrub timeline.
 */
function summarizeTransaction(tr: Y.Transaction, updateByteLength: number): string {
  const segments: string[] = [];

  for (const [changedType, subs] of tr.changed.entries()) {
    // Walk up to root shared key name if nested type was mutated
    let rootName: string | null = null;
    for (const [shareName, shareVal] of tr.doc.share.entries()) {
      if (shareVal === changedType) {
        rootName = shareName;
        break;
      }
    }

    if (!rootName) {
      let cursorParent = (changedType as unknown as { _item?: { parent?: unknown } })._item?.parent;
      let guard = 0;
      while (cursorParent && guard < 16) {
        guard += 1;
        for (const [shareName, shareVal] of tr.doc.share.entries()) {
          if (shareVal === cursorParent) {
            rootName = shareName;
            break;
          }
        }
        if (rootName) break;
        cursorParent = (cursorParent as { _item?: { parent?: unknown } })._item?.parent;
      }
    }

    const label = rootName ?? 'canvas';
    const touchedKeys = Array.from(subs).filter((k): k is string => typeof k === 'string');
    if (touchedKeys.length > 0) {
      const preview = touchedKeys.slice(0, 3).join(', ');
      const suffix = touchedKeys.length > 3 ? ` +${touchedKeys.length - 3}` : '';
      segments.push(`${label}[${preview}${suffix}]`);
    } else {
      segments.push(label);
    }
  }

  if (segments.length > 0) {
    const unique = Array.from(new Set(segments)).slice(0, 3);
    return `Updated ${unique.join(', ')} (${updateByteLength}B)`;
  }

  const deletedClients = tr.deleteSet.clients.size;
  if (deletedClients > 0) {
    return `Deleted elements (${updateByteLength}B tombstone delta)`;
  }

  return `Synced CRDT delta (${updateByteLength}B)`;
}

/** Normalizes raw `ws` message buffers (`Buffer`, `ArrayBuffer`, `Buffer[]`) into `Uint8Array`. */
function normalizeRawData(raw: Buffer | ArrayBuffer | Buffer[] | Uint8Array): Uint8Array {
  if (raw instanceof Uint8Array && !Buffer.isBuffer(raw)) {
    return raw;
  }
  if (Buffer.isBuffer(raw)) {
    return new Uint8Array(raw.buffer, raw.byteOffset, raw.byteLength);
  }
  if (raw instanceof ArrayBuffer) {
    return new Uint8Array(raw);
  }
  if (Array.isArray(raw)) {
    const concatenated = Buffer.concat(raw);
    return new Uint8Array(
      concatenated.buffer,
      concatenated.byteOffset,
      concatenated.byteLength
    );
  }
  return new Uint8Array(0);
}

/**
 * Coordinates room-isolated `Y.Doc` instances, binary `y-protocols` sync/awareness framing,
 * horizontal Redis/EventEmitter pub/sub fan-out, durable Time-Travel storage, and telemetry.
 */
export class SyncEngine {
  private readonly storage: StorageEngine;
  private readonly pubsub: PubSubBus;
  private readonly idleRoomEvictionMs: number;

  private readonly rooms = new Map<string, RoomContext>();
  private readonly roomInitPromises = new Map<string, Promise<RoomContext>>();

  private readonly messageTimestampsMs: number[] = [];
  private readonly latencySamplesMs: number[] = [];
  private totalMessagesProcessed = 0;
  private readonly startedAtMs = Date.now();
  private closed = false;

  constructor(options: SyncEngineOptions) {
    this.storage = options.storage;
    this.pubsub = options.pubsub;
    this.idleRoomEvictionMs = options.idleRoomEvictionMs ?? 60_000;
  }

  /**
   * Attaches a newly upgraded WebSocket peer to `roomId`, executing initial Yjs
   * Sync Step 1 + Awareness state push and wiring bidirectional binary frame handlers.
   */
  public async handleConnection(
    socket: WebSocket | PeerSocket,
    roomId: string,
    initialActor?: string
  ): Promise<string> {
    if (this.closed) {
      socket.close(1001, 'Server shutting down');
      return '';
    }

    const peerId = randomUUID();
    let disconnectedBeforeReady = false;
    let readyRoom: RoomContext | null = null;
    const preHydrationQueue: Uint8Array[] = [];

    const peer: PeerConnection = {
      peerId,
      roomId,
      socket: socket as PeerSocket,
      actor: (initialActor && initialActor.trim()) || `peer-${peerId.slice(0, 8)}`,
      controlledClientIds: new Set<number>(),
      connectedAtMs: Date.now(),
    };

    // Attach socket listeners synchronously BEFORE awaiting async storage/pubsub hydration
    // so SyncStep1 / Awareness frames sent immediately on `ws.onopen` are never dropped.
    socket.on('message', (rawData: Buffer | ArrayBuffer | Buffer[]) => {
      const binaryFrame = normalizeRawData(rawData);
      if (readyRoom) {
        this.processIncomingPeerFrame(readyRoom, peer, binaryFrame);
      } else if (!disconnectedBeforeReady) {
        preHydrationQueue.push(new Uint8Array(binaryFrame));
      }
    });

    const cleanup = (): void => {
      if (readyRoom) {
        this.disconnectPeer(readyRoom, peer);
      } else {
        disconnectedBeforeReady = true;
        preHydrationQueue.length = 0;
      }
    };
    socket.on('close', cleanup);
    socket.on('error', (err: Error) => {
      console.error(`[SyncEngine] WebSocket error for peer "${peer.peerId}" in "${roomId}":`, err.message);
      cleanup();
    });

    const room = await this.getOrCreateRoom(roomId);
    if (disconnectedBeforeReady || this.closed) {
      return peerId;
    }

    if (room.evictionTimer) {
      clearTimeout(room.evictionTimer);
      room.evictionTimer = null;
    }

    room.peers.set(peerId, peer);
    room.lastActivityMs = Date.now();
    readyRoom = room;

    // 1. Initiate Sync Step 1 from server -> client so client replies with Sync Step 2
    const syncStep1Encoder = encoding.createEncoder();
    encoding.writeVarUint(syncStep1Encoder, MESSAGE_SYNC);
    syncProtocol.writeSyncStep1(syncStep1Encoder, room.doc);
    this.safeSend(peer.socket, encoding.toUint8Array(syncStep1Encoder));

    // 2. Push existing room peer cursors/presence if any awareness states are active
    const existingAwarenessClients = Array.from(room.awareness.getStates().keys());
    if (existingAwarenessClients.length > 0) {
      const awarenessEncoder = encoding.createEncoder();
      encoding.writeVarUint(awarenessEncoder, MESSAGE_AWARENESS);
      encoding.writeVarUint8Array(
        awarenessEncoder,
        awarenessProtocol.encodeAwarenessUpdate(room.awareness, existingAwarenessClients)
      );
      this.safeSend(peer.socket, encoding.toUint8Array(awarenessEncoder));
    }

    // 3. Replay any client frames that arrived while the room was hydrating from storage
    while (preHydrationQueue.length > 0) {
      const queuedFrame = preHydrationQueue.shift()!;
      this.processIncomingPeerFrame(room, peer, queuedFrame);
    }

    return peerId;
  }

  /**
   * Retrieves or lazily hydrates an isolated `RoomContext` for `roomId`.
   * Concurrent callers for the same uninitialized `roomId` coalesce onto a single hydration promise.
   */
  public async getOrCreateRoom(roomId: string): Promise<RoomContext> {
    const existing = this.rooms.get(roomId);
    if (existing) {
      if (existing.evictionTimer) {
        clearTimeout(existing.evictionTimer);
        existing.evictionTimer = null;
      }
      return existing;
    }

    const inflight = this.roomInitPromises.get(roomId);
    if (inflight) {
      return inflight;
    }

    const initPromise = this.initializeRoom(roomId);
    this.roomInitPromises.set(roomId, initPromise);
    try {
      return await initPromise;
    } finally {
      this.roomInitPromises.delete(roomId);
    }
  }

  /**
   * Waits for all in-flight asynchronous storage writes for `roomId` to settle.
   * Ensures read-after-write consistency on Time-Travel HTTP endpoints.
   */
  public async flushRoom(roomId: string): Promise<void> {
    const pendingInit = this.roomInitPromises.get(roomId);
    if (pendingInit) {
      await pendingInit;
    }
    const room = this.rooms.get(roomId);
    if (room) {
      await room.persistenceChain;
    }
  }

  /** Flushes pending persistence pipelines across all active rooms. */
  public async flushAll(): Promise<void> {
    await Promise.all(Array.from(this.rooms.keys()).map((roomId) => this.flushRoom(roomId)));
  }

  /**
   * Records an external cross-node pub/sub latency sample into the rolling latency histogram.
   */
  public recordLatencySample(latencyMs: number): void {
    if (!Number.isFinite(latencyMs) || latencyMs < 0) return;
    this.latencySamplesMs.push(latencyMs);
    if (this.latencySamplesMs.length > MAX_LATENCY_SAMPLES) {
      this.latencySamplesMs.shift();
    }
  }

  /**
   * Computes live server telemetry including active rooms, connected peers, rolling
   * messages/sec, average & p95 propagation latency (ms), and binary CRDT compression savings.
   */
  public async getMetrics(): Promise<SyncMetricsSnapshot> {
    const now = Date.now();
    this.pruneMessageWindow(now);

    let connectedPeers = 0;
    let activeRawBytes = 0;
    let activeCompactedBytes = 0;
    let activeEquivalentJsonBytes = 0;

    for (const room of this.rooms.values()) {
      connectedPeers += room.peers.size;
      const compactedBytes = Y.encodeStateAsUpdate(room.doc).byteLength;
      room.latestCompactedBytes = compactedBytes;

      const currentJsonBytes = Buffer.byteLength(
        JSON.stringify(materializeYDocToJson(room.doc)),
        'utf8'
      );

      activeRawBytes += room.cumulativeRawDeltaBytes;
      activeCompactedBytes += compactedBytes;
      activeEquivalentJsonBytes += Math.max(
        currentJsonBytes,
        room.equivalentJsonHistoryBytes
      );
    }

    const persistedTotals = await this.storage.getCompressionTotals();
    const rawDeltaBytes = Math.max(activeRawBytes, persistedTotals.cumulativeRawDeltaBytes);
    const compactedStateBytes =
      this.rooms.size > 0
        ? Math.max(activeCompactedBytes, persistedTotals.latestCompactedSnapshotBytes)
        : persistedTotals.latestCompactedSnapshotBytes;

    // Conservative JSON baseline: each delta event in JSON patch/envelope format averages >= 3.2x
    // compact varint binary framing when no active room JSON history cache is loaded.
    const estimatedJsonBaseline = Math.max(
      activeEquivalentJsonBytes,
      Math.round(rawDeltaBytes * 3.2),
      compactedStateBytes
    );

    const compactionSavedBytes = Math.max(0, rawDeltaBytes - compactedStateBytes);
    const compactionSavingsPercent =
      rawDeltaBytes > 0
        ? Number(((compactionSavedBytes / rawDeltaBytes) * 100).toFixed(2))
        : 0;

    const jsonSavedBytes = Math.max(0, estimatedJsonBaseline - compactedStateBytes);
    const vsJsonSavingsPercent =
      estimatedJsonBaseline > 0
        ? Number(((jsonSavedBytes / estimatedJsonBaseline) * 100).toFixed(2))
        : 0;

    const elapsedWindowSec = Math.min(
      METRICS_WINDOW_MS / 1000,
      Math.max(1, (now - this.startedAtMs) / 1000)
    );
    const messagesPerSec = Number(
      (this.messageTimestampsMs.length / elapsedWindowSec).toFixed(2)
    );

    const { avgMs, p95Ms } = this.computeLatencyStats();

    return {
      activeRooms: this.rooms.size,
      connectedPeers,
      messagesPerSec,
      totalMessagesProcessed: this.totalMessagesProcessed,
      avgSyncPropagationLatencyMs: avgMs,
      p95SyncPropagationLatencyMs: p95Ms,
      binaryCompressionSavings: {
        rawDeltaBytes,
        compactedStateBytes,
        equivalentJsonBytes: estimatedJsonBaseline,
        compactionSavedBytes,
        compactionSavingsPercent,
        vsJsonSavingsPercent,
      },
      uptimeSec: Number(((now - this.startedAtMs) / 1000).toFixed(2)),
      pubsub: this.pubsub.getDiagnostics(),
      storageBackend: this.storage.adapter.backend,
    };
  }

  /** Inspects a live room's materialized JSON state (used by diagnostics and tests). */
  public getLiveRoomSnapshot(roomId: string): Record<string, unknown> | null {
    const room = this.rooms.get(roomId);
    if (!room) return null;
    return materializeYDocToJson(room.doc);
  }

  /**
   * Executes an `AiArchitectGraphPlan` directly inside the room's authoritative `Y.Doc`
   * as named actor `AI-Architect`, pacing node-by-node and edge-by-edge mutations so
   * every connected browser peer sees live incremental assembly + AI cursor awareness,
   * and every step is recorded as an individually scrubbable Time-Travel delta frame.
   */
  public async applyAiArchitectPlan(
    roomId: string,
    plan: AiArchitectGraphPlan,
    options: { stepDelayMs?: number } = {}
  ): Promise<{ preSeqId: number; postSeqId: number; stepsApplied: number }> {
    const room = await this.getOrCreateRoom(roomId);
    await room.persistenceChain;
    const preSeqId = await this.storage.adapter.getRoomLatestSeqId(roomId);

    const stepDelayMs = Math.max(0, Math.min(400, options.stepDelayMs ?? 95));
    const aiAwarenessClientId = 900_001;
    let stepsApplied = 0;

    const nodesMap = room.doc.getMap<Y.Map<unknown>>('nodes');
    const edgesMap = room.doc.getMap<Y.Map<unknown>>('edges');
    const annotationsMap = room.doc.getMap<Y.Map<unknown>>('annotations');

    const broadcastAiPresence = (
      cursor: { x: number; y: number } | null,
      selectedNodeId: string | null
    ): void => {
      const states = room.awareness.getStates();
      if (cursor === null && selectedNodeId === null) {
        awarenessProtocol.removeAwarenessStates(
          room.awareness,
          [aiAwarenessClientId],
          'ai-architect'
        );
        return;
      }
      states.set(aiAwarenessClientId, {
        user: {
          id: 'ai-architect-agent',
          name: 'AI-Architect',
          color: '#c084fc',
          peerSlot: 'ai',
        },
        cursor,
        selectedNodeId,
      });
      const prevClock = room.awareness.meta.get(aiAwarenessClientId)?.clock ?? 0;
      room.awareness.meta.set(aiAwarenessClientId, {
        clock: prevClock + 1,
        lastUpdated: Date.now(),
      });
      room.awareness.emit('update', [
        { added: prevClock === 0 ? [aiAwarenessClientId] : [], updated: prevClock > 0 ? [aiAwarenessClientId] : [], removed: [] },
        'ai-architect',
      ]);
    };

    try {
      // 1. Assemble nodes one-by-one into `nodes` (`Y.Map`)
      for (const nodeOp of plan.add_nodes) {
        if (this.closed) break;
        broadcastAiPresence({ x: nodeOp.x + 110, y: nodeOp.y + 48 }, nodeOp.id);

        const origin: NamedActorOrigin = {
          __namedActorOrigin: true,
          actor: 'AI-Architect',
          customActionSummary: `Added ${nodeOp.kind} "${nodeOp.label}"`,
        };

        room.doc.transact(() => {
          const yNode = new Y.Map<unknown>();
          yNode.set('id', nodeOp.id);
          yNode.set('kind', nodeOp.kind);
          yNode.set('label', nodeOp.label);
          yNode.set('specs', nodeOp.specs);
          yNode.set('x', Math.round(nodeOp.x));
          yNode.set('y', Math.round(nodeOp.y));
          yNode.set('updatedBy', 'AI-Architect');
          nodesMap.set(nodeOp.id, yNode);
        }, origin);

        stepsApplied += 1;
        if (stepDelayMs > 0) {
          await new Promise((r) => setTimeout(r, stepDelayMs));
        }
      }

      // 2. Wire directed edges into `edges` (`Y.Map`)
      for (const edgeOp of plan.add_edges) {
        if (this.closed) break;
        const targetNode = nodesMap.get(edgeOp.target);
        const tx = targetNode instanceof Y.Map ? Number(targetNode.get('x') ?? 200) : 200;
        const ty = targetNode instanceof Y.Map ? Number(targetNode.get('y') ?? 200) : 200;
        broadcastAiPresence({ x: tx + 20, y: ty + 54 }, edgeOp.target);

        const origin: NamedActorOrigin = {
          __namedActorOrigin: true,
          actor: 'AI-Architect',
          customActionSummary: `Wired edge (${edgeOp.label})`,
        };

        room.doc.transact(() => {
          const yEdge = new Y.Map<unknown>();
          yEdge.set('id', edgeOp.id);
          yEdge.set('source', edgeOp.source);
          yEdge.set('target', edgeOp.target);
          yEdge.set('label', edgeOp.label);
          edgesMap.set(edgeOp.id, yEdge);
        }, origin);

        stepsApplied += 1;
        if (stepDelayMs > 0) {
          await new Promise((r) => setTimeout(r, Math.max(25, Math.round(stepDelayMs * 0.6))));
        }
      }

      // 3. Attach architectural annotations onto target nodes & `annotations` map
      if (plan.annotate.length > 0 && !this.closed) {
        const origin: NamedActorOrigin = {
          __namedActorOrigin: true,
          actor: 'AI-Architect',
          customActionSummary: `Annotated architecture (${plan.annotate.length} design notes)`,
        };

        room.doc.transact(() => {
          plan.annotate.forEach((ann, idx) => {
            const annId = `ann-${Date.now().toString(36)}-${idx}`;
            const yAnn = new Y.Map<unknown>();
            yAnn.set('id', annId);
            yAnn.set('note', ann.note);
            if (ann.badge) yAnn.set('badge', ann.badge);
            if (ann.target_node_id) yAnn.set('targetNodeId', ann.target_node_id);
            annotationsMap.set(annId, yAnn);

            if (ann.target_node_id) {
              const targetNode = nodesMap.get(ann.target_node_id);
              if (targetNode instanceof Y.Map) {
                targetNode.set(
                  'annotation',
                  ann.badge ? `${ann.badge}: ${ann.note}` : ann.note
                );
              }
            }
          });
        }, origin);

        stepsApplied += 1;
      }
    } finally {
      broadcastAiPresence(null, null);
    }

    await room.persistenceChain;
    const postSeqId = await this.storage.adapter.getRoomLatestSeqId(roomId);
    return { preSeqId, postSeqId, stepsApplied };
  }

  /** Gracefully flushes all rooms, closes peers, unsubscribes Pub/Sub, and destroys `Y.Doc`s. */
  public async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;

    for (const room of this.rooms.values()) {
      if (room.evictionTimer) {
        clearTimeout(room.evictionTimer);
        room.evictionTimer = null;
      }
      for (const peer of room.peers.values()) {
        try {
          peer.socket.close(1001, 'Server shutting down');
        } catch {
          // Ignore close errors on already-closed sockets
        }
      }
      room.peers.clear();
    }

    await this.flushAll();

    for (const room of this.rooms.values()) {
      await this.pubsub.unsubscribeRoom(room.roomId, room.pubsubHandler);
      room.doc.off('update', room.docUpdateHandler);
      room.awareness.off('update', room.awarenessUpdateHandler);
      room.awareness.destroy();
      room.doc.destroy();
    }
    this.rooms.clear();
  }

  private async initializeRoom(roomId: string): Promise<RoomContext> {
    const doc = new Y.Doc({ gc: true });
    const awareness = new awarenessProtocol.Awareness(doc);
    // Remove default server-doc self awareness entry so only real peers appear in states
    awareness.setLocalState(null);

    const hydration = await this.storage.hydrateRoomDoc(roomId, doc);
    const initialJsonBytes = Buffer.byteLength(
      JSON.stringify(materializeYDocToJson(doc)),
      'utf8'
    );

    const room: RoomContext = {
      roomId,
      doc,
      awareness,
      peers: new Map(),
      clientActorDirectory: new Map(),
      persistenceChain: Promise.resolve(),
      cumulativeRawDeltaBytes: hydration.cumulativeRawDeltaBytes,
      latestCompactedBytes: hydration.compactedBytes,
      equivalentJsonHistoryBytes: Math.max(
        initialJsonBytes,
        Math.round(hydration.cumulativeRawDeltaBytes * 3.2)
      ),
      lastActivityMs: Date.now(),
      evictionTimer: null,
      pubsubHandler: (envelope, binaryPayload, propagationLatencyMs) => {
        this.handleRemotePubSubFrame(room, envelope, binaryPayload, propagationLatencyMs);
      },
      docUpdateHandler: (update, origin, _doc, tr) => {
        this.handleRoomDocUpdate(room, update, origin, tr);
      },
      awarenessUpdateHandler: (changes, origin) => {
        this.handleRoomAwarenessUpdate(room, changes, origin);
      },
    };

    doc.on('update', room.docUpdateHandler);
    awareness.on('update', room.awarenessUpdateHandler);
    await this.pubsub.subscribeRoom(roomId, room.pubsubHandler);

    this.rooms.set(roomId, room);
    return room;
  }

  private processIncomingPeerFrame(
    room: RoomContext,
    peer: PeerConnection,
    frame: Uint8Array
  ): void {
    if (frame.byteLength === 0) return;

    const ingressStartMs = performance.now();
    this.recordMessageTick();
    room.lastActivityMs = Date.now();

    try {
      const decoder = decoding.createDecoder(frame);
      const messageType = decoding.readVarUint(decoder);

      switch (messageType) {
        case MESSAGE_SYNC: {
          const responseEncoder = encoding.createEncoder();
          encoding.writeVarUint(responseEncoder, MESSAGE_SYNC);
          // Handles SyncStep1 (writes SyncStep2 into responseEncoder), SyncStep2, and Update
          syncProtocol.readSyncMessage(decoder, responseEncoder, room.doc, peer);

          if (encoding.length(responseEncoder) > 1) {
            this.safeSend(peer.socket, encoding.toUint8Array(responseEncoder));
          }
          break;
        }

        case MESSAGE_AWARENESS: {
          const awarenessUpdate = decoding.readVarUint8Array(decoder);
          awarenessProtocol.applyAwarenessUpdate(room.awareness, awarenessUpdate, peer);
          break;
        }

        case MESSAGE_QUERY_AWARENESS: {
          const clientIds = Array.from(room.awareness.getStates().keys());
          const encoder = encoding.createEncoder();
          encoding.writeVarUint(encoder, MESSAGE_AWARENESS);
          encoding.writeVarUint8Array(
            encoder,
            awarenessProtocol.encodeAwarenessUpdate(room.awareness, clientIds)
          );
          this.safeSend(peer.socket, encoding.toUint8Array(encoder));
          break;
        }

        default: {
          console.warn(
            `[SyncEngine] Ignoring unknown wire message type ${messageType} in room "${room.roomId}"`
          );
          break;
        }
      }

      const elapsedMs = performance.now() - ingressStartMs;
      this.recordLatencySample(elapsedMs);
    } catch (err) {
      console.error(
        `[SyncEngine] Malformed binary frame from peer "${peer.peerId}" in room "${room.roomId}":`,
        err
      );
    }
  }

  private handleRoomDocUpdate(
    room: RoomContext,
    update: Uint8Array,
    origin: unknown,
    tr: Y.Transaction
  ): void {
    if (origin === 'storage-hydration' || origin === 'compaction' || origin === 'time-travel') {
      return;
    }

    const fanoutStartMs = performance.now();
    const isRemotePubSub = origin === 'pubsub-remote';
    const originPeer = this.isPeerConnection(origin) ? origin : null;
    const namedOrigin = this.isNamedActorOrigin(origin) ? origin : null;

    // Build wire frame `[MESSAGE_SYNC, messageYjsUpdate, updateBytes]` once for zero-copy fan-out
    const encoder = encoding.createEncoder();
    encoding.writeVarUint(encoder, MESSAGE_SYNC);
    syncProtocol.writeUpdate(encoder, update);
    const wireFrame = encoding.toUint8Array(encoder);

    for (const peer of room.peers.values()) {
      if (originPeer && peer.peerId === originPeer.peerId) {
        continue;
      }
      this.safeSend(peer.socket, wireFrame);
    }

    this.recordLatencySample(performance.now() - fanoutStartMs);

    if (isRemotePubSub) {
      room.cumulativeRawDeltaBytes += update.byteLength;
      return;
    }

    // Determine actor identity from peer metadata, explicit named actor (e.g. AI-Architect), or system
    const actor = originPeer
      ? originPeer.actor
      : namedOrigin
        ? namedOrigin.actor
        : 'system';
    const actionSummary =
      namedOrigin?.customActionSummary ?? summarizeTransaction(tr, update.byteLength);

    room.cumulativeRawDeltaBytes += update.byteLength;
    room.equivalentJsonHistoryBytes += Buffer.byteLength(
      JSON.stringify({
        actor,
        actionSummary,
        ts: Date.now(),
        patchBytes: update.byteLength * 3,
      }),
      'utf8'
    );

    // 1. Horizontal multi-node fan-out via Redis / Local PubSub
    void this.pubsub.publish(room.roomId, 'sync-update', update, actor).catch((err) => {
      console.error(`[SyncEngine] PubSub publish failed for room "${room.roomId}":`, err);
    });

    // 2. Durable sequential delta persistence + periodic 50-update snapshot compaction
    const updateCopy = new Uint8Array(update);
    room.persistenceChain = room.persistenceChain
      .catch(() => undefined)
      .then(async () => {
        const { snapshotCreated } = await this.storage.recordDeltaAndMaybeCompact({
          roomId: room.roomId,
          binaryUpdate: updateCopy,
          actor,
          actionSummary,
        });
        if (snapshotCreated) {
          room.latestCompactedBytes = snapshotCreated.compacted_bytes;
        }
      })
      .catch((err) => {
        console.error(`[SyncEngine] Storage persistence error in room "${room.roomId}":`, err);
      });
  }

  private handleRoomAwarenessUpdate(
    room: RoomContext,
    { added, updated, removed }: { added: number[]; updated: number[]; removed: number[] },
    origin: unknown
  ): void {
    const changedClients = added.concat(updated, removed);
    if (changedClients.length === 0) return;

    if (this.isPeerConnection(origin)) {
      for (const clientId of added) {
        origin.controlledClientIds.add(clientId);
      }
      for (const clientId of updated) {
        origin.controlledClientIds.add(clientId);
      }
      for (const clientId of removed) {
        origin.controlledClientIds.delete(clientId);
      }

      // Enrich peer's actor name if user metadata is advertised in Yjs awareness state
      const states = room.awareness.getStates();
      for (const clientId of added.concat(updated)) {
        const state = states.get(clientId) as
          | { user?: { name?: unknown; id?: unknown }; actor?: unknown }
          | undefined;
        const candidateName =
          (typeof state?.user?.name === 'string' && state.user.name.trim()) ||
          (typeof state?.actor === 'string' && state.actor.trim()) ||
          (typeof state?.user?.id === 'string' && state.user.id.trim());
        if (candidateName) {
          origin.actor = candidateName;
          room.clientActorDirectory.set(clientId, candidateName);
        }
      }
    }

    const encodedAwareness = awarenessProtocol.encodeAwarenessUpdate(
      room.awareness,
      changedClients
    );

    const encoder = encoding.createEncoder();
    encoding.writeVarUint(encoder, MESSAGE_AWARENESS);
    encoding.writeVarUint8Array(encoder, encodedAwareness);
    const wireFrame = encoding.toUint8Array(encoder);

    const originPeer = this.isPeerConnection(origin) ? origin : null;
    for (const peer of room.peers.values()) {
      if (originPeer && peer.peerId === originPeer.peerId) {
        continue;
      }
      this.safeSend(peer.socket, wireFrame);
    }

    if (origin !== 'pubsub-remote') {
      void this.pubsub
        .publish(room.roomId, 'awareness-update', encodedAwareness, originPeer?.actor)
        .catch((err) => {
          console.error(`[SyncEngine] Awareness PubSub error in "${room.roomId}":`, err);
        });
    }
  }

  private handleRemotePubSubFrame(
    room: RoomContext,
    envelope: PubSubEnvelope,
    binaryPayload: Uint8Array,
    propagationLatencyMs: number
  ): void {
    this.recordMessageTick();
    this.recordLatencySample(propagationLatencyMs);
    room.lastActivityMs = Date.now();

    try {
      if (envelope.kind === 'sync-update') {
        Y.applyUpdate(room.doc, binaryPayload, 'pubsub-remote');
      } else if (envelope.kind === 'awareness-update') {
        awarenessProtocol.applyAwarenessUpdate(room.awareness, binaryPayload, 'pubsub-remote');
      }
    } catch (err) {
      console.error(
        `[SyncEngine] Failed applying remote ${envelope.kind} in room "${room.roomId}":`,
        err
      );
    }
  }

  private disconnectPeer(room: RoomContext, peer: PeerConnection): void {
    if (!room.peers.has(peer.peerId)) return;
    room.peers.delete(peer.peerId);

    if (peer.controlledClientIds.size > 0) {
      awarenessProtocol.removeAwarenessStates(
        room.awareness,
        Array.from(peer.controlledClientIds),
        'peer-disconnect'
      );
      peer.controlledClientIds.clear();
    }

    if (room.peers.size === 0 && this.idleRoomEvictionMs > 0 && !this.closed) {
      room.evictionTimer = setTimeout(() => {
        void this.evictIdleRoom(room.roomId);
      }, this.idleRoomEvictionMs);
      room.evictionTimer.unref?.();
    }
  }

  private async evictIdleRoom(roomId: string): Promise<void> {
    const room = this.rooms.get(roomId);
    if (!room || room.peers.size > 0) return;

    this.rooms.delete(roomId);
    await room.persistenceChain;
    await this.pubsub.unsubscribeRoom(roomId, room.pubsubHandler);
    room.doc.off('update', room.docUpdateHandler);
    room.awareness.off('update', room.awarenessUpdateHandler);
    room.awareness.destroy();
    room.doc.destroy();
  }

  private safeSend(socket: PeerSocket, payload: Uint8Array): void {
    if (socket.readyState !== WS_OPEN) return;
    socket.send(payload, (err) => {
      if (err) {
        console.error('[SyncEngine] Socket send error:', err.message);
      }
    });
  }

  private isPeerConnection(candidate: unknown): candidate is PeerConnection {
    return (
      typeof candidate === 'object' &&
      candidate !== null &&
      'peerId' in candidate &&
      'controlledClientIds' in candidate
    );
  }

  private isNamedActorOrigin(candidate: unknown): candidate is NamedActorOrigin {
    return (
      typeof candidate === 'object' &&
      candidate !== null &&
      '__namedActorOrigin' in candidate &&
      (candidate as NamedActorOrigin).__namedActorOrigin === true
    );
  }

  private recordMessageTick(): void {
    const now = Date.now();
    this.totalMessagesProcessed += 1;
    this.messageTimestampsMs.push(now);
    if (this.messageTimestampsMs.length > 5_000) {
      this.pruneMessageWindow(now);
    }
  }

  private pruneMessageWindow(nowMs: number): void {
    const cutoff = nowMs - METRICS_WINDOW_MS;
    let firstValidIdx = 0;
    while (
      firstValidIdx < this.messageTimestampsMs.length &&
      this.messageTimestampsMs[firstValidIdx]! < cutoff
    ) {
      firstValidIdx += 1;
    }
    if (firstValidIdx > 0) {
      this.messageTimestampsMs.splice(0, firstValidIdx);
    }
  }

  private computeLatencyStats(): { avgMs: number; p95Ms: number } {
    if (this.latencySamplesMs.length === 0) {
      return { avgMs: 0, p95Ms: 0 };
    }
    const sum = this.latencySamplesMs.reduce((acc, v) => acc + v, 0);
    const avgMs = Number((sum / this.latencySamplesMs.length).toFixed(3));

    const sorted = [...this.latencySamplesMs].sort((a, b) => a - b);
    const p95Idx = Math.min(sorted.length - 1, Math.floor(sorted.length * 0.95));
    const p95Ms = Number(sorted[p95Idx]!.toFixed(3));
    return { avgMs, p95Ms };
  }
}
