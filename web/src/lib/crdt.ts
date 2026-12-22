/**
 * @module crdt
 * @description Browser-side Yjs CRDT synchronization client for ChronoCanvas.
 *
 * Dual-Transport Local-First Engine:
 *   1. `y-indexeddb` (`IndexeddbPersistence`) for instant zero-latency offline persistence.
 *   2. Primary WebSocket transport (`ws://localhost:4000/ws/:roomId`) speaking
 *      `y-protocols/sync` + `y-protocols/awareness` when `/server` is reachable.
 *   3. Automatic **Serverless Local-Mesh Transport** over `BroadcastChannel('chronocanvas-room')`
 *      when deployed statically (GitHub Pages `NEXT_PUBLIC_SERVERLESS_MODE=true`) or when
 *      `/server` is offline — enabling full Split-Screen dual-peer syncing, Wi-Fi drop
 *      reconciliation, 300ms FIFO jitter, browser-side 50-op snapshot Time-Travel, and
 *      live `AI-Architect` assembly with zero backend cold-starts.
 */

import * as Y from 'yjs';
import * as syncProtocol from 'y-protocols/sync';
import * as awarenessProtocol from 'y-protocols/awareness';
import * as encoding from 'lib0/encoding';
import * as decoding from 'lib0/decoding';
import { IndexeddbPersistence } from 'y-indexeddb';
import type { BrowserAiArchitectPlan } from '@/lib/localAiArchitect';

export type ConnectionStatus = 'SYNCED' | 'OFFLINE_LOCAL' | 'RECONNECTING';
export type SyncTransportMode = 'websocket' | 'local-mesh';

export type ArchitectureComponentKind =
  | 'API Gateway'
  | 'Load Balancer'
  | 'Microservice'
  | 'Redis Cache'
  | 'PostgreSQL'
  | 'Kafka Queue'
  | 'LLM Worker';

export interface ComponentBlueprint {
  kind: ArchitectureComponentKind;
  defaultLabel: string;
  defaultSpecs: string;
  category: 'Ingress' | 'Compute' | 'Storage' | 'Streaming' | 'AI';
  accentHex: string;
}

export const ARCHITECTURE_COMPONENTS: readonly ComponentBlueprint[] = [
  {
    kind: 'API Gateway',
    defaultLabel: 'API Gateway',
    defaultSpecs: '45k req/s · mTLS · OAuth2 JWT',
    category: 'Ingress',
    accentHex: '#22d3ee',
  },
  {
    kind: 'Load Balancer',
    defaultLabel: 'Load Balancer',
    defaultSpecs: 'L7 Envoy · Least-Conn · Multi-AZ',
    category: 'Ingress',
    accentHex: '#38bdf8',
  },
  {
    kind: 'Microservice',
    defaultLabel: 'Core Microservice',
    defaultSpecs: 'gRPC · 6 Replicas · Node 22',
    category: 'Compute',
    accentHex: '#818cf8',
  },
  {
    kind: 'Redis Cache',
    defaultLabel: 'Redis Cache',
    defaultSpecs: 'Cluster · p99 < 0.8ms · 64GB RAM',
    category: 'Storage',
    accentHex: '#fb7185',
  },
  {
    kind: 'PostgreSQL',
    defaultLabel: 'PostgreSQL',
    defaultSpecs: 'Primary + 2 Read Replicas · NVMe',
    category: 'Storage',
    accentHex: '#34d399',
  },
  {
    kind: 'Kafka Queue',
    defaultLabel: 'Kafka Queue',
    defaultSpecs: '24 Partitions · RF=3 · Zstd',
    category: 'Streaming',
    accentHex: '#fbbf24',
  },
  {
    kind: 'LLM Worker',
    defaultLabel: 'LLM Worker',
    defaultSpecs: '8x H100 · vLLM · Tensor Parallel',
    category: 'AI',
    accentHex: '#e879f9',
  },
] as const;

export interface CanvasNode {
  id: string;
  kind: ArchitectureComponentKind;
  label: string;
  specs: string;
  x: number;
  y: number;
  updatedBy?: string;
  annotation?: string;
}

export interface CanvasEdge {
  id: string;
  source: string;
  target: string;
  label: string;
}

export interface PeerIdentity {
  id: string;
  name: string;
  color: string;
  peerSlot: string;
}

export interface RemotePeerState {
  clientId: number;
  user: PeerIdentity;
  cursor: { x: number; y: number } | null;
  selectedNodeId: string | null;
}

export interface StateVectorMergeReport {
  id: string;
  timestamp: number;
  queuedOpsMerged: number;
  outboundDeltaBytes: number;
  inboundDiffBytes: number;
  stateVectorBytes: number;
  convergedNodes: number;
  convergedEdges: number;
}

export interface NetworkChaosTelemetry {
  wifiDropped: boolean;
  jitterEnabled: boolean;
  jitterBaseMs: number;
  queuedOfflineOps: number;
  queuedOfflineBytes: number;
  inFlightFrames: number;
  lastSimulatedDelayMs: number | null;
  mergeReport: StateVectorMergeReport | null;
}

export interface HistoryDeltaFrame {
  seq_id: number;
  timestamp: string;
  actor: string;
  action_summary: string;
  binary_update_base64: string;
}

export interface RoomHistoryResponse {
  roomId: string;
  totalFrames: number;
  latestSeqId: number;
  latestSnapshotSeqId: number;
  snapshotInterval: number;
  frames: HistoryDeltaFrame[];
}

export interface TimeTravelStepDiff {
  addedNodeIds: Set<string>;
  movedOrEditedNodes: Map<
    string,
    {
      moved: boolean;
      edited: boolean;
      prevX: number;
      prevY: number;
      prevLabel: string;
      prevSpecs: string;
    }
  >;
  deletedNodes: CanvasNode[];
  addedEdgeIds: Set<string>;
  deletedEdges: CanvasEdge[];
}

export interface TimeTravelPreviewState {
  seqId: number;
  latestSeqId: number;
  frame: HistoryDeltaFrame | null;
  nodes: CanvasNode[];
  edges: CanvasEdge[];
  diff: TimeTravelStepDiff;
  baseSnapshotSeqId: number;
  deltasReplayed: number;
}

interface MeshBroadcastEnvelope {
  roomId: string;
  senderPeerId: string;
  frame: Uint8Array;
  wantReverseSync?: boolean;
}

interface NamedBrowserOrigin {
  readonly __namedBrowserOrigin: true;
  readonly actor: string;
  readonly summary: string;
}

const MESSAGE_SYNC = 0;
const MESSAGE_AWARENESS = 1;
const MESSAGE_QUERY_AWARENESS = 3;
const BROADCAST_CHANNEL_NAME = 'chronocanvas-room';
const BROWSER_SNAPSHOT_INTERVAL = 50;

const PEER_PALETTE: ReadonlyArray<{ name: string; color: string }> = [
  { name: 'Maya (Principal Arch)', color: '#22d3ee' },
  { name: 'Liam (Staff Infra)', color: '#f472b6' },
  { name: 'Aria (Distributed Sys)', color: '#a78bfa' },
  { name: 'Noah (Platform SRE)', color: '#34d399' },
  { name: 'Zoe (ML Systems)', color: '#fbbf24' },
];

export function isServerlessBuildMode(): boolean {
  if (process.env.NEXT_PUBLIC_SERVERLESS_MODE === 'true') {
    return true;
  }
  if (typeof window !== 'undefined' && window.location.hostname.endsWith('github.io')) {
    return true;
  }
  return false;
}

export function getApiBaseUrl(): string {
  if (process.env.NEXT_PUBLIC_API_URL) {
    return process.env.NEXT_PUBLIC_API_URL.replace(/\/+$/, '');
  }
  const wsUrl = (process.env.NEXT_PUBLIC_WS_URL ?? 'ws://localhost:4000').replace(/\/+$/, '');
  if (wsUrl.startsWith('wss://')) {
    return `https://${wsUrl.slice('wss://'.length)}`;
  }
  if (wsUrl.startsWith('ws://')) {
    return `http://${wsUrl.slice('ws://'.length)}`;
  }
  return 'http://localhost:4000';
}

export function createDefaultPeerIdentity(peerSlot = '1'): PeerIdentity {
  const numericSlot = Math.max(1, Number.parseInt(peerSlot, 10) || 1);
  const preset = PEER_PALETTE[(numericSlot - 1) % PEER_PALETTE.length]!;
  return {
    id: `peer-slot-${peerSlot}`,
    name: `Peer ${peerSlot} · ${preset.name.split(' ')[0]}`,
    color: preset.color,
    peerSlot,
  };
}

function uint8ArrayToBase64(bytes: Uint8Array): string {
  if (typeof window !== 'undefined' && typeof window.btoa === 'function') {
    let binary = '';
    const chunkSize = 0x8000;
    for (let i = 0; i < bytes.length; i += chunkSize) {
      const chunk = bytes.subarray(i, i + chunkSize);
      binary += String.fromCharCode(...Array.from(chunk));
    }
    return window.btoa(binary);
  }
  return Buffer.from(bytes).toString('base64');
}

function base64ToUint8Array(base64: string): Uint8Array {
  if (typeof window !== 'undefined' && typeof window.atob === 'function') {
    const binary = window.atob(base64);
    const bytes = new Uint8Array(binary.length);
    for (let i = 0; i < binary.length; i += 1) {
      bytes[i] = binary.charCodeAt(i);
    }
    return bytes;
  }
  return new Uint8Array(Buffer.from(base64, 'base64'));
}

export function readNodeFromEntry(id: string, entry: unknown): CanvasNode | null {
  if (entry instanceof Y.Map) {
    const kind = (entry.get('kind') as ArchitectureComponentKind | undefined) ?? 'Microservice';
    return {
      id: String(entry.get('id') ?? id),
      kind,
      label: String(entry.get('label') ?? kind),
      specs: String(entry.get('specs') ?? ''),
      x: Number(entry.get('x') ?? 160),
      y: Number(entry.get('y') ?? 160),
      updatedBy: entry.get('updatedBy') ? String(entry.get('updatedBy')) : undefined,
      annotation: entry.get('annotation') ? String(entry.get('annotation')) : undefined,
    };
  }
  if (entry && typeof entry === 'object') {
    const raw = entry as Partial<CanvasNode>;
    const kind = raw.kind ?? 'Microservice';
    return {
      id: String(raw.id ?? id),
      kind,
      label: String(raw.label ?? kind),
      specs: String(raw.specs ?? ''),
      x: Number(raw.x ?? 160),
      y: Number(raw.y ?? 160),
      updatedBy: raw.updatedBy,
      annotation: raw.annotation,
    };
  }
  return null;
}

export function readEdgeFromEntry(id: string, entry: unknown): CanvasEdge | null {
  if (entry instanceof Y.Map) {
    const source = String(entry.get('source') ?? '');
    const target = String(entry.get('target') ?? '');
    if (!source || !target) return null;
    return {
      id: String(entry.get('id') ?? id),
      source,
      target,
      label: String(entry.get('label') ?? 'gRPC'),
    };
  }
  if (entry && typeof entry === 'object') {
    const raw = entry as Partial<CanvasEdge>;
    if (!raw.source || !raw.target) return null;
    return {
      id: String(raw.id ?? id),
      source: String(raw.source),
      target: String(raw.target),
      label: String(raw.label ?? 'gRPC'),
    };
  }
  return null;
}

export function extractCanvasSnapshotFromDoc(doc: Y.Doc): {
  nodes: CanvasNode[];
  edges: CanvasEdge[];
} {
  const nodesMap = doc.getMap('nodes');
  const edgesMap = doc.getMap('edges');

  const nodes: CanvasNode[] = [];
  nodesMap.forEach((entry, id) => {
    const parsed = readNodeFromEntry(id, entry);
    if (parsed) nodes.push(parsed);
  });

  const nodeIds = new Set(nodes.map((n) => n.id));
  const edges: CanvasEdge[] = [];
  edgesMap.forEach((entry, id) => {
    const parsed = readEdgeFromEntry(id, entry);
    if (parsed && nodeIds.has(parsed.source) && nodeIds.has(parsed.target)) {
      edges.push(parsed);
    }
  });

  return { nodes, edges };
}

export function computeStepDiff(
  prev: { nodes: CanvasNode[]; edges: CanvasEdge[] },
  curr: { nodes: CanvasNode[]; edges: CanvasEdge[] }
): TimeTravelStepDiff {
  const prevNodeMap = new Map(prev.nodes.map((n) => [n.id, n]));
  const currNodeMap = new Map(curr.nodes.map((n) => [n.id, n]));

  const addedNodeIds = new Set<string>();
  const movedOrEditedNodes = new Map<
    string,
    {
      moved: boolean;
      edited: boolean;
      prevX: number;
      prevY: number;
      prevLabel: string;
      prevSpecs: string;
    }
  >();
  const deletedNodes: CanvasNode[] = [];

  currNodeMap.forEach((currNode, id) => {
    const prevNode = prevNodeMap.get(id);
    if (!prevNode) {
      addedNodeIds.add(id);
      return;
    }
    const moved = prevNode.x !== currNode.x || prevNode.y !== currNode.y;
    const edited =
      prevNode.label !== currNode.label || prevNode.specs !== currNode.specs;
    if (moved || edited) {
      movedOrEditedNodes.set(id, {
        moved,
        edited,
        prevX: prevNode.x,
        prevY: prevNode.y,
        prevLabel: prevNode.label,
        prevSpecs: prevNode.specs,
      });
    }
  });

  prevNodeMap.forEach((prevNode, id) => {
    if (!currNodeMap.has(id)) {
      deletedNodes.push(prevNode);
    }
  });

  const prevEdgeMap = new Map(prev.edges.map((e) => [e.id, e]));
  const currEdgeMap = new Map(curr.edges.map((e) => [e.id, e]));

  const addedEdgeIds = new Set<string>();
  const deletedEdges: CanvasEdge[] = [];

  currEdgeMap.forEach((_edge, id) => {
    if (!prevEdgeMap.has(id)) {
      addedEdgeIds.add(id);
    }
  });
  prevEdgeMap.forEach((prevEdge, id) => {
    if (!currEdgeMap.has(id)) {
      deletedEdges.push(prevEdge);
    }
  });

  return {
    addedNodeIds,
    movedOrEditedNodes,
    deletedNodes,
    addedEdgeIds,
    deletedEdges,
  };
}

/**
 * Reconstructs exact `{ nodes, edges }` at `targetSeqId` using optional compacted 50-op
 * checkpoints plus incremental `HistoryDeltaFrame`s, and computes step-level diffs vs `targetSeqId - 1`.
 */
export function reconstructStepWithDiff(
  frames: readonly HistoryDeltaFrame[],
  targetSeqId: number,
  snapshotInterval = BROWSER_SNAPSHOT_INTERVAL,
  compactedSnapshots?: ReadonlyMap<number, Uint8Array>
): TimeTravelPreviewState {
  const latestSeqId = frames.length > 0 ? frames[frames.length - 1]!.seq_id : 0;
  const clampedSeq = Math.max(0, Math.min(targetSeqId, latestSeqId));

  const tempDoc = new Y.Doc({ gc: true });
  try {
    let baseSnapshotSeqId = 0;

    // Fast O(K) checkpoint jump when we have a compacted snapshot <= clampedSeq - 1
    if (compactedSnapshots && clampedSeq > 0) {
      let bestSnapSeq = 0;
      compactedSnapshots.forEach((_bytes, snapSeq) => {
        if (snapSeq < clampedSeq && snapSeq > bestSnapSeq) {
          bestSnapSeq = snapSeq;
        }
      });
      if (bestSnapSeq > 0) {
        const snapBytes = compactedSnapshots.get(bestSnapSeq);
        if (snapBytes) {
          Y.applyUpdate(tempDoc, snapBytes, 'time-travel-preview');
          baseSnapshotSeqId = bestSnapSeq;
        }
      }
    }

    let prevSnapshot: { nodes: CanvasNode[]; edges: CanvasEdge[] } = {
      nodes: [],
      edges: [],
    };
    let targetFrame: HistoryDeltaFrame | null = null;
    let deltasReplayed = 0;

    for (const frame of frames) {
      if (frame.seq_id <= baseSnapshotSeqId) continue;
      if (frame.seq_id > clampedSeq) break;
      if (frame.seq_id === clampedSeq) {
        prevSnapshot = extractCanvasSnapshotFromDoc(tempDoc);
        targetFrame = frame;
      }
      const updateBytes = base64ToUint8Array(frame.binary_update_base64);
      Y.applyUpdate(tempDoc, updateBytes, 'time-travel-preview');
      deltasReplayed += 1;
    }

    const currSnapshot = extractCanvasSnapshotFromDoc(tempDoc);
    const diff = computeStepDiff(
      clampedSeq === 0 ? currSnapshot : prevSnapshot,
      currSnapshot
    );

    const reportedBaseSnapshot =
      baseSnapshotSeqId > 0
        ? baseSnapshotSeqId
        : clampedSeq >= snapshotInterval
          ? Math.floor(clampedSeq / snapshotInterval) * snapshotInterval
          : 0;

    return {
      seqId: clampedSeq,
      latestSeqId,
      frame: targetFrame,
      nodes: currSnapshot.nodes,
      edges: currSnapshot.edges,
      diff,
      baseSnapshotSeqId: reportedBaseSnapshot,
      deltasReplayed:
        baseSnapshotSeqId > 0 ? deltasReplayed : clampedSeq - reportedBaseSnapshot,
    };
  } finally {
    tempDoc.destroy();
  }
}

/**
 * Browser-side 50-op compacted snapshot & delta ledger enabling zero-backend
 * Git-like Time-Travel scrubbing on GitHub Pages or during offline sessions.
 */
class BrowserTimelineLedger {
  private readonly roomId: string;
  private readonly frames: HistoryDeltaFrame[] = [];
  private readonly compactedSnapshots = new Map<number, Uint8Array>();
  private latestSnapshotSeqId = 0;

  constructor(roomId: string) {
    this.roomId = roomId;
  }

  public record(update: Uint8Array, actor: string, actionSummary: string): number {
    const seqId = this.frames.length + 1;
    this.frames.push({
      seq_id: seqId,
      timestamp: new Date().toISOString(),
      actor,
      action_summary: actionSummary,
      binary_update_base64: uint8ArrayToBase64(update),
    });

    // Compact a gc:true Y.Doc binary checkpoint every 50 updates (matching server/src/storage.ts)
    if (seqId % BROWSER_SNAPSHOT_INTERVAL === 0) {
      const priorSeq = this.latestSnapshotSeqId;
      const segments: Uint8Array[] = [];
      const priorBytes = priorSeq > 0 ? this.compactedSnapshots.get(priorSeq) : undefined;
      if (priorBytes) segments.push(priorBytes);

      for (let i = priorSeq; i < seqId; i += 1) {
        const f = this.frames[i];
        if (f) segments.push(base64ToUint8Array(f.binary_update_base64));
      }

      const preMerged = segments.length > 0 ? Y.mergeUpdates(segments) : new Uint8Array([0, 0]);
      const gcDoc = new Y.Doc({ gc: true });
      try {
        Y.applyUpdate(gcDoc, preMerged, 'browser-compaction');
        this.compactedSnapshots.set(seqId, Y.encodeStateAsUpdate(gcDoc));
        this.latestSnapshotSeqId = seqId;
      } finally {
        gcDoc.destroy();
      }
    }

    return seqId;
  }

  public getHistory(): RoomHistoryResponse {
    return {
      roomId: this.roomId,
      totalFrames: this.frames.length,
      latestSeqId: this.frames.length,
      latestSnapshotSeqId: this.latestSnapshotSeqId,
      snapshotInterval: BROWSER_SNAPSHOT_INTERVAL,
      frames: [...this.frames],
    };
  }

  public getCompactedSnapshots(): ReadonlyMap<number, Uint8Array> {
    return this.compactedSnapshots;
  }
}

export interface ChronoCanvasSocketProviderOptions {
  roomId: string;
  doc: Y.Doc;
  awareness: awarenessProtocol.Awareness;
  peer: PeerIdentity;
  wsBaseUrl?: string;
  onStatusChange: (status: ConnectionStatus) => void;
  onTransportModeChange?: (mode: SyncTransportMode) => void;
  onChaosTelemetryChange?: (telemetry: NetworkChaosTelemetry) => void;
}

/**
 * Dual-transport binary Yjs synchronization provider:
 *   - Connects to Node WebSocket server (`ws://localhost:4000/ws/:roomId`) when available.
 *   - Automatically runs in Serverless Local-Mesh mode via `BroadcastChannel('chronocanvas-room')`
 *     when deployed as a static export (GitHub Pages) or when the backend server is unreachable.
 *   - Preserves identical Chaos & Offline Lab behavior (Wi-Fi Drop queued op counts, animated
 *     State-Vector diff reconciliation on reconnect, and 300ms FIFO network jitter) in BOTH modes.
 */
export class ChronoCanvasWebSocketProvider {
  private readonly roomId: string;
  private readonly doc: Y.Doc;
  private readonly awareness: awarenessProtocol.Awareness;
  private readonly peer: PeerIdentity;
  private readonly wsBaseUrl: string;
  private readonly serverlessPreferred: boolean;
  private readonly senderPeerId: string;
  private readonly onStatusChange: (status: ConnectionStatus) => void;
  private readonly onTransportModeChange?: (mode: SyncTransportMode) => void;
  private readonly onChaosTelemetryChange?: (telemetry: NetworkChaosTelemetry) => void;

  private ws: WebSocket | null = null;
  private broadcastChannel: BroadcastChannel | null = null;
  private transportMode: SyncTransportMode;
  private status: ConnectionStatus = 'RECONNECTING';
  private reconnectAttempts = 0;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private meshSettleTimer: ReturnType<typeof setTimeout> | null = null;
  private mergeDismissTimer: ReturnType<typeof setTimeout> | null = null;
  private manualOffline = false;
  private destroyed = false;

  // Chaos & Offline Lab instrumentation
  private jitterEnabled = false;
  private jitterBaseMs = 300;
  private outboundEarliestSendAt = 0;
  private inboundEarliestDeliverAt = 0;
  private inFlightFrames = 0;
  private lastSimulatedDelayMs: number | null = null;
  private readonly jitterTimers = new Set<ReturnType<typeof setTimeout>>();

  private queuedOfflineOps = 0;
  private queuedOfflineBytes = 0;
  private pendingReconnectSession: {
    queuedOps: number;
    queuedBytes: number;
    stateVectorBytes: number;
    inboundDiffBytes: number;
    outboundReplyBytes: number;
  } | null = null;
  private activeMergeReport: StateVectorMergeReport | null = null;

  private readonly handleDocUpdate = (update: Uint8Array, origin: unknown): void => {
    if (origin === this || this.destroyed) return;
    const isIdbHydration =
      typeof origin === 'object' &&
      origin !== null &&
      origin.constructor?.name === 'IndexeddbPersistence';

    if (!this.isTransportConnected()) {
      if (!isIdbHydration) {
        this.queuedOfflineOps += 1;
        this.queuedOfflineBytes += update.byteLength;
        this.emitChaosTelemetry();
      }
      return;
    }

    const encoder = encoding.createEncoder();
    encoding.writeVarUint(encoder, MESSAGE_SYNC);
    syncProtocol.writeUpdate(encoder, update);
    this.transmitWireFrame(encoding.toUint8Array(encoder));
  };

  private readonly handleAwarenessUpdate = (
    { added, updated, removed }: { added: number[]; updated: number[]; removed: number[] },
    origin: unknown
  ): void => {
    if (origin === this || this.destroyed) return;
    if (!this.isTransportConnected()) return;

    const changedClients = added.concat(updated, removed);
    if (changedClients.length === 0) return;

    const encoder = encoding.createEncoder();
    encoding.writeVarUint(encoder, MESSAGE_AWARENESS);
    encoding.writeVarUint8Array(
      encoder,
      awarenessProtocol.encodeAwarenessUpdate(this.awareness, changedClients)
    );
    this.transmitWireFrame(encoding.toUint8Array(encoder));
  };

  private readonly handleBrowserOnline = (): void => {
    if (this.destroyed || this.manualOffline) return;
    this.reconnectAttempts = 0;
    this.clearReconnectTimer();
    this.connect();
  };

  private readonly handleBrowserOffline = (): void => {
    if (this.destroyed) return;
    this.clearReconnectTimer();
    this.closeActiveTransports();
    this.updateStatus('OFFLINE_LOCAL');
  };

  private readonly handleBeforeUnload = (): void => {
    awarenessProtocol.removeAwarenessStates(this.awareness, [this.doc.clientID], 'window-unload');
  };

  constructor(options: ChronoCanvasSocketProviderOptions) {
    this.roomId = options.roomId;
    this.doc = options.doc;
    this.awareness = options.awareness;
    this.peer = options.peer;
    this.wsBaseUrl = (
      options.wsBaseUrl ??
      process.env.NEXT_PUBLIC_WS_URL ??
      'ws://localhost:4000'
    ).replace(/\/+$/, '');
    this.serverlessPreferred = isServerlessBuildMode();
    this.transportMode = this.serverlessPreferred ? 'local-mesh' : 'websocket';
    this.senderPeerId = `p-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 8)}`;
    this.onStatusChange = options.onStatusChange;
    this.onTransportModeChange = options.onTransportModeChange;
    this.onChaosTelemetryChange = options.onChaosTelemetryChange;

    this.doc.on('update', this.handleDocUpdate);
    this.awareness.on('update', this.handleAwarenessUpdate);

    if (typeof window !== 'undefined') {
      window.addEventListener('online', this.handleBrowserOnline);
      window.addEventListener('offline', this.handleBrowserOffline);
      window.addEventListener('beforeunload', this.handleBeforeUnload);

      if (window.navigator.onLine === false) {
        this.updateStatus('OFFLINE_LOCAL');
      } else {
        this.connect();
      }
    }
  }

  public getStatus(): ConnectionStatus {
    return this.status;
  }

  public getTransportMode(): SyncTransportMode {
    return this.transportMode;
  }

  public getChaosTelemetry(): NetworkChaosTelemetry {
    return {
      wifiDropped: this.manualOffline,
      jitterEnabled: this.jitterEnabled,
      jitterBaseMs: this.jitterBaseMs,
      queuedOfflineOps: this.queuedOfflineOps,
      queuedOfflineBytes: this.queuedOfflineBytes,
      inFlightFrames: this.inFlightFrames,
      lastSimulatedDelayMs: this.lastSimulatedDelayMs,
      mergeReport: this.activeMergeReport,
    };
  }

  public dismissMergeReport(): void {
    if (!this.activeMergeReport) return;
    this.activeMergeReport = null;
    if (this.mergeDismissTimer) {
      clearTimeout(this.mergeDismissTimer);
      this.mergeDismissTimer = null;
    }
    this.emitChaosTelemetry();
  }

  public setSimulatedOffline(offline: boolean): void {
    if (this.destroyed || this.manualOffline === offline) return;
    this.manualOffline = offline;

    if (offline) {
      this.activeMergeReport = null;
      this.clearReconnectTimer();
      this.clearMeshSettleTimer();
      this.clearJitterTimers();

      if (this.isTransportConnected()) {
        const encoder = encoding.createEncoder();
        encoding.writeVarUint(encoder, MESSAGE_AWARENESS);
        encoding.writeVarUint8Array(
          encoder,
          awarenessProtocol.encodeAwarenessUpdate(this.awareness, [this.doc.clientID], new Map())
        );
        this.sendRawImmediate(encoding.toUint8Array(encoder));
      }

      this.closeActiveTransports();
      this.clearRemoteAwarenessStates();
      this.updateStatus('OFFLINE_LOCAL');
      this.emitChaosTelemetry();
    } else {
      const svBytes = Y.encodeStateVector(this.doc).byteLength;
      this.pendingReconnectSession = {
        queuedOps: this.queuedOfflineOps,
        queuedBytes: this.queuedOfflineBytes,
        stateVectorBytes: svBytes,
        inboundDiffBytes: 0,
        outboundReplyBytes: 0,
      };
      this.reconnectAttempts = 0;
      this.clearReconnectTimer();

      const currentLocal = this.awareness.getLocalState();
      if (currentLocal) {
        this.awareness.setLocalState({ ...currentLocal });
      }
      this.emitChaosTelemetry();
      this.connect();
    }
  }

  public setNetworkJitter(enabled: boolean, baseMs = 300): void {
    this.jitterEnabled = enabled;
    this.jitterBaseMs = baseMs;
    if (!enabled) {
      this.lastSimulatedDelayMs = null;
      this.outboundEarliestSendAt = 0;
      this.inboundEarliestDeliverAt = 0;
    }
    this.emitChaosTelemetry();
  }

  public connect(): void {
    if (this.destroyed || this.manualOffline) return;
    if (typeof navigator !== 'undefined' && navigator.onLine === false) {
      this.updateStatus('OFFLINE_LOCAL');
      return;
    }

    if (this.serverlessPreferred) {
      this.connectLocalMesh();
      return;
    }

    this.connectWebSocket();
  }

  public destroy(): void {
    if (this.destroyed) return;
    this.destroyed = true;

    this.clearReconnectTimer();
    this.clearMeshSettleTimer();
    this.clearJitterTimers();
    if (this.mergeDismissTimer) {
      clearTimeout(this.mergeDismissTimer);
      this.mergeDismissTimer = null;
    }

    this.doc.off('update', this.handleDocUpdate);
    this.awareness.off('update', this.handleAwarenessUpdate);

    if (typeof window !== 'undefined') {
      window.removeEventListener('online', this.handleBrowserOnline);
      window.removeEventListener('offline', this.handleBrowserOffline);
      window.removeEventListener('beforeunload', this.handleBeforeUnload);
    }

    awarenessProtocol.removeAwarenessStates(this.awareness, [this.doc.clientID], 'provider-destroy');
    this.closeActiveTransports();
  }

  private isTransportConnected(): boolean {
    if (this.manualOffline) return false;
    if (this.ws && this.ws.readyState === WebSocket.OPEN) return true;
    if (this.broadcastChannel !== null) return true;
    return false;
  }

  private connectLocalMesh(): void {
    if (this.destroyed || this.manualOffline) return;
    this.closeActiveTransports();
    this.setTransportMode('local-mesh');
    this.updateStatus('RECONNECTING');

    if (typeof BroadcastChannel === 'undefined') {
      this.updateStatus('OFFLINE_LOCAL');
      return;
    }

    const channel = new BroadcastChannel(BROADCAST_CHANNEL_NAME);
    this.broadcastChannel = channel;

    channel.onmessage = (event: MessageEvent<MeshBroadcastEnvelope>) => {
      if (this.destroyed || this.broadcastChannel !== channel || this.manualOffline) return;
      const msg = event.data;
      if (!msg || msg.roomId !== this.roomId || msg.senderPeerId === this.senderPeerId) {
        return;
      }
      const bytes = msg.frame instanceof Uint8Array ? msg.frame : new Uint8Array(msg.frame);
      if (bytes.byteLength === 0) return;
      this.receiveWireFrame(bytes, Boolean(msg.wantReverseSync));
    };

    // Broadcast Sync Step 1 (requesting bidirectional State-Vector exchange from sibling tabs/iframe)
    const syncEncoder = encoding.createEncoder();
    encoding.writeVarUint(syncEncoder, MESSAGE_SYNC);
    syncProtocol.writeSyncStep1(syncEncoder, this.doc);
    this.transmitWireFrame(encoding.toUint8Array(syncEncoder), true);

    const queryAwarenessEncoder = encoding.createEncoder();
    encoding.writeVarUint(queryAwarenessEncoder, MESSAGE_QUERY_AWARENESS);
    this.transmitWireFrame(encoding.toUint8Array(queryAwarenessEncoder));

    if (this.awareness.getLocalState() !== null) {
      const awarenessEncoder = encoding.createEncoder();
      encoding.writeVarUint(awarenessEncoder, MESSAGE_AWARENESS);
      encoding.writeVarUint8Array(
        awarenessEncoder,
        awarenessProtocol.encodeAwarenessUpdate(this.awareness, [this.doc.clientID])
      );
      this.transmitWireFrame(encoding.toUint8Array(awarenessEncoder));
    }

    // If no sibling peer is currently open (single-tab mode), settle cleanly to SYNCED
    this.clearMeshSettleTimer();
    const settleDelay = this.jitterEnabled ? this.jitterBaseMs * 2 + 250 : 280;
    this.meshSettleTimer = setTimeout(() => {
      this.meshSettleTimer = null;
      if (this.destroyed || this.manualOffline || this.broadcastChannel !== channel) return;
      if (this.pendingReconnectSession) {
        this.completeReconnectMergeSession();
      } else {
        this.queuedOfflineOps = 0;
        this.queuedOfflineBytes = 0;
        this.emitChaosTelemetry();
      }
      this.updateStatus('SYNCED');
    }, settleDelay);
  }

  private connectWebSocket(): void {
    if (typeof WebSocket === 'undefined') {
      this.connectLocalMesh();
      return;
    }
    if (
      this.ws &&
      (this.ws.readyState === WebSocket.OPEN || this.ws.readyState === WebSocket.CONNECTING)
    ) {
      return;
    }

    this.clearReconnectTimer();
    this.updateStatus('RECONNECTING');

    const url = `${this.wsBaseUrl}/ws/${encodeURIComponent(this.roomId)}?actor=${encodeURIComponent(
      this.peer.name
    )}`;

    let socket: WebSocket;
    try {
      socket = new WebSocket(url);
    } catch {
      this.connectLocalMesh();
      return;
    }

    socket.binaryType = 'arraybuffer';
    this.ws = socket;
    let openedOnce = false;

    socket.onopen = () => {
      if (this.destroyed || this.ws !== socket) {
        socket.close();
        return;
      }

      openedOnce = true;
      // Close fallback BroadcastChannel if WebSocket server came online
      this.closeBroadcastChannelOnly();
      this.setTransportMode('websocket');
      this.reconnectAttempts = 0;

      if (!this.pendingReconnectSession && this.queuedOfflineOps > 0) {
        this.pendingReconnectSession = {
          queuedOps: this.queuedOfflineOps,
          queuedBytes: this.queuedOfflineBytes,
          stateVectorBytes: Y.encodeStateVector(this.doc).byteLength,
          inboundDiffBytes: 0,
          outboundReplyBytes: 0,
        };
      }

      const syncEncoder = encoding.createEncoder();
      encoding.writeVarUint(syncEncoder, MESSAGE_SYNC);
      syncProtocol.writeSyncStep1(syncEncoder, this.doc);
      this.transmitWireFrame(encoding.toUint8Array(syncEncoder));

      const queryAwarenessEncoder = encoding.createEncoder();
      encoding.writeVarUint(queryAwarenessEncoder, MESSAGE_QUERY_AWARENESS);
      this.transmitWireFrame(encoding.toUint8Array(queryAwarenessEncoder));

      if (this.awareness.getLocalState() !== null) {
        const awarenessEncoder = encoding.createEncoder();
        encoding.writeVarUint(awarenessEncoder, MESSAGE_AWARENESS);
        encoding.writeVarUint8Array(
          awarenessEncoder,
          awarenessProtocol.encodeAwarenessUpdate(this.awareness, [this.doc.clientID])
        );
        this.transmitWireFrame(encoding.toUint8Array(awarenessEncoder));
      }
    };

    socket.onmessage = (event: MessageEvent<ArrayBuffer>) => {
      if (this.destroyed || this.ws !== socket) return;
      const bytes = new Uint8Array(event.data);
      if (bytes.byteLength === 0) return;
      this.receiveWireFrame(bytes, false);
    };

    socket.onerror = () => {
      // Fallback / retry orchestrated in `onclose`
    };

    socket.onclose = () => {
      if (this.ws === socket) {
        this.ws = null;
      }
      if (this.destroyed) return;

      this.clearRemoteAwarenessStates();

      if (this.manualOffline || (typeof navigator !== 'undefined' && navigator.onLine === false)) {
        this.updateStatus('OFFLINE_LOCAL');
        return;
      }

      // If `/server` (:4000) is not running locally, fall back immediately to Serverless Local-Mesh
      // (`BroadcastChannel('chronocanvas-room')`) so Split-Screen Peer Demo still works 100% live!
      if (!openedOnce && typeof BroadcastChannel !== 'undefined') {
        this.connectLocalMesh();
        return;
      }

      this.scheduleWebSocketReconnect();
    };
  }

  private sendRawImmediate(payload: Uint8Array, wantReverseSync = false): void {
    if (this.ws && this.ws.readyState === WebSocket.OPEN) {
      this.ws.send(payload);
      return;
    }
    if (this.broadcastChannel) {
      const env: MeshBroadcastEnvelope = {
        roomId: this.roomId,
        senderPeerId: this.senderPeerId,
        frame: payload,
        wantReverseSync,
      };
      this.broadcastChannel.postMessage(env);
    }
  }

  private transmitWireFrame(payload: Uint8Array, wantReverseSync = false): void {
    if (!this.jitterEnabled) {
      this.sendRawImmediate(payload, wantReverseSync);
      return;
    }

    const now = performance.now();
    const sampleJitter = Math.round(this.jitterBaseMs + (Math.random() * 120 - 60));
    const targetSendAt = Math.max(this.outboundEarliestSendAt + 2, now + sampleJitter);
    this.outboundEarliestSendAt = targetSendAt;
    const delayMs = Math.max(1, Math.round(targetSendAt - now));

    this.inFlightFrames += 1;
    this.lastSimulatedDelayMs = sampleJitter;
    this.emitChaosTelemetry();

    const copy = new Uint8Array(payload);
    const timer = setTimeout(() => {
      this.jitterTimers.delete(timer);
      this.inFlightFrames = Math.max(0, this.inFlightFrames - 1);
      if (!this.destroyed && !this.manualOffline) {
        this.sendRawImmediate(copy, wantReverseSync);
      }
      this.emitChaosTelemetry();
    }, delayMs);

    this.jitterTimers.add(timer);
  }

  private receiveWireFrame(bytes: Uint8Array, wantReverseSync: boolean): void {
    if (!this.jitterEnabled) {
      this.processDecodedFrame(bytes, wantReverseSync);
      return;
    }

    const now = performance.now();
    const sampleJitter = Math.round(this.jitterBaseMs * 0.5 + (Math.random() * 70 - 35));
    const targetDeliverAt = Math.max(this.inboundEarliestDeliverAt + 2, now + sampleJitter);
    this.inboundEarliestDeliverAt = targetDeliverAt;
    const delayMs = Math.max(1, Math.round(targetDeliverAt - now));

    this.inFlightFrames += 1;
    this.emitChaosTelemetry();

    const copy = new Uint8Array(bytes);
    const timer = setTimeout(() => {
      this.jitterTimers.delete(timer);
      this.inFlightFrames = Math.max(0, this.inFlightFrames - 1);
      if (!this.destroyed && !this.manualOffline) {
        this.processDecodedFrame(copy, wantReverseSync);
      }
      this.emitChaosTelemetry();
    }, delayMs);

    this.jitterTimers.add(timer);
  }

  private processDecodedFrame(bytes: Uint8Array, wantReverseSync: boolean): void {
    try {
      const decoder = decoding.createDecoder(bytes);
      const messageType = decoding.readVarUint(decoder);

      if (messageType === MESSAGE_SYNC) {
        const replyEncoder = encoding.createEncoder();
        encoding.writeVarUint(replyEncoder, MESSAGE_SYNC);
        const syncMessageType = syncProtocol.readSyncMessage(
          decoder,
          replyEncoder,
          this.doc,
          this
        );

        if (encoding.length(replyEncoder) > 1 && this.isTransportConnected()) {
          const replyPayload = encoding.toUint8Array(replyEncoder);
          if (this.pendingReconnectSession) {
            this.pendingReconnectSession.outboundReplyBytes += replyPayload.byteLength;
          }
          this.transmitWireFrame(replyPayload, false);
        }

        // In symmetric Local-Mesh mode, respond to a newly joined/reconnected peer's SyncStep1
        // with our own SyncStep1 (wantReverseSync=false) so we also pull their offline edits!
        if (
          syncMessageType === syncProtocol.messageYjsSyncStep1 &&
          wantReverseSync &&
          this.broadcastChannel !== null
        ) {
          const reverseStep1 = encoding.createEncoder();
          encoding.writeVarUint(reverseStep1, MESSAGE_SYNC);
          syncProtocol.writeSyncStep1(reverseStep1, this.doc);
          this.transmitWireFrame(encoding.toUint8Array(reverseStep1), false);
        }

        if (syncMessageType === syncProtocol.messageYjsSyncStep2) {
          this.clearMeshSettleTimer();
          if (this.pendingReconnectSession) {
            this.pendingReconnectSession.inboundDiffBytes += bytes.byteLength;
            this.completeReconnectMergeSession();
          } else {
            this.queuedOfflineOps = 0;
            this.queuedOfflineBytes = 0;
            this.emitChaosTelemetry();
          }
          this.updateStatus('SYNCED');
        }
      } else if (messageType === MESSAGE_AWARENESS) {
        const awarenessUpdate = decoding.readVarUint8Array(decoder);
        awarenessProtocol.applyAwarenessUpdate(this.awareness, awarenessUpdate, this);
      } else if (messageType === MESSAGE_QUERY_AWARENESS && this.isTransportConnected()) {
        if (this.awareness.getLocalState() !== null) {
          const awarenessEncoder = encoding.createEncoder();
          encoding.writeVarUint(awarenessEncoder, MESSAGE_AWARENESS);
          encoding.writeVarUint8Array(
            awarenessEncoder,
            awarenessProtocol.encodeAwarenessUpdate(this.awareness, [this.doc.clientID])
          );
          this.transmitWireFrame(encoding.toUint8Array(awarenessEncoder));
        }
      }
    } catch (err) {
      console.error('[CRDT] Failed decoding binary sync frame:', err);
    }
  }

  private completeReconnectMergeSession(): void {
    const session = this.pendingReconnectSession;
    this.pendingReconnectSession = null;
    this.queuedOfflineOps = 0;
    this.queuedOfflineBytes = 0;

    if (!session) return;

    const converged = extractCanvasSnapshotFromDoc(this.doc);
    this.activeMergeReport = {
      id: `merge-${Date.now()}`,
      timestamp: Date.now(),
      queuedOpsMerged: session.queuedOps,
      outboundDeltaBytes: Math.max(session.queuedBytes, session.outboundReplyBytes),
      inboundDiffBytes: session.inboundDiffBytes,
      stateVectorBytes: session.stateVectorBytes,
      convergedNodes: converged.nodes.length,
      convergedEdges: converged.edges.length,
    };

    if (this.mergeDismissTimer) {
      clearTimeout(this.mergeDismissTimer);
    }
    this.mergeDismissTimer = setTimeout(() => {
      this.activeMergeReport = null;
      this.mergeDismissTimer = null;
      this.emitChaosTelemetry();
    }, 5_500);

    this.emitChaosTelemetry();
  }

  private scheduleWebSocketReconnect(): void {
    if (this.destroyed || this.manualOffline) {
      this.updateStatus('OFFLINE_LOCAL');
      return;
    }

    this.reconnectAttempts += 1;
    this.updateStatus(this.reconnectAttempts >= 2 ? 'OFFLINE_LOCAL' : 'RECONNECTING');

    const baseDelay = Math.min(800 * Math.pow(1.7, this.reconnectAttempts - 1), 6_000);
    const jitter = Math.floor(Math.random() * 250);
    this.clearReconnectTimer();

    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      this.connectWebSocket();
    }, baseDelay + jitter);
  }

  private clearReconnectTimer(): void {
    if (this.reconnectTimer !== null) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
  }

  private clearMeshSettleTimer(): void {
    if (this.meshSettleTimer !== null) {
      clearTimeout(this.meshSettleTimer);
      this.meshSettleTimer = null;
    }
  }

  private clearJitterTimers(): void {
    this.jitterTimers.forEach((timer) => {
      clearTimeout(timer);
    });
    this.jitterTimers.clear();
    this.inFlightFrames = 0;
  }

  private clearRemoteAwarenessStates(): void {
    const remoteClientIds = Array.from(this.awareness.getStates().keys()).filter(
      (id) => id !== this.doc.clientID
    );
    if (remoteClientIds.length > 0) {
      awarenessProtocol.removeAwarenessStates(this.awareness, remoteClientIds, this);
    }
  }

  private closeBroadcastChannelOnly(): void {
    if (!this.broadcastChannel) return;
    const ch = this.broadcastChannel;
    this.broadcastChannel = null;
    ch.onmessage = null;
    try {
      ch.close();
    } catch {
      // Ignore close error
    }
  }

  private closeActiveTransports(): void {
    this.closeBroadcastChannelOnly();
    if (!this.ws) return;
    const sock = this.ws;
    this.ws = null;
    sock.onopen = null;
    sock.onmessage = null;
    sock.onerror = null;
    sock.onclose = null;
    try {
      sock.close();
    } catch {
      // Ignore socket close error
    }
  }

  private updateStatus(next: ConnectionStatus): void {
    if (this.status === next) return;
    this.status = next;
    this.onStatusChange(next);
  }

  private setTransportMode(mode: SyncTransportMode): void {
    if (this.transportMode === mode) return;
    this.transportMode = mode;
    this.onTransportModeChange?.(mode);
  }

  private emitChaosTelemetry(): void {
    this.onChaosTelemetryChange?.(this.getChaosTelemetry());
  }
}

export interface ChronoCanvasStore {
  readonly roomId: string;
  readonly doc: Y.Doc;
  readonly nodesMap: Y.Map<Y.Map<unknown>>;
  readonly edgesMap: Y.Map<Y.Map<unknown>>;
  readonly awareness: awarenessProtocol.Awareness;
  readonly peer: PeerIdentity;
  readonly wsProvider: ChronoCanvasWebSocketProvider;
  readonly indexeddb: IndexeddbPersistence | null;
  getSnapshot(): { nodes: CanvasNode[]; edges: CanvasEdge[] };
  getRemotePeers(): RemotePeerState[];
  getLocalHistory(): RoomHistoryResponse;
  getLocalCompactedSnapshots(): ReadonlyMap<number, Uint8Array>;
  upsertNode(node: CanvasNode): void;
  moveNode(nodeId: string, x: number, y: number): void;
  updateNodeDetails(nodeId: string, patch: { label?: string; specs?: string }): void;
  deleteNode(nodeId: string): void;
  upsertEdge(edge: CanvasEdge): void;
  deleteEdge(edgeId: string): void;
  applyForwardRevisionRestore(target: { nodes: CanvasNode[]; edges: CanvasEdge[] }): void;
  applyAiArchitectPlanLive(
    plan: BrowserAiArchitectPlan,
    options?: { stepDelayMs?: number }
  ): Promise<{ preSeqId: number; postSeqId: number; stepsApplied: number }>;
  clearWorkspace(): void;
  seedReferenceArchitecture(): void;
  setLocalCursor(cursor: { x: number; y: number } | null): void;
  setSelectedNode(selectedNodeId: string | null): void;
  destroy(): void;
}

function isNamedBrowserOrigin(origin: unknown): origin is NamedBrowserOrigin {
  return (
    typeof origin === 'object' &&
    origin !== null &&
    '__namedBrowserOrigin' in origin &&
    (origin as NamedBrowserOrigin).__namedBrowserOrigin === true
  );
}

function describeBrowserTransaction(origin: unknown, tr: Y.Transaction, bytes: number): {
  actor: string;
  summary: string;
} {
  if (isNamedBrowserOrigin(origin)) {
    return { actor: origin.actor, summary: origin.summary };
  }
  if (origin === 'seed-topology') {
    return { actor: 'local', summary: `Seeded reference topology (${bytes}B)` };
  }
  if (origin === 'time-travel-restore') {
    return { actor: 'local', summary: `Restored revision via forward CRDT patch (${bytes}B)` };
  }
  if (origin === 'local-drag') {
    return { actor: 'local', summary: `Moved architecture component (${bytes}B)` };
  }
  if (origin === 'local-edit') {
    return { actor: 'local', summary: `Edited component specs inline (${bytes}B)` };
  }
  if (origin === 'local-delete') {
    return { actor: 'local', summary: `Deleted component tombstone (${bytes}B)` };
  }
  if (origin === 'local-edge') {
    return { actor: 'local', summary: `Connected directed protocol edge (${bytes}B)` };
  }
  if (origin === 'local-edge-delete') {
    return { actor: 'local', summary: `Removed edge (${bytes}B)` };
  }
  if (origin === 'local-clear') {
    return { actor: 'local', summary: `Cleared workspace canvas (${bytes}B)` };
  }
  if (tr.deleteSet.clients.size > 0 && tr.changed.size === 0) {
    return { actor: 'remote', summary: `Deleted element (${bytes}B)` };
  }
  return { actor: origin === 'local-ui' ? 'local' : 'remote', summary: `Updated canvas (${bytes}B)` };
}

export function createChronoCanvasStore(options: {
  roomId: string;
  peerSlot?: string;
  wsBaseUrl?: string;
  onStatusChange: (status: ConnectionStatus) => void;
  onTransportModeChange?: (mode: SyncTransportMode) => void;
  onChaosTelemetryChange?: (telemetry: NetworkChaosTelemetry) => void;
  onLocalPersistenceSynced?: () => void;
}): ChronoCanvasStore {
  const peerSlot = options.peerSlot ?? '1';
  const peer = createDefaultPeerIdentity(peerSlot);

  const doc = new Y.Doc({ gc: true });
  const nodesMap = doc.getMap<Y.Map<unknown>>('nodes');
  const edgesMap = doc.getMap<Y.Map<unknown>>('edges');
  const awareness = new awarenessProtocol.Awareness(doc);
  const timelineLedger = new BrowserTimelineLedger(options.roomId);

  awareness.setLocalState({
    user: peer,
    cursor: null,
    selectedNodeId: null,
  });

  // Track every live CRDT update in the browser-side 50-op snapshot timeline ledger
  const handleTimelineUpdate = (update: Uint8Array, origin: unknown, _d: Y.Doc, tr: Y.Transaction): void => {
    const isIdb =
      typeof origin === 'object' &&
      origin !== null &&
      origin.constructor?.name === 'IndexeddbPersistence';
    if (isIdb) {
      // Record persisted IndexedDB bootstrap as seq 1 only if ledger is empty & update has content
      if (timelineLedger.getHistory().latestSeqId === 0 && update.byteLength > 2) {
        timelineLedger.record(update, peer.name, `Hydrated IndexedDB snapshot (${update.byteLength}B)`);
      }
      return;
    }

    const meta = describeBrowserTransaction(origin, tr, update.byteLength);
    const resolvedActor =
      meta.actor === 'local'
        ? peer.name
        : meta.actor === 'remote'
          ? 'Mesh Peer'
          : meta.actor;
    timelineLedger.record(new Uint8Array(update), resolvedActor, meta.summary);
  };
  doc.on('update', handleTimelineUpdate);

  let indexeddb: IndexeddbPersistence | null = null;
  if (typeof window !== 'undefined' && typeof window.indexedDB !== 'undefined') {
    const idbKey = `chronocanvas:v1:${options.roomId}:peer-${peerSlot}`;
    indexeddb = new IndexeddbPersistence(idbKey, doc);
    indexeddb.once('synced', () => {
      options.onLocalPersistenceSynced?.();
    });
  }

  const wsProvider = new ChronoCanvasWebSocketProvider({
    roomId: options.roomId,
    doc,
    awareness,
    peer,
    wsBaseUrl: options.wsBaseUrl,
    onStatusChange: options.onStatusChange,
    onTransportModeChange: options.onTransportModeChange,
    onChaosTelemetryChange: options.onChaosTelemetryChange,
  });

  return {
    roomId: options.roomId,
    doc,
    nodesMap,
    edgesMap,
    awareness,
    peer,
    wsProvider,
    indexeddb,

    getSnapshot(): { nodes: CanvasNode[]; edges: CanvasEdge[] } {
      return extractCanvasSnapshotFromDoc(doc);
    },

    getRemotePeers(): RemotePeerState[] {
      const peers: RemotePeerState[] = [];
      awareness.getStates().forEach((rawState, clientId) => {
        if (clientId === doc.clientID || !rawState) return;
        const st = rawState as {
          user?: Partial<PeerIdentity>;
          cursor?: { x?: unknown; y?: unknown } | null;
          selectedNodeId?: unknown;
        };
        if (!st.user || typeof st.user.name !== 'string') return;

        const hasValidCursor =
          st.cursor !== null &&
          st.cursor !== undefined &&
          typeof st.cursor.x === 'number' &&
          typeof st.cursor.y === 'number';

        peers.push({
          clientId,
          user: {
            id: String(st.user.id ?? `client-${clientId}`),
            name: st.user.name,
            color: String(st.user.color ?? '#38bdf8'),
            peerSlot: String(st.user.peerSlot ?? 'remote'),
          },
          cursor: hasValidCursor
            ? { x: Number(st.cursor!.x), y: Number(st.cursor!.y) }
            : null,
          selectedNodeId:
            typeof st.selectedNodeId === 'string' ? st.selectedNodeId : null,
        });
      });
      return peers;
    },

    getLocalHistory(): RoomHistoryResponse {
      return timelineLedger.getHistory();
    },

    getLocalCompactedSnapshots(): ReadonlyMap<number, Uint8Array> {
      return timelineLedger.getCompactedSnapshots();
    },

    upsertNode(node: CanvasNode): void {
      doc.transact(() => {
        let yNode = nodesMap.get(node.id);
        if (!(yNode instanceof Y.Map)) {
          yNode = new Y.Map<unknown>();
          nodesMap.set(node.id, yNode);
        }
        yNode.set('id', node.id);
        yNode.set('kind', node.kind);
        yNode.set('label', node.label);
        yNode.set('specs', node.specs);
        yNode.set('x', Math.round(node.x));
        yNode.set('y', Math.round(node.y));
        yNode.set('updatedBy', peer.name);
        if (node.annotation) {
          yNode.set('annotation', node.annotation);
        }
      }, 'local-ui');
    },

    moveNode(nodeId: string, x: number, y: number): void {
      const existing = nodesMap.get(nodeId);
      if (!existing) return;

      doc.transact(() => {
        if (existing instanceof Y.Map) {
          existing.set('x', Math.round(x));
          existing.set('y', Math.round(y));
          existing.set('updatedBy', peer.name);
        } else {
          const parsed = readNodeFromEntry(nodeId, existing);
          if (parsed) {
            const upgraded = new Y.Map<unknown>();
            upgraded.set('id', parsed.id);
            upgraded.set('kind', parsed.kind);
            upgraded.set('label', parsed.label);
            upgraded.set('specs', parsed.specs);
            upgraded.set('x', Math.round(x));
            upgraded.set('y', Math.round(y));
            upgraded.set('updatedBy', peer.name);
            nodesMap.set(nodeId, upgraded);
          }
        }
      }, 'local-drag');
    },

    updateNodeDetails(nodeId: string, patch: { label?: string; specs?: string }): void {
      const existing = nodesMap.get(nodeId);
      if (!existing) return;

      doc.transact(() => {
        if (existing instanceof Y.Map) {
          if (patch.label !== undefined) existing.set('label', patch.label);
          if (patch.specs !== undefined) existing.set('specs', patch.specs);
          existing.set('updatedBy', peer.name);
        }
      }, 'local-edit');
    },

    deleteNode(nodeId: string): void {
      doc.transact(() => {
        nodesMap.delete(nodeId);
        const orphanEdgeIds: string[] = [];
        edgesMap.forEach((entry, edgeId) => {
          const parsed = readEdgeFromEntry(edgeId, entry);
          if (parsed && (parsed.source === nodeId || parsed.target === nodeId)) {
            orphanEdgeIds.push(edgeId);
          }
        });
        for (const edgeId of orphanEdgeIds) {
          edgesMap.delete(edgeId);
        }
      }, 'local-delete');
    },

    upsertEdge(edge: CanvasEdge): void {
      if (edge.source === edge.target) return;
      doc.transact(() => {
        let yEdge = edgesMap.get(edge.id);
        if (!(yEdge instanceof Y.Map)) {
          yEdge = new Y.Map<unknown>();
          edgesMap.set(edge.id, yEdge);
        }
        yEdge.set('id', edge.id);
        yEdge.set('source', edge.source);
        yEdge.set('target', edge.target);
        yEdge.set('label', edge.label);
      }, 'local-edge');
    },

    deleteEdge(edgeId: string): void {
      doc.transact(() => {
        edgesMap.delete(edgeId);
      }, 'local-edge-delete');
    },

    applyForwardRevisionRestore(target: { nodes: CanvasNode[]; edges: CanvasEdge[] }): void {
      const targetNodeIds = new Set(target.nodes.map((n) => n.id));
      const targetEdgeIds = new Set(target.edges.map((e) => e.id));

      doc.transact(() => {
        for (const existingEdgeId of Array.from(edgesMap.keys())) {
          if (!targetEdgeIds.has(existingEdgeId)) {
            edgesMap.delete(existingEdgeId);
          }
        }
        for (const existingNodeId of Array.from(nodesMap.keys())) {
          if (!targetNodeIds.has(existingNodeId)) {
            nodesMap.delete(existingNodeId);
          }
        }

        for (const node of target.nodes) {
          let yNode = nodesMap.get(node.id);
          if (!(yNode instanceof Y.Map)) {
            yNode = new Y.Map<unknown>();
            nodesMap.set(node.id, yNode);
          }
          yNode.set('id', node.id);
          yNode.set('kind', node.kind);
          yNode.set('label', node.label);
          yNode.set('specs', node.specs);
          yNode.set('x', Math.round(node.x));
          yNode.set('y', Math.round(node.y));
          yNode.set('updatedBy', `${peer.name} (Restored)`);
          if (node.annotation) {
            yNode.set('annotation', node.annotation);
          } else {
            yNode.delete('annotation');
          }
        }

        for (const edge of target.edges) {
          let yEdge = edgesMap.get(edge.id);
          if (!(yEdge instanceof Y.Map)) {
            yEdge = new Y.Map<unknown>();
            edgesMap.set(edge.id, yEdge);
          }
          yEdge.set('id', edge.id);
          yEdge.set('source', edge.source);
          yEdge.set('target', edge.target);
          yEdge.set('label', edge.label);
        }
      }, 'time-travel-restore');
    },

    /**
     * Streams a browser-synthesized `AI-Architect` plan directly into the `Y.Doc`
     * node-by-node so both Split-Screen peers watch live assembly & Time-Travel captures every step.
     */
    async applyAiArchitectPlanLive(
      plan: BrowserAiArchitectPlan,
      opts?: { stepDelayMs?: number }
    ): Promise<{ preSeqId: number; postSeqId: number; stepsApplied: number }> {
      const preSeqId = timelineLedger.getHistory().latestSeqId;
      const stepDelayMs = opts?.stepDelayMs ?? 90;
      const aiClientId = 900_001;
      let stepsApplied = 0;

      const broadcastAiCursor = (
        cursor: { x: number; y: number } | null,
        selectedNodeId: string | null
      ): void => {
        if (cursor === null && selectedNodeId === null) {
          awarenessProtocol.removeAwarenessStates(awareness, [aiClientId], 'ai-architect');
          return;
        }
        const states = awareness.getStates();
        const prevClock = awareness.meta.get(aiClientId)?.clock ?? 0;
        states.set(aiClientId, {
          user: {
            id: 'ai-architect-agent',
            name: 'AI-Architect',
            color: '#c084fc',
            peerSlot: 'ai',
          },
          cursor,
          selectedNodeId,
        });
        awareness.meta.set(aiClientId, { clock: prevClock + 1, lastUpdated: Date.now() });
        awareness.emit('update', [
          {
            added: prevClock === 0 ? [aiClientId] : [],
            updated: prevClock > 0 ? [aiClientId] : [],
            removed: [],
          },
          'ai-architect',
        ]);
      };

      try {
        for (const nodeOp of plan.add_nodes) {
          broadcastAiCursor({ x: nodeOp.x + 110, y: nodeOp.y + 48 }, nodeOp.id);
          const origin: NamedBrowserOrigin = {
            __namedBrowserOrigin: true,
            actor: 'AI-Architect',
            summary: `Added ${nodeOp.kind} "${nodeOp.label}"`,
          };
          doc.transact(() => {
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

        for (const edgeOp of plan.add_edges) {
          const targetNode = nodesMap.get(edgeOp.target);
          const tx = targetNode instanceof Y.Map ? Number(targetNode.get('x') ?? 200) : 200;
          const ty = targetNode instanceof Y.Map ? Number(targetNode.get('y') ?? 200) : 200;
          broadcastAiCursor({ x: tx + 20, y: ty + 54 }, edgeOp.target);
          const origin: NamedBrowserOrigin = {
            __namedBrowserOrigin: true,
            actor: 'AI-Architect',
            summary: `Wired edge (${edgeOp.label})`,
          };
          doc.transact(() => {
            const yEdge = new Y.Map<unknown>();
            yEdge.set('id', edgeOp.id);
            yEdge.set('source', edgeOp.source);
            yEdge.set('target', edgeOp.target);
            yEdge.set('label', edgeOp.label);
            edgesMap.set(edgeOp.id, yEdge);
          }, origin);
          stepsApplied += 1;
          if (stepDelayMs > 0) {
            await new Promise((r) => setTimeout(r, Math.max(25, Math.round(stepDelayMs * 0.55))));
          }
        }

        if (plan.annotate.length > 0) {
          const origin: NamedBrowserOrigin = {
            __namedBrowserOrigin: true,
            actor: 'AI-Architect',
            summary: `Annotated architecture (${plan.annotate.length} design notes)`,
          };
          doc.transact(() => {
            for (const ann of plan.annotate) {
              if (!ann.target_node_id) continue;
              const targetNode = nodesMap.get(ann.target_node_id);
              if (targetNode instanceof Y.Map) {
                targetNode.set(
                  'annotation',
                  ann.badge ? `${ann.badge}: ${ann.note}` : ann.note
                );
              }
            }
          }, origin);
          stepsApplied += 1;
        }
      } finally {
        broadcastAiCursor(null, null);
      }

      const postSeqId = timelineLedger.getHistory().latestSeqId;
      return { preSeqId, postSeqId, stepsApplied };
    },

    clearWorkspace(): void {
      doc.transact(() => {
        for (const key of Array.from(edgesMap.keys())) {
          edgesMap.delete(key);
        }
        for (const key of Array.from(nodesMap.keys())) {
          nodesMap.delete(key);
        }
      }, 'local-clear');
    },

    seedReferenceArchitecture(): void {
      const seedNodes: CanvasNode[] = [
        {
          id: 'arch-api-gw',
          kind: 'API Gateway',
          label: 'Edge API Gateway',
          specs: '45k req/s · mTLS · Rate Limit',
          x: 70,
          y: 210,
        },
        {
          id: 'arch-lb',
          kind: 'Load Balancer',
          label: 'Envoy L7 Mesh',
          specs: 'Least-Conn · Circuit Breaker',
          x: 350,
          y: 210,
        },
        {
          id: 'arch-svc',
          kind: 'Microservice',
          label: 'Orchestrator Service',
          specs: 'gRPC · 8 Replicas · Node 22',
          x: 640,
          y: 210,
        },
        {
          id: 'arch-redis',
          kind: 'Redis Cache',
          label: 'Session & Feature Cache',
          specs: 'Cluster · p99 0.4ms · 64GB',
          x: 640,
          y: 45,
        },
        {
          id: 'arch-pg',
          kind: 'PostgreSQL',
          label: 'State Ledger Primary',
          specs: 'Primary + 2 Read · NVMe WAL',
          x: 640,
          y: 380,
        },
        {
          id: 'arch-kafka',
          kind: 'Kafka Queue',
          label: 'Inference Event Bus',
          specs: '24 Partitions · RF=3 · Zstd',
          x: 940,
          y: 210,
        },
        {
          id: 'arch-llm',
          kind: 'LLM Worker',
          label: 'Reasoning GPU Pool',
          specs: '8x H100 · vLLM · Speculative',
          x: 1220,
          y: 210,
        },
      ];

      const seedEdges: CanvasEdge[] = [
        { id: 'edge-gw-lb', source: 'arch-api-gw', target: 'arch-lb', label: 'HTTPS/3' },
        { id: 'edge-lb-svc', source: 'arch-lb', target: 'arch-svc', label: 'gRPC' },
        { id: 'edge-svc-redis', source: 'arch-svc', target: 'arch-redis', label: 'RESP3' },
        { id: 'edge-svc-pg', source: 'arch-svc', target: 'arch-pg', label: 'SQL/TLS' },
        { id: 'edge-svc-kafka', source: 'arch-svc', target: 'arch-kafka', label: 'Protobuf' },
        { id: 'edge-kafka-llm', source: 'arch-kafka', target: 'arch-llm', label: 'Stream' },
      ];

      doc.transact(() => {
        for (const n of seedNodes) {
          let yNode = nodesMap.get(n.id);
          if (!(yNode instanceof Y.Map)) {
            yNode = new Y.Map<unknown>();
            nodesMap.set(n.id, yNode);
          }
          yNode.set('id', n.id);
          yNode.set('kind', n.kind);
          yNode.set('label', n.label);
          yNode.set('specs', n.specs);
          yNode.set('x', n.x);
          yNode.set('y', n.y);
          yNode.set('updatedBy', peer.name);
        }
        for (const e of seedEdges) {
          let yEdge = edgesMap.get(e.id);
          if (!(yEdge instanceof Y.Map)) {
            yEdge = new Y.Map<unknown>();
            edgesMap.set(e.id, yEdge);
          }
          yEdge.set('id', e.id);
          yEdge.set('source', e.source);
          yEdge.set('target', e.target);
          yEdge.set('label', e.label);
        }
      }, 'seed-topology');
    },

    setLocalCursor(cursor: { x: number; y: number } | null): void {
      const prev = awareness.getLocalState() ?? {};
      awareness.setLocalState({
        ...prev,
        user: peer,
        cursor: cursor ? { x: Math.round(cursor.x), y: Math.round(cursor.y) } : null,
      });
    },

    setSelectedNode(selectedNodeId: string | null): void {
      const prev = awareness.getLocalState() ?? {};
      if (prev.selectedNodeId === selectedNodeId) return;
      awareness.setLocalState({
        ...prev,
        user: peer,
        selectedNodeId,
      });
    },

    destroy(): void {
      doc.off('update', handleTimelineUpdate);
      wsProvider.destroy();
      if (indexeddb) {
        void indexeddb.destroy();
      }
      awareness.destroy();
      doc.destroy();
    },
  };
}
