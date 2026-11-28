/**
 * @module crdt
 * @description Browser-side Yjs CRDT synchronization client for ChronoCanvas.
 *
 * Wires a room-scoped `Y.Doc` containing `nodes` (`Y.Map`) and `edges` (`Y.Map`) to:
 *   1. `y-indexeddb` (`IndexeddbPersistence`) for instant zero-latency offline persistence.
 *   2. Custom binary WebSocket provider (`ws://localhost:4000/ws/:roomId`) speaking
 *      `y-protocols/sync` (Sync Step 1, Sync Step 2, incremental updates) and
 *      `y-protocols/awareness` (live multiplayer cursors & active selection rings).
 *   3. Chaos & Offline Lab instrumentation (Wi-Fi drop simulation with queued offline op
 *      counting, 300ms FIFO network jitter injection, and binary state-vector merge telemetry).
 *   4. Time-Travel historical frame reconstruction, step-level structural diffing, and
 *      append-only forward CRDT revision restoration.
 */

import * as Y from 'yjs';
import * as syncProtocol from 'y-protocols/sync';
import * as awarenessProtocol from 'y-protocols/awareness';
import * as encoding from 'lib0/encoding';
import * as decoding from 'lib0/decoding';
import { IndexeddbPersistence } from 'y-indexeddb';

export type ConnectionStatus = 'SYNCED' | 'OFFLINE_LOCAL' | 'RECONNECTING';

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
    accentHex: '#22d3ee', // cyan-400
  },
  {
    kind: 'Load Balancer',
    defaultLabel: 'Load Balancer',
    defaultSpecs: 'L7 Envoy · Least-Conn · Multi-AZ',
    category: 'Ingress',
    accentHex: '#38bdf8', // sky-400
  },
  {
    kind: 'Microservice',
    defaultLabel: 'Core Microservice',
    defaultSpecs: 'gRPC · 6 Replicas · Node 22',
    category: 'Compute',
    accentHex: '#818cf8', // indigo-400
  },
  {
    kind: 'Redis Cache',
    defaultLabel: 'Redis Cache',
    defaultSpecs: 'Cluster · p99 < 0.8ms · 64GB RAM',
    category: 'Storage',
    accentHex: '#fb7185', // rose-400
  },
  {
    kind: 'PostgreSQL',
    defaultLabel: 'PostgreSQL',
    defaultSpecs: 'Primary + 2 Read Replicas · NVMe',
    category: 'Storage',
    accentHex: '#34d399', // emerald-400
  },
  {
    kind: 'Kafka Queue',
    defaultLabel: 'Kafka Queue',
    defaultSpecs: '24 Partitions · RF=3 · Zstd',
    category: 'Streaming',
    accentHex: '#fbbf24', // amber-400
  },
  {
    kind: 'LLM Worker',
    defaultLabel: 'LLM Worker',
    defaultSpecs: '8x H100 · vLLM · Tensor Parallel',
    category: 'AI',
    accentHex: '#e879f9', // fuchsia-400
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

/**
 * Captured telemetry when reconnecting after a simulated Wi-Fi drop so the UI can
 * animate the binary State-Vector anti-entropy handshake & conflict-free merge.
 */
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

/**
 * Live Chaos & Offline Lab state surfaced to `NetworkSim.tsx`.
 */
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

/**
 * Historical delta frame returned by `GET /api/rooms/:roomId/history`.
 */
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

/**
 * Step-level structural diff between `seqId - 1` and `seqId` for Time-Travel preview highlighting.
 */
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

/** Binary frame channel tags matching `/server/src/syncEngine.ts`. */
const MESSAGE_SYNC = 0;
const MESSAGE_AWARENESS = 1;
const MESSAGE_QUERY_AWARENESS = 3;

const PEER_PALETTE: ReadonlyArray<{ name: string; color: string }> = [
  { name: 'Maya (Principal Arch)', color: '#22d3ee' },
  { name: 'Liam (Staff Infra)', color: '#f472b6' },
  { name: 'Aria (Distributed Sys)', color: '#a78bfa' },
  { name: 'Noah (Platform SRE)', color: '#34d399' },
  { name: 'Zoe (ML Systems)', color: '#fbbf24' },
];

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

/**
 * Extracts `{ nodes, edges }` from any `Y.Doc` (including freshly reconstructed Time-Travel docs).
 */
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

/**
 * Reconstructs exact `{ nodes, edges }` at `targetSeqId` from incremental `HistoryDeltaFrame`s
 * and computes the exact node/edge diff (`added`, `moved/edited`, `deleted`) vs `targetSeqId - 1`.
 */
export function reconstructStepWithDiff(
  frames: readonly HistoryDeltaFrame[],
  targetSeqId: number,
  snapshotInterval = 50
): TimeTravelPreviewState {
  const latestSeqId = frames.length > 0 ? frames[frames.length - 1]!.seq_id : 0;
  const clampedSeq = Math.max(0, Math.min(targetSeqId, latestSeqId));

  const tempDoc = new Y.Doc({ gc: true });
  try {
    let prevSnapshot: { nodes: CanvasNode[]; edges: CanvasEdge[] } = {
      nodes: [],
      edges: [],
    };
    let targetFrame: HistoryDeltaFrame | null = null;

    for (const frame of frames) {
      if (frame.seq_id > clampedSeq) break;
      if (frame.seq_id === clampedSeq) {
        prevSnapshot = extractCanvasSnapshotFromDoc(tempDoc);
        targetFrame = frame;
      }
      const updateBytes = base64ToUint8Array(frame.binary_update_base64);
      Y.applyUpdate(tempDoc, updateBytes, 'time-travel-preview');
    }

    const currSnapshot = extractCanvasSnapshotFromDoc(tempDoc);
    const diff = computeStepDiff(
      clampedSeq === 0 ? currSnapshot : prevSnapshot,
      currSnapshot
    );

    const baseSnapshotSeqId =
      clampedSeq >= snapshotInterval
        ? Math.floor(clampedSeq / snapshotInterval) * snapshotInterval
        : 0;

    return {
      seqId: clampedSeq,
      latestSeqId,
      frame: targetFrame,
      nodes: currSnapshot.nodes,
      edges: currSnapshot.edges,
      diff,
      baseSnapshotSeqId,
      deltasReplayed: clampedSeq - baseSnapshotSeqId,
    };
  } finally {
    tempDoc.destroy();
  }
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

export interface ChronoCanvasSocketProviderOptions {
  roomId: string;
  doc: Y.Doc;
  awareness: awarenessProtocol.Awareness;
  peer: PeerIdentity;
  wsBaseUrl?: string;
  onStatusChange: (status: ConnectionStatus) => void;
  onChaosTelemetryChange?: (telemetry: NetworkChaosTelemetry) => void;
}

/**
 * Custom binary Yjs WebSocket synchronization provider connecting to `ws://localhost:4000/ws/:roomId`.
 * Supports simulated Wi-Fi drops (queuing edits in `y-indexeddb` with live op counts + animated
 * State-Vector merge telemetry on reconnect) and FIFO-ordered 300ms network jitter injection.
 */
export class ChronoCanvasWebSocketProvider {
  private readonly roomId: string;
  private readonly doc: Y.Doc;
  private readonly awareness: awarenessProtocol.Awareness;
  private readonly peer: PeerIdentity;
  private readonly wsBaseUrl: string;
  private readonly onStatusChange: (status: ConnectionStatus) => void;
  private readonly onChaosTelemetryChange?: (telemetry: NetworkChaosTelemetry) => void;

  private ws: WebSocket | null = null;
  private status: ConnectionStatus = 'RECONNECTING';
  private reconnectAttempts = 0;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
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
    // Ignore initial local IndexedDB hydration updates when counting user-authored offline ops
    const isIdbHydration =
      typeof origin === 'object' &&
      origin !== null &&
      origin.constructor?.name === 'IndexeddbPersistence';

    if (!this.ws || this.ws.readyState !== WebSocket.OPEN) {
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
    this.transmitWireFrame(this.ws, encoding.toUint8Array(encoder));
  };

  private readonly handleAwarenessUpdate = (
    { added, updated, removed }: { added: number[]; updated: number[]; removed: number[] },
    origin: unknown
  ): void => {
    if (origin === this || this.destroyed) return;
    if (!this.ws || this.ws.readyState !== WebSocket.OPEN) return;

    const changedClients = added.concat(updated, removed);
    if (changedClients.length === 0) return;

    const encoder = encoding.createEncoder();
    encoding.writeVarUint(encoder, MESSAGE_AWARENESS);
    encoding.writeVarUint8Array(
      encoder,
      awarenessProtocol.encodeAwarenessUpdate(this.awareness, changedClients)
    );
    this.transmitWireFrame(this.ws, encoding.toUint8Array(encoder));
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
    this.closeActiveSocket();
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
    this.onStatusChange = options.onStatusChange;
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

  /**
   * Toggles the "Simulate Wi-Fi Drop" Chaos Lab switch.
   * Cuts the WebSocket connection cleanly while keeping `y-indexeddb` 100% active.
   * On reconnect, initiates binary State-Vector Sync Step 1/2 reconciliation and emits
   * `StateVectorMergeReport` with exact byte/op convergence metrics.
   */
  public setSimulatedOffline(offline: boolean): void {
    if (this.destroyed || this.manualOffline === offline) return;
    this.manualOffline = offline;

    if (offline) {
      this.activeMergeReport = null;
      this.clearReconnectTimer();
      this.clearJitterTimers();
      if (this.ws && this.ws.readyState === WebSocket.OPEN) {
        const encoder = encoding.createEncoder();
        encoding.writeVarUint(encoder, MESSAGE_AWARENESS);
        encoding.writeVarUint8Array(
          encoder,
          awarenessProtocol.encodeAwarenessUpdate(this.awareness, [this.doc.clientID], new Map())
        );
        try {
          this.ws.send(encoding.toUint8Array(encoder));
        } catch {
          // Ignore send failure during simulated drop
        }
      }
      this.closeActiveSocket();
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

  /**
   * Toggles FIFO-ordered 300ms (+/- 65ms) network jitter injection across WebSocket frames
   * to showcase 0ms local optimistic CRDT responsiveness under degraded WAN latency.
   */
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
    if (this.destroyed || this.manualOffline || typeof WebSocket === 'undefined') return;
    if (typeof navigator !== 'undefined' && navigator.onLine === false) {
      this.updateStatus('OFFLINE_LOCAL');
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
      this.scheduleReconnect();
      return;
    }

    socket.binaryType = 'arraybuffer';
    this.ws = socket;

    socket.onopen = () => {
      if (this.destroyed || this.ws !== socket) {
        socket.close();
        return;
      }

      this.reconnectAttempts = 0;

      // Capture reconnect baseline if we queued offline ops while server was unreachable
      if (!this.pendingReconnectSession && this.queuedOfflineOps > 0) {
        this.pendingReconnectSession = {
          queuedOps: this.queuedOfflineOps,
          queuedBytes: this.queuedOfflineBytes,
          stateVectorBytes: Y.encodeStateVector(this.doc).byteLength,
          inboundDiffBytes: 0,
          outboundReplyBytes: 0,
        };
      }

      // 1. Send Sync Step 1 (client state vector)
      const syncEncoder = encoding.createEncoder();
      encoding.writeVarUint(syncEncoder, MESSAGE_SYNC);
      syncProtocol.writeSyncStep1(syncEncoder, this.doc);
      this.transmitWireFrame(socket, encoding.toUint8Array(syncEncoder));

      // 2. Request room awareness snapshot
      const queryAwarenessEncoder = encoding.createEncoder();
      encoding.writeVarUint(queryAwarenessEncoder, MESSAGE_QUERY_AWARENESS);
      this.transmitWireFrame(socket, encoding.toUint8Array(queryAwarenessEncoder));

      // 3. Broadcast our own peer cursor & selection state
      if (this.awareness.getLocalState() !== null) {
        const awarenessEncoder = encoding.createEncoder();
        encoding.writeVarUint(awarenessEncoder, MESSAGE_AWARENESS);
        encoding.writeVarUint8Array(
          awarenessEncoder,
          awarenessProtocol.encodeAwarenessUpdate(this.awareness, [this.doc.clientID])
        );
        this.transmitWireFrame(socket, encoding.toUint8Array(awarenessEncoder));
      }
    };

    socket.onmessage = (event: MessageEvent<ArrayBuffer>) => {
      if (this.destroyed || this.ws !== socket) return;
      const bytes = new Uint8Array(event.data);
      if (bytes.byteLength === 0) return;

      this.receiveWireFrame(socket, bytes);
    };

    socket.onerror = () => {
      // Reconnect handled in `onclose`
    };

    socket.onclose = () => {
      if (this.ws === socket) {
        this.ws = null;
      }
      if (this.destroyed) return;

      const remoteClientIds = Array.from(this.awareness.getStates().keys()).filter(
        (id) => id !== this.doc.clientID
      );
      if (remoteClientIds.length > 0) {
        awarenessProtocol.removeAwarenessStates(this.awareness, remoteClientIds, this);
      }

      if (this.manualOffline || (typeof navigator !== 'undefined' && navigator.onLine === false)) {
        this.updateStatus('OFFLINE_LOCAL');
      } else {
        this.scheduleReconnect();
      }
    };
  }

  public destroy(): void {
    if (this.destroyed) return;
    this.destroyed = true;

    this.clearReconnectTimer();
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
    this.closeActiveSocket();
  }

  private transmitWireFrame(socket: WebSocket, payload: Uint8Array): void {
    if (!this.jitterEnabled) {
      if (socket.readyState === WebSocket.OPEN) {
        socket.send(payload);
      }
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
      if (!this.destroyed && this.ws === socket && socket.readyState === WebSocket.OPEN) {
        socket.send(copy);
      }
      this.emitChaosTelemetry();
    }, delayMs);

    this.jitterTimers.add(timer);
  }

  private receiveWireFrame(socket: WebSocket, bytes: Uint8Array): void {
    if (!this.jitterEnabled) {
      this.processDecodedFrame(socket, bytes);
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
      if (!this.destroyed && this.ws === socket) {
        this.processDecodedFrame(socket, copy);
      }
      this.emitChaosTelemetry();
    }, delayMs);

    this.jitterTimers.add(timer);
  }

  private processDecodedFrame(socket: WebSocket, bytes: Uint8Array): void {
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

        if (encoding.length(replyEncoder) > 1 && socket.readyState === WebSocket.OPEN) {
          const replyPayload = encoding.toUint8Array(replyEncoder);
          if (this.pendingReconnectSession) {
            this.pendingReconnectSession.outboundReplyBytes += replyPayload.byteLength;
          }
          this.transmitWireFrame(socket, replyPayload);
        }

        if (syncMessageType === syncProtocol.messageYjsSyncStep2) {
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
      }
    } catch (err) {
      console.error('[CRDT:WS] Failed decoding binary sync frame:', err);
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

  private scheduleReconnect(): void {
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
      this.connect();
    }, baseDelay + jitter);
  }

  private clearReconnectTimer(): void {
    if (this.reconnectTimer !== null) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
  }

  private clearJitterTimers(): void {
    this.jitterTimers.forEach((timer) => {
      clearTimeout(timer);
    });
    this.jitterTimers.clear();
    this.inFlightFrames = 0;
  }

  private closeActiveSocket(): void {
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
  upsertNode(node: CanvasNode): void;
  moveNode(nodeId: string, x: number, y: number): void;
  updateNodeDetails(nodeId: string, patch: { label?: string; specs?: string }): void;
  deleteNode(nodeId: string): void;
  upsertEdge(edge: CanvasEdge): void;
  deleteEdge(edgeId: string): void;
  applyForwardRevisionRestore(target: { nodes: CanvasNode[]; edges: CanvasEdge[] }): void;
  clearWorkspace(): void;
  seedReferenceArchitecture(): void;
  setLocalCursor(cursor: { x: number; y: number } | null): void;
  setSelectedNode(selectedNodeId: string | null): void;
  destroy(): void;
}

/**
 * Initializes a room-isolated ChronoCanvas CRDT store backed simultaneously by
 * `y-indexeddb` (browser IndexedDB offline persistence) and `ChronoCanvasWebSocketProvider`
 * (`ws://localhost:4000/ws/:roomId`).
 */
export function createChronoCanvasStore(options: {
  roomId: string;
  peerSlot?: string;
  wsBaseUrl?: string;
  onStatusChange: (status: ConnectionStatus) => void;
  onChaosTelemetryChange?: (telemetry: NetworkChaosTelemetry) => void;
  onLocalPersistenceSynced?: () => void;
}): ChronoCanvasStore {
  const peerSlot = options.peerSlot ?? '1';
  const peer = createDefaultPeerIdentity(peerSlot);

  const doc = new Y.Doc({ gc: true });
  const nodesMap = doc.getMap<Y.Map<unknown>>('nodes');
  const edgesMap = doc.getMap<Y.Map<unknown>>('edges');
  const awareness = new awarenessProtocol.Awareness(doc);

  awareness.setLocalState({
    user: peer,
    cursor: null,
    selectedNodeId: null,
  });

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

    /**
     * Restores a historical Time-Travel revision by applying an atomic forward CRDT patch
     * (`git revert`-style forward commit) inside a single `Y.Doc` transaction, preserving
     * full causal history and propagating cleanly to all connected peers.
     */
    applyForwardRevisionRestore(target: { nodes: CanvasNode[]; edges: CanvasEdge[] }): void {
      const targetNodeIds = new Set(target.nodes.map((n) => n.id));
      const targetEdgeIds = new Set(target.edges.map((e) => e.id));

      doc.transact(() => {
        // 1. Tombstone any edges/nodes absent from the target historical revision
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

        // 2. Upsert all nodes and edges from the historical revision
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
      wsProvider.destroy();
      if (indexeddb) {
        void indexeddb.destroy();
      }
      awareness.destroy();
      doc.destroy();
    },
  };
}
