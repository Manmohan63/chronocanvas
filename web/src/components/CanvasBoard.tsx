'use client';

import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import {
  Activity,
  Bot,
  Columns2,
  Cpu,
  Database,
  Eraser,
  Eye,
  Link2,
  Maximize2,
  MousePointer2,
  Network,
  Pencil,
  Plus,
  RefreshCw,
  RotateCcw,
  ShieldCheck,
  Sparkles,
  Trash2,
  Wifi,
  WifiOff,
  Workflow,
  X,
  Zap,
  ZoomIn,
  ZoomOut,
} from 'lucide-react';

import {
  ARCHITECTURE_COMPONENTS,
  createChronoCanvasStore,
  type ArchitectureComponentKind,
  type CanvasEdge,
  type CanvasNode,
  type ChronoCanvasStore,
  type ConnectionStatus,
  type NetworkChaosTelemetry,
  type PeerIdentity,
  type RemotePeerState,
  type SyncTransportMode,
  type TimeTravelPreviewState,
} from '@/lib/crdt';
import NetworkSim from '@/components/NetworkSim';
import TimeTravelBar from '@/components/TimeTravelBar';
import AiArchitect from '@/components/AiArchitect';

const NODE_WIDTH = 240;
const NODE_HEIGHT = 108;
const EDGE_PROTOCOLS = ['gRPC', 'HTTPS/3', 'SQL/TLS', 'RESP3', 'Kafka', 'WebSocket'] as const;

const INITIAL_CHAOS_TELEMETRY: NetworkChaosTelemetry = {
  wifiDropped: false,
  jitterEnabled: false,
  jitterBaseMs: 300,
  queuedOfflineOps: 0,
  queuedOfflineBytes: 0,
  inFlightFrames: 0,
  lastSimulatedDelayMs: null,
  mergeReport: null,
};

export interface CanvasBoardProps {
  roomId?: string;
  peerSlot?: string;
  isEmbeddedSplitChild?: boolean;
  splitScreenActive?: boolean;
  onToggleSplitScreen?: () => void;
}

function getComponentTheme(kind: ArchitectureComponentKind): {
  Icon: React.ComponentType<{ className?: string }>;
  accentHex: string;
  badgeBg: string;
  borderGlow: string;
  category: string;
} {
  switch (kind) {
    case 'API Gateway':
      return {
        Icon: ShieldCheck,
        accentHex: '#22d3ee',
        badgeBg: 'bg-cyan-500/15 text-cyan-300 border-cyan-500/30',
        borderGlow: 'hover:border-cyan-400/60',
        category: 'Ingress',
      };
    case 'Load Balancer':
      return {
        Icon: Network,
        accentHex: '#38bdf8',
        badgeBg: 'bg-sky-500/15 text-sky-300 border-sky-500/30',
        borderGlow: 'hover:border-sky-400/60',
        category: 'Traffic',
      };
    case 'Microservice':
      return {
        Icon: Cpu,
        accentHex: '#818cf8',
        badgeBg: 'bg-indigo-500/15 text-indigo-300 border-indigo-500/30',
        borderGlow: 'hover:border-indigo-400/60',
        category: 'Compute',
      };
    case 'Redis Cache':
      return {
        Icon: Zap,
        accentHex: '#fb7185',
        badgeBg: 'bg-rose-500/15 text-rose-300 border-rose-500/30',
        borderGlow: 'hover:border-rose-400/60',
        category: 'Cache',
      };
    case 'PostgreSQL':
      return {
        Icon: Database,
        accentHex: '#34d399',
        badgeBg: 'bg-emerald-500/15 text-emerald-300 border-emerald-500/30',
        borderGlow: 'hover:border-emerald-400/60',
        category: 'Storage',
      };
    case 'Kafka Queue':
      return {
        Icon: Workflow,
        accentHex: '#fbbf24',
        badgeBg: 'bg-amber-500/15 text-amber-300 border-amber-500/30',
        borderGlow: 'hover:border-amber-400/60',
        category: 'Stream',
      };
    case 'LLM Worker':
      return {
        Icon: Bot,
        accentHex: '#e879f9',
        badgeBg: 'bg-fuchsia-500/15 text-fuchsia-300 border-fuchsia-500/30',
        borderGlow: 'hover:border-fuchsia-400/60',
        category: 'AI Pool',
      };
  }
}

function buildCubicBezierPath(sx: number, sy: number, tx: number, ty: number): string {
  const dx = Math.abs(tx - sx);
  const controlOffset = Math.max(72, Math.min(220, dx * 0.5));
  return `M ${sx} ${sy} C ${sx + controlOffset} ${sy}, ${tx - controlOffset} ${ty}, ${tx} ${ty}`;
}

export default function CanvasBoard({
  roomId = 'chronocanvas-main',
  peerSlot = '1',
  isEmbeddedSplitChild = false,
  splitScreenActive = false,
  onToggleSplitScreen,
}: CanvasBoardProps) {
  const storeRef = useRef<ChronoCanvasStore | null>(null);
  const viewportRef = useRef<HTMLDivElement | null>(null);

  const [connectionStatus, setConnectionStatus] = useState<ConnectionStatus>('RECONNECTING');
  const [transportMode, setTransportMode] = useState<SyncTransportMode>('websocket');
  const [chaosTelemetry, setChaosTelemetry] =
    useState<NetworkChaosTelemetry>(INITIAL_CHAOS_TELEMETRY);
  const [localIdbReady, setLocalIdbReady] = useState(false);
  const [localPeer, setLocalPeer] = useState<PeerIdentity | null>(null);

  const [liveNodes, setLiveNodes] = useState<CanvasNode[]>([]);
  const [liveEdges, setLiveEdges] = useState<CanvasEdge[]>([]);
  const [liveDocVersion, setLiveDocVersion] = useState(0);
  const [remotePeers, setRemotePeers] = useState<RemotePeerState[]>([]);

  // Time-Travel Preview Mode state (null = live collaborative editing mode)
  const [timeTravelPreview, setTimeTravelPreview] = useState<TimeTravelPreviewState | null>(null);
  const isTimeTravelMode = timeTravelPreview !== null;

  const [selectedNodeId, setSelectedNodeId] = useState<string | null>(null);
  const [editingNodeId, setEditingNodeId] = useState<string | null>(null);
  const [connectSourceId, setConnectSourceId] = useState<string | null>(null);

  // Viewport transform (pan + zoom)
  const [viewport, setViewport] = useState({
    x: 36,
    y: 28,
    zoom: isEmbeddedSplitChild ? 0.8 : 0.9,
  });

  // 60fps interaction state
  const [liveDragPos, setLiveDragPos] = useState<{ id: string; x: number; y: number } | null>(null);
  const [wirePreview, setWirePreview] = useState<{
    sourceId: string;
    targetWorldX: number;
    targetWorldY: number;
    hoveredTargetId: string | null;
  } | null>(null);

  const dragSessionRef = useRef<{
    nodeId: string;
    pointerId: number;
    startClientX: number;
    startClientY: number;
    originNodeX: number;
    originNodeY: number;
    rafId: number | null;
    pendingX: number;
    pendingY: number;
  } | null>(null);

  const panSessionRef = useRef<{
    pointerId: number;
    startClientX: number;
    startClientY: number;
    originPanX: number;
    originPanY: number;
  } | null>(null);

  const cursorRafRef = useRef<{
    rafId: number | null;
    latest: { x: number; y: number } | null;
  }>({ rafId: null, latest: null });

  const clickSpawnCounterRef = useRef(0);

  // Initialize Y.Doc + IndexedDB + WebSocket synchronization store
  useEffect(() => {
    const store = createChronoCanvasStore({
      roomId,
      peerSlot,
      onStatusChange: (nextStatus) => {
        setConnectionStatus(nextStatus);
      },
      onTransportModeChange: (nextMode) => {
        setTransportMode(nextMode);
      },
      onChaosTelemetryChange: (nextChaos) => {
        setChaosTelemetry(nextChaos);
      },
      onLocalPersistenceSynced: () => {
        setLocalIdbReady(true);
      },
    });

    storeRef.current = store;
    setLocalPeer(store.peer);
    setConnectionStatus(store.wsProvider.getStatus());
    setTransportMode(store.wsProvider.getTransportMode());
    setChaosTelemetry(store.wsProvider.getChaosTelemetry());

    const syncSnapshot = (): void => {
      const snap = store.getSnapshot();
      setLiveNodes(snap.nodes);
      setLiveEdges(snap.edges);
      setLiveDocVersion((v) => v + 1);
    };

    const syncAwareness = (): void => {
      setRemotePeers(store.getRemotePeers());
    };

    syncSnapshot();
    syncAwareness();

    store.doc.on('update', syncSnapshot);
    store.awareness.on('change', syncAwareness);

    return () => {
      store.doc.off('update', syncSnapshot);
      store.awareness.off('change', syncAwareness);
      store.destroy();
      storeRef.current = null;
    };
  }, [roomId, peerSlot]);

  useEffect(() => {
    if (splitScreenActive && !isEmbeddedSplitChild) {
      setViewport((prev) => ({ ...prev, zoom: Math.min(prev.zoom, 0.8) }));
    }
  }, [splitScreenActive, isEmbeddedSplitChild]);

  useEffect(() => {
    storeRef.current?.setSelectedNode(isTimeTravelMode ? null : selectedNodeId);
  }, [isTimeTravelMode, selectedNodeId]);

  // Keyboard shortcuts
  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent): void => {
      const tag = (e.target as HTMLElement | null)?.tagName;
      if (tag === 'INPUT' || tag === 'TEXTAREA') {
        if (e.key === 'Escape') {
          setEditingNodeId(null);
        }
        return;
      }

      if (e.key === 'Escape') {
        if (isTimeTravelMode) {
          setTimeTravelPreview(null);
          return;
        }
        setSelectedNodeId(null);
        setEditingNodeId(null);
        setConnectSourceId(null);
        setWirePreview(null);
        return;
      }

      if (!isTimeTravelMode && (e.key === 'Delete' || e.key === 'Backspace') && selectedNodeId) {
        e.preventDefault();
        storeRef.current?.deleteNode(selectedNodeId);
        setSelectedNodeId(null);
        setEditingNodeId(null);
      }
    };

    window.addEventListener('keydown', onKeyDown);
    return () => window.removeEventListener('keydown', onKeyDown);
  }, [isTimeTravelMode, selectedNodeId]);

  const screenToWorld = useCallback(
    (clientX: number, clientY: number): { x: number; y: number } => {
      const rect = viewportRef.current?.getBoundingClientRect();
      if (!rect) return { x: 200, y: 200 };
      return {
        x: (clientX - rect.left - viewport.x) / viewport.zoom,
        y: (clientY - rect.top - viewport.y) / viewport.zoom,
      };
    },
    [viewport.x, viewport.y, viewport.zoom]
  );

  const scheduleCursorBroadcast = useCallback((worldPoint: { x: number; y: number } | null) => {
    cursorRafRef.current.latest = worldPoint;
    if (cursorRafRef.current.rafId !== null) return;

    cursorRafRef.current.rafId = window.requestAnimationFrame(() => {
      cursorRafRef.current.rafId = null;
      storeRef.current?.setLocalCursor(cursorRafRef.current.latest);
    });
  }, []);

  const spawnComponentAt = useCallback(
    (kind: ArchitectureComponentKind, worldX: number, worldY: number) => {
      if (isTimeTravelMode) return;
      const blueprint = ARCHITECTURE_COMPONENTS.find((c) => c.kind === kind);
      if (!blueprint || !storeRef.current) return;

      const id = `node-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 6)}`;
      const newNode: CanvasNode = {
        id,
        kind,
        label: blueprint.defaultLabel,
        specs: blueprint.defaultSpecs,
        x: Math.round(worldX - NODE_WIDTH / 2),
        y: Math.round(worldY - NODE_HEIGHT / 2),
      };

      storeRef.current.upsertNode(newNode);
      setSelectedNodeId(id);
    },
    [isTimeTravelMode]
  );

  const handlePaletteClickAdd = useCallback(
    (kind: ArchitectureComponentKind) => {
      if (isTimeTravelMode) return;
      const rect = viewportRef.current?.getBoundingClientRect();
      const step = clickSpawnCounterRef.current++;
      const offsetX = ((step % 4) - 1.5) * 56;
      const offsetY = ((Math.floor(step / 4) % 4) - 1.5) * 48;

      const centerClientX = rect ? rect.left + rect.width * 0.52 : 520;
      const centerClientY = rect ? rect.top + rect.height * 0.48 : 360;
      const world = screenToWorld(centerClientX, centerClientY);

      spawnComponentAt(kind, world.x + offsetX, world.y + offsetY);
    },
    [isTimeTravelMode, screenToWorld, spawnComponentAt]
  );

  const createDirectedEdge = useCallback(
    (sourceId: string, targetId: string) => {
      if (isTimeTravelMode) return;
      const store = storeRef.current;
      if (!store || sourceId === targetId) return;

      const existing = store
        .getSnapshot()
        .edges.find((e) => e.source === sourceId && e.target === targetId);
      if (existing) return;

      const targetNode = store.getSnapshot().nodes.find((n) => n.id === targetId);
      let defaultProtocol = 'gRPC';
      if (targetNode?.kind === 'PostgreSQL') defaultProtocol = 'SQL/TLS';
      else if (targetNode?.kind === 'Redis Cache') defaultProtocol = 'RESP3';
      else if (targetNode?.kind === 'Kafka Queue' || targetNode?.kind === 'LLM Worker') {
        defaultProtocol = 'Kafka';
      } else if (targetNode?.kind === 'Load Balancer') {
        defaultProtocol = 'HTTPS/3';
      }

      const edge: CanvasEdge = {
        id: `edge-${sourceId}-${targetId}-${Date.now().toString(36).slice(-4)}`,
        source: sourceId,
        target: targetId,
        label: defaultProtocol,
      };
      store.upsertEdge(edge);
    },
    [isTimeTravelMode]
  );

  const handleCanvasDragOver = useCallback(
    (e: React.DragEvent<HTMLDivElement>) => {
      if (isTimeTravelMode) return;
      if (e.dataTransfer.types.includes('application/x-chronocanvas-kind')) {
        e.preventDefault();
        e.dataTransfer.dropEffect = 'copy';
      }
    },
    [isTimeTravelMode]
  );

  const handleCanvasDrop = useCallback(
    (e: React.DragEvent<HTMLDivElement>) => {
      if (isTimeTravelMode) return;
      const kind = e.dataTransfer.getData(
        'application/x-chronocanvas-kind'
      ) as ArchitectureComponentKind;
      if (!kind) return;
      e.preventDefault();
      const world = screenToWorld(e.clientX, e.clientY);
      spawnComponentAt(kind, world.x, world.y);
    },
    [isTimeTravelMode, screenToWorld, spawnComponentAt]
  );

  const handleCanvasPointerDown = useCallback(
    (e: React.PointerEvent<HTMLDivElement>) => {
      if (e.target !== e.currentTarget && !(e.target as HTMLElement).dataset.canvasStage) {
        return;
      }

      setSelectedNodeId(null);
      setEditingNodeId(null);
      setConnectSourceId(null);

      e.currentTarget.setPointerCapture(e.pointerId);
      panSessionRef.current = {
        pointerId: e.pointerId,
        startClientX: e.clientX,
        startClientY: e.clientY,
        originPanX: viewport.x,
        originPanY: viewport.y,
      };
    },
    [viewport.x, viewport.y]
  );

  // Active nodes/edges shown on canvas (either Time-Travel snapshot or live CRDT head)
  const displayNodes = useMemo(() => {
    if (timeTravelPreview) {
      return timeTravelPreview.nodes;
    }
    if (!liveDragPos) return liveNodes;
    return liveNodes.map((n) =>
      n.id === liveDragPos.id ? { ...n, x: liveDragPos.x, y: liveDragPos.y } : n
    );
  }, [liveDragPos, liveNodes, timeTravelPreview]);

  const displayEdges = useMemo(() => {
    return timeTravelPreview ? timeTravelPreview.edges : liveEdges;
  }, [liveEdges, timeTravelPreview]);

  const handleCanvasPointerMove = useCallback(
    (e: React.PointerEvent<HTMLDivElement>) => {
      const world = screenToWorld(e.clientX, e.clientY);
      if (!isTimeTravelMode) {
        scheduleCursorBroadcast(world);
      }

      if (panSessionRef.current && panSessionRef.current.pointerId === e.pointerId) {
        const dx = e.clientX - panSessionRef.current.startClientX;
        const dy = e.clientY - panSessionRef.current.startClientY;
        setViewport((prev) => ({
          ...prev,
          x: panSessionRef.current!.originPanX + dx,
          y: panSessionRef.current!.originPanY + dy,
        }));
        return;
      }

      if (wirePreview && !isTimeTravelMode) {
        const hovered = displayNodes.find(
          (n) =>
            n.id !== wirePreview.sourceId &&
            world.x >= n.x - 14 &&
            world.x <= n.x + NODE_WIDTH + 14 &&
            world.y >= n.y - 14 &&
            world.y <= n.y + NODE_HEIGHT + 14
        );
        setWirePreview((prev) =>
          prev
            ? {
                ...prev,
                targetWorldX: world.x,
                targetWorldY: world.y,
                hoveredTargetId: hovered?.id ?? null,
              }
            : null
        );
      }
    },
    [displayNodes, isTimeTravelMode, scheduleCursorBroadcast, screenToWorld, wirePreview]
  );

  const handleCanvasPointerUp = useCallback(
    (e: React.PointerEvent<HTMLDivElement>) => {
      if (panSessionRef.current && panSessionRef.current.pointerId === e.pointerId) {
        panSessionRef.current = null;
      }

      if (wirePreview) {
        if (!isTimeTravelMode && wirePreview.hoveredTargetId) {
          createDirectedEdge(wirePreview.sourceId, wirePreview.hoveredTargetId);
        }
        setWirePreview(null);
      }
    },
    [createDirectedEdge, isTimeTravelMode, wirePreview]
  );

  const handleCanvasPointerLeave = useCallback(() => {
    scheduleCursorBroadcast(null);
  }, [scheduleCursorBroadcast]);

  const handleWheel = useCallback((e: React.WheelEvent<HTMLDivElement>) => {
    if (e.ctrlKey || e.metaKey) {
      e.preventDefault();
      const factor = e.deltaY < 0 ? 1.08 : 0.92;
      setViewport((prev) => ({
        ...prev,
        zoom: Math.min(1.65, Math.max(0.45, Number((prev.zoom * factor).toFixed(3)))),
      }));
    } else {
      setViewport((prev) => ({
        ...prev,
        x: prev.x - e.deltaX * 0.6,
        y: prev.y - e.deltaY * 0.6,
      }));
    }
  }, []);

  const handleNodePointerDown = useCallback(
    (e: React.PointerEvent<HTMLDivElement>, node: CanvasNode) => {
      e.stopPropagation();
      if (isTimeTravelMode) return;

      if (connectSourceId) {
        if (connectSourceId !== node.id) {
          createDirectedEdge(connectSourceId, node.id);
        }
        setConnectSourceId(null);
        setSelectedNodeId(node.id);
        return;
      }

      setSelectedNodeId(node.id);

      const targetTag = (e.target as HTMLElement).tagName;
      if (targetTag === 'INPUT' || targetTag === 'BUTTON') {
        return;
      }

      e.currentTarget.setPointerCapture(e.pointerId);
      dragSessionRef.current = {
        nodeId: node.id,
        pointerId: e.pointerId,
        startClientX: e.clientX,
        startClientY: e.clientY,
        originNodeX: node.x,
        originNodeY: node.y,
        rafId: null,
        pendingX: node.x,
        pendingY: node.y,
      };
    },
    [connectSourceId, createDirectedEdge, isTimeTravelMode]
  );

  const handleNodePointerMove = useCallback(
    (e: React.PointerEvent<HTMLDivElement>) => {
      if (isTimeTravelMode) return;
      const session = dragSessionRef.current;
      if (!session || session.pointerId !== e.pointerId) return;
      e.stopPropagation();

      const dx = (e.clientX - session.startClientX) / viewport.zoom;
      const dy = (e.clientY - session.startClientY) / viewport.zoom;
      const nextX = Math.round(session.originNodeX + dx);
      const nextY = Math.round(session.originNodeY + dy);

      session.pendingX = nextX;
      session.pendingY = nextY;
      setLiveDragPos({ id: session.nodeId, x: nextX, y: nextY });

      const worldCursor = screenToWorld(e.clientX, e.clientY);
      scheduleCursorBroadcast(worldCursor);

      if (session.rafId === null) {
        session.rafId = window.requestAnimationFrame(() => {
          if (!dragSessionRef.current) return;
          dragSessionRef.current.rafId = null;
          storeRef.current?.moveNode(
            dragSessionRef.current.nodeId,
            dragSessionRef.current.pendingX,
            dragSessionRef.current.pendingY
          );
        });
      }
    },
    [isTimeTravelMode, scheduleCursorBroadcast, screenToWorld, viewport.zoom]
  );

  const handleNodePointerUp = useCallback(
    (e: React.PointerEvent<HTMLDivElement>) => {
      if (isTimeTravelMode) return;
      const session = dragSessionRef.current;
      if (!session || session.pointerId !== e.pointerId) return;
      e.stopPropagation();

      if (session.rafId !== null) {
        window.cancelAnimationFrame(session.rafId);
      }
      storeRef.current?.moveNode(session.nodeId, session.pendingX, session.pendingY);
      dragSessionRef.current = null;
      setLiveDragPos(null);
    },
    [isTimeTravelMode]
  );

  const handleOutputPortPointerDown = useCallback(
    (e: React.PointerEvent<HTMLButtonElement>, node: CanvasNode) => {
      e.stopPropagation();
      e.preventDefault();
      if (isTimeTravelMode) return;
      const world = screenToWorld(e.clientX, e.clientY);
      setWirePreview({
        sourceId: node.id,
        targetWorldX: world.x,
        targetWorldY: world.y,
        hoveredTargetId: null,
      });
    },
    [isTimeTravelMode, screenToWorld]
  );

  const cycleEdgeProtocol = useCallback(
    (edge: CanvasEdge) => {
      if (isTimeTravelMode) return;
      const store = storeRef.current;
      if (!store) return;
      const idx = EDGE_PROTOCOLS.indexOf(edge.label as (typeof EDGE_PROTOCOLS)[number]);
      const nextLabel = EDGE_PROTOCOLS[(idx + 1) % EDGE_PROTOCOLS.length]!;
      store.upsertEdge({ ...edge, label: nextLabel });
    },
    [isTimeTravelMode]
  );

  // Chaos & Offline Lab Handlers
  const handleToggleWifiDrop = useCallback(() => {
    const provider = storeRef.current?.wsProvider;
    if (!provider) return;
    provider.setSimulatedOffline(!chaosTelemetry.wifiDropped);
  }, [chaosTelemetry.wifiDropped]);

  const handleToggleJitter = useCallback(() => {
    const provider = storeRef.current?.wsProvider;
    if (!provider) return;
    provider.setNetworkJitter(!chaosTelemetry.jitterEnabled, 300);
  }, [chaosTelemetry.jitterEnabled]);

  const handleDismissMergeReport = useCallback(() => {
    storeRef.current?.wsProvider.dismissMergeReport();
  }, []);

  // Time-Travel Handlers
  const handleEnterPreview = useCallback((preview: TimeTravelPreviewState) => {
    setEditingNodeId(null);
    setConnectSourceId(null);
    setWirePreview(null);
    setTimeTravelPreview(preview);
  }, []);

  const handleExitPreview = useCallback(() => {
    setTimeTravelPreview(null);
  }, []);

  const handleRestoreRevision = useCallback((preview: TimeTravelPreviewState) => {
    storeRef.current?.applyForwardRevisionRestore({
      nodes: preview.nodes,
      edges: preview.edges,
    });
    setTimeTravelPreview(null);
  }, []);

  // Node lookup table including deleted nodes (so deleted edges in Time-Travel can anchor!)
  const nodesByIdWithDeleted = useMemo(() => {
    const map = new Map<string, CanvasNode>();
    if (timeTravelPreview) {
      for (const dn of timeTravelPreview.diff.deletedNodes) {
        map.set(dn.id, dn);
      }
    }
    for (const n of displayNodes) {
      map.set(n.id, n);
    }
    return map;
  }, [displayNodes, timeTravelPreview]);

  const remoteSelectionsByNode = useMemo(() => {
    const map = new Map<string, RemotePeerState[]>();
    for (const rp of remotePeers) {
      if (!rp.selectedNodeId) continue;
      const list = map.get(rp.selectedNodeId) ?? [];
      list.push(rp);
      map.set(rp.selectedNodeId, list);
    }
    return map;
  }, [remotePeers]);

  const statusConfig = useMemo(() => {
    switch (connectionStatus) {
      case 'SYNCED':
        return {
          label: 'SYNCED',
          sublabel: transportMode === 'local-mesh' ? 'Local Mesh' : 'CRDT Live',
          classes: 'bg-emerald-500/15 text-emerald-300 border-emerald-500/35',
          dotClasses: 'bg-emerald-400 shadow-[0_0_8px_#34d399]',
          Icon: Wifi,
        };
      case 'OFFLINE_LOCAL':
        return {
          label: 'OFFLINE_LOCAL',
          sublabel: localIdbReady ? 'IndexedDB' : 'Local Buffer',
          classes: 'bg-amber-500/15 text-amber-300 border-amber-500/35',
          dotClasses: 'bg-amber-400 shadow-[0_0_8px_#fbbf24]',
          Icon: WifiOff,
        };
      case 'RECONNECTING':
        return {
          label: 'RECONNECTING',
          sublabel: transportMode === 'local-mesh' ? 'Local Mesh' : 'ws://:4000',
          classes: 'bg-sky-500/15 text-sky-300 border-sky-500/35',
          dotClasses: 'bg-sky-400 animate-ping',
          Icon: RefreshCw,
        };
    }
  }, [connectionStatus, localIdbReady, transportMode]);

  const isCompactHeader = isEmbeddedSplitChild || splitScreenActive;

  return (
    <div className="flex h-full w-full flex-col bg-[#06080d] text-slate-100 select-none overflow-hidden">
      {/* Top Studio Header Bar with Connection Status + Chaos & Offline Lab + Split-Screen Trigger */}
      <header className="z-30 flex shrink-0 flex-wrap items-center justify-between gap-2 border-b border-slate-800/80 bg-slate-950/92 px-3 py-2 backdrop-blur-md">
        {/* Brand & Local Peer Identity */}
        <div className="flex items-center gap-2.5 min-w-0">
          <div className="flex h-8 w-8 shrink-0 items-center justify-center rounded-lg border border-cyan-500/30 bg-gradient-to-br from-cyan-500/20 to-indigo-600/20 shadow-[0_0_16px_rgba(34,211,238,0.15)]">
            <Activity className="h-4 w-4 text-cyan-300" />
          </div>
          <div className="min-w-0">
            <div className="flex items-center gap-1.5">
              <span className="font-semibold tracking-tight text-sm text-slate-100 truncate">
                ChronoCanvas
              </span>
              <span className="hidden sm:inline-block rounded border border-slate-700/80 bg-slate-900 px-1.5 py-0.5 font-mono text-[10px] text-slate-400">
                /{roomId}
              </span>
            </div>
            {localPeer && (
              <div className="flex items-center gap-1.5 text-[11px] text-slate-400">
                <span
                  className="inline-block h-2 w-2 rounded-full"
                  style={{ backgroundColor: localPeer.color }}
                />
                <span className="truncate">{localPeer.name}</span>
              </div>
            )}
          </div>
        </div>

        {/* Center: Sync Status Pill + Chaos & Offline Lab (`NetworkSim.tsx`) */}
        <div className="flex flex-wrap items-center gap-2">
          <div
            className={`flex items-center gap-1.5 rounded-full border px-2.5 py-1 text-[11px] font-medium transition-colors ${statusConfig.classes}`}
            title={`Sync State: ${statusConfig.label}`}
          >
            <span className={`h-2 w-2 rounded-full ${statusConfig.dotClasses}`} />
            <span className="font-mono tracking-tight">{statusConfig.label}</span>
            {!isCompactHeader && (
              <span className="hidden 2xl:inline text-[10px] opacity-75">
                · {statusConfig.sublabel}
              </span>
            )}
          </div>

          <NetworkSim
            telemetry={chaosTelemetry}
            peerLabel={localPeer?.name ?? `Peer ${peerSlot}`}
            compact={isCompactHeader}
            onToggleWifiDrop={handleToggleWifiDrop}
            onToggleJitter={handleToggleJitter}
            onDismissMergeReport={handleDismissMergeReport}
          />
        </div>

        {/* Right: Active Collaborators, Topology Seed, and Split-Screen Peer Demo */}
        <div className="flex items-center gap-1.5">
          {remotePeers.length > 0 && !isCompactHeader && (
            <div className="hidden xl:flex items-center -space-x-1.5 mr-1">
              {remotePeers.map((rp) => (
                <div
                  key={rp.clientId}
                  className="flex h-7 items-center gap-1.5 rounded-full border border-slate-800 bg-slate-900/95 px-2.5 text-[11px] font-medium text-slate-200 shadow"
                  style={{ borderColor: `${rp.user.color}66` }}
                  title={`${rp.user.name} (online)`}
                >
                  <span
                    className="h-2 w-2 rounded-full animate-pulse"
                    style={{ backgroundColor: rp.user.color }}
                  />
                  <span className="max-w-[90px] truncate">
                    {rp.user.name.split('·')[1]?.trim() ?? rp.user.name}
                  </span>
                </div>
              ))}
            </div>
          )}

          <AiArchitect
            roomId={roomId}
            transportMode={transportMode}
            disabled={isTimeTravelMode}
            compact={isCompactHeader}
            getCurrentSnapshot={() =>
              storeRef.current?.getSnapshot() ?? { nodes: liveNodes, edges: liveEdges }
            }
            onApplyBrowserPlan={async (plan) => {
              if (!storeRef.current) {
                return { preSeqId: 0, postSeqId: 0, stepsApplied: 0 };
              }
              return storeRef.current.applyAiArchitectPlanLive(plan, { stepDelayMs: 90 });
            }}
            onUndoSnapshot={(snap) => {
              storeRef.current?.applyForwardRevisionRestore(snap);
            }}
          />

          <button
            type="button"
            disabled={isTimeTravelMode}
            onClick={() => storeRef.current?.seedReferenceArchitecture()}
            className="flex items-center gap-1.5 rounded-lg border border-slate-800 bg-slate-900/90 px-2.5 py-1.5 text-xs font-medium text-slate-200 transition hover:border-cyan-500/40 hover:bg-slate-800/90 disabled:opacity-40"
            title="Seed reference 7-node distributed cloud topology"
          >
            <Sparkles className="h-3.5 w-3.5 text-cyan-400" />
            <span className="hidden xl:inline">Seed Topology</span>
          </button>

          {liveNodes.length > 0 && !isTimeTravelMode && (
            <button
              type="button"
              onClick={() => {
                storeRef.current?.clearWorkspace();
                setSelectedNodeId(null);
              }}
              className="flex items-center gap-1 rounded-lg border border-slate-800 bg-slate-900/90 p-1.5 text-xs text-slate-400 transition hover:border-rose-500/40 hover:text-rose-300"
              title="Clear workspace canvas"
            >
              <Eraser className="h-3.5 w-3.5" />
            </button>
          )}

          {!isEmbeddedSplitChild && onToggleSplitScreen && (
            <button
              type="button"
              onClick={onToggleSplitScreen}
              className={`flex items-center gap-1.5 rounded-lg border px-2.5 py-1.5 text-xs font-semibold transition shadow-sm ${
                splitScreenActive
                  ? 'border-cyan-400/60 bg-cyan-500/20 text-cyan-200 shadow-[0_0_18px_rgba(34,211,238,0.22)]'
                  : 'border-cyan-500/40 bg-gradient-to-r from-cyan-500/20 to-indigo-500/20 text-cyan-100 hover:border-cyan-400 hover:from-cyan-500/30 hover:to-indigo-500/30'
              }`}
            >
              <Columns2 className="h-3.5 w-3.5 text-cyan-300" />
              <span>{splitScreenActive ? 'Exit Split-Screen' : 'Split-Screen Peer Demo'}</span>
            </button>
          )}
        </div>
      </header>

      {/* Main Studio Body */}
      <div className="relative flex flex-1 min-h-0 overflow-hidden">
        {/* Left Architecture Component Palette */}
        <aside
          className={`z-20 flex shrink-0 flex-col border-r border-slate-800/80 bg-slate-950/85 backdrop-blur-md transition-opacity ${
            isCompactHeader ? 'w-44' : 'w-56'
          } ${isTimeTravelMode ? 'opacity-50 pointer-events-none' : ''}`}
        >
          <div className="border-b border-slate-800/70 px-3 py-2.5">
            <p className="text-[10px] font-semibold uppercase tracking-wider text-slate-400">
              System Components
            </p>
            <p className="mt-0.5 text-[11px] text-slate-500">
              Drag onto canvas or click to add
            </p>
          </div>

          <div className="flex-1 space-y-1.5 overflow-y-auto p-2">
            {ARCHITECTURE_COMPONENTS.map((blueprint) => {
              const theme = getComponentTheme(blueprint.kind);
              const IconComponent = theme.Icon;
              return (
                <div
                  key={blueprint.kind}
                  draggable={!isTimeTravelMode}
                  onDragStart={(e) => {
                    e.dataTransfer.setData('application/x-chronocanvas-kind', blueprint.kind);
                    e.dataTransfer.effectAllowed = 'copy';
                  }}
                  onClick={() => handlePaletteClickAdd(blueprint.kind)}
                  className={`group flex cursor-grab active:cursor-grabbing items-center justify-between gap-2 rounded-xl border border-slate-800/90 bg-slate-900/70 px-2.5 py-2 transition ${theme.borderGlow} hover:bg-slate-900`}
                >
                  <div className="flex items-center gap-2.5 min-w-0">
                    <div
                      className="flex h-7 w-7 shrink-0 items-center justify-center rounded-lg border border-slate-700/70 bg-slate-950"
                      style={{ color: theme.accentHex }}
                    >
                      <IconComponent className="h-3.5 w-3.5" />
                    </div>
                    <div className="min-w-0">
                      <div className="truncate text-xs font-medium text-slate-200 group-hover:text-white">
                        {blueprint.kind}
                      </div>
                      <div className="truncate text-[10px] text-slate-500">
                        {blueprint.category}
                      </div>
                    </div>
                  </div>
                  <Plus className="h-3.5 w-3.5 shrink-0 text-slate-600 transition group-hover:text-cyan-400" />
                </div>
              );
            })}
          </div>

          <div className="border-t border-slate-800/80 bg-slate-950/90 p-2.5 text-[10px] leading-relaxed text-slate-500 space-y-1">
            <div className="flex items-center gap-1.5">
              <Link2 className="h-3 w-3 text-cyan-400 shrink-0" />
              <span>Drag node right port to wire edge</span>
            </div>
            <div className="flex items-center gap-1.5">
              <Pencil className="h-3 w-3 text-indigo-400 shrink-0" />
              <span>Double-click node to edit specs</span>
            </div>
          </div>
        </aside>

        {/* Interactive Infinite Architecture Canvas */}
        <div
          ref={viewportRef}
          data-canvas-stage="true"
          onDragOver={handleCanvasDragOver}
          onDrop={handleCanvasDrop}
          onPointerDown={handleCanvasPointerDown}
          onPointerMove={handleCanvasPointerMove}
          onPointerUp={handleCanvasPointerUp}
          onPointerLeave={handleCanvasPointerLeave}
          onWheel={handleWheel}
          className={`chrono-grid-bg relative flex-1 overflow-hidden cursor-grab active:cursor-grabbing ${
            isTimeTravelMode ? 'ring-2 ring-inset ring-amber-400/35' : ''
          } ${chaosTelemetry.mergeReport ? 'ring-2 ring-inset ring-emerald-400/35' : ''}`}
          style={{
            backgroundPosition: `${viewport.x}px ${viewport.y}px`,
          }}
        >
          {/* Read-Only Time-Travel Preview Mode Banner */}
          {isTimeTravelMode && timeTravelPreview && (
            <div className="absolute top-3 left-1/2 z-30 flex -translate-x-1/2 items-center gap-2.5 rounded-full border border-amber-400/55 bg-slate-950/95 px-4 py-1.5 text-xs text-amber-200 shadow-[0_0_25px_rgba(245,158,11,0.22)] backdrop-blur-md">
              <Eye className="h-3.5 w-3.5 text-amber-300 shrink-0" />
              <span className="font-semibold whitespace-nowrap">
                Time-Travel Preview Mode (Read-Only) · seq #{timeTravelPreview.seqId}
              </span>
              <button
                type="button"
                onClick={() => handleRestoreRevision(timeTravelPreview)}
                className="inline-flex items-center gap-1 rounded-full border border-emerald-400/50 bg-emerald-500/20 px-2.5 py-0.5 text-[11px] font-semibold text-emerald-200 hover:bg-emerald-500/30"
              >
                <RotateCcw className="h-3 w-3" />
                <span>Restore</span>
              </button>
              <button
                type="button"
                onClick={handleExitPreview}
                className="rounded-full p-0.5 text-slate-400 hover:text-white"
                title="Exit preview"
              >
                <X className="h-3.5 w-3.5" />
              </button>
            </div>
          )}

          {/* Connect-Mode Active Banner */}
          {!isTimeTravelMode && connectSourceId && (
            <div className="pointer-events-none absolute top-3 left-1/2 z-30 -translate-x-1/2 rounded-full border border-cyan-400/50 bg-slate-950/90 px-3.5 py-1 text-xs font-medium text-cyan-200 shadow-lg backdrop-blur">
              Click any target component to connect directed edge · Press Esc to cancel
            </div>
          )}

          {/* Empty Workspace Onboarding Card */}
          {!isTimeTravelMode && displayNodes.length === 0 && (
            <div className="pointer-events-none absolute inset-0 z-10 flex items-center justify-center p-6">
              <div className="pointer-events-auto max-w-sm rounded-2xl border border-slate-800/90 bg-slate-950/85 p-5 text-center shadow-2xl backdrop-blur-md">
                <div className="mx-auto mb-3 flex h-10 w-10 items-center justify-center rounded-xl border border-cyan-500/30 bg-cyan-500/10 text-cyan-300">
                  <Sparkles className="h-5 w-5" />
                </div>
                <h2 className="text-sm font-semibold text-slate-100">
                  Distributed Architecture Canvas Ready
                </h2>
                <p className="mt-1.5 text-xs leading-relaxed text-slate-400">
                  Drag components from the left palette, connect services with animated protocol
                  edges, or load a full cloud reference topology.
                </p>
                <button
                  type="button"
                  onClick={() => storeRef.current?.seedReferenceArchitecture()}
                  className="mt-4 inline-flex items-center gap-1.5 rounded-lg border border-cyan-500/40 bg-cyan-500/15 px-3.5 py-1.5 text-xs font-semibold text-cyan-200 transition hover:bg-cyan-500/25"
                >
                  <Sparkles className="h-3.5 w-3.5" />
                  <span>Load Reference Cloud Topology</span>
                </button>
              </div>
            </div>
          )}

          {/* Transformed World Layer (Zoom + Pan) */}
          <div
            data-canvas-stage="true"
            className="absolute left-0 top-0 origin-top-left will-change-transform"
            style={{
              transform: `translate3d(${viewport.x}px, ${viewport.y}px, 0) scale(${viewport.zoom})`,
            }}
          >
            {/* Directed Animated Edges + Time-Travel Diff Vectors SVG Layer */}
            <svg
              className="pointer-events-none overflow-visible"
              width={1}
              height={1}
              style={{ position: 'absolute', left: 0, top: 0 }}
            >
              <defs>
                <marker
                  id={`arrow-cyan-${peerSlot}`}
                  viewBox="0 0 10 10"
                  refX="8"
                  refY="5"
                  markerWidth="6.5"
                  markerHeight="6.5"
                  orient="auto-start-reverse"
                >
                  <path d="M 0 1.5 L 8.5 5 L 0 8.5 z" fill="#38bdf8" />
                </marker>
                <marker
                  id={`arrow-added-${peerSlot}`}
                  viewBox="0 0 10 10"
                  refX="8"
                  refY="5"
                  markerWidth="6.5"
                  markerHeight="6.5"
                  orient="auto-start-reverse"
                >
                  <path d="M 0 1.5 L 8.5 5 L 0 8.5 z" fill="#34d399" />
                </marker>
                <marker
                  id={`arrow-deleted-${peerSlot}`}
                  viewBox="0 0 10 10"
                  refX="8"
                  refY="5"
                  markerWidth="6.5"
                  markerHeight="6.5"
                  orient="auto-start-reverse"
                >
                  <path d="M 0 1.5 L 8.5 5 L 0 8.5 z" fill="#fb7185" />
                </marker>
                <marker
                  id={`arrow-preview-${peerSlot}`}
                  viewBox="0 0 10 10"
                  refX="8"
                  refY="5"
                  markerWidth="6.5"
                  markerHeight="6.5"
                  orient="auto-start-reverse"
                >
                  <path d="M 0 1.5 L 8.5 5 L 0 8.5 z" fill="#22d3ee" />
                </marker>
              </defs>

              {/* Ghost Motion Trails for Moved Nodes in Time-Travel Preview */}
              {timeTravelPreview &&
                Array.from(timeTravelPreview.diff.movedOrEditedNodes.entries()).map(
                  ([nodeId, change]) => {
                    if (!change.moved) return null;
                    const curr = nodesByIdWithDeleted.get(nodeId);
                    if (!curr) return null;
                    return (
                      <g key={`move-trail-${nodeId}`}>
                        <rect
                          x={change.prevX}
                          y={change.prevY}
                          width={NODE_WIDTH}
                          height={NODE_HEIGHT}
                          rx={16}
                          fill="rgba(251, 191, 36, 0.04)"
                          stroke="rgba(251, 191, 36, 0.35)"
                          strokeWidth={1.5}
                          strokeDasharray="6 4"
                        />
                        <line
                          x1={change.prevX + NODE_WIDTH / 2}
                          y1={change.prevY + NODE_HEIGHT / 2}
                          x2={curr.x + NODE_WIDTH / 2}
                          y2={curr.y + NODE_HEIGHT / 2}
                          stroke="#fbbf24"
                          strokeWidth={2}
                          strokeDasharray="5 4"
                        />
                      </g>
                    );
                  }
                )}

              {/* Active Directed Edges (with Emerald highlight when newly added at seqId) */}
              {displayEdges.map((edge) => {
                const source = nodesByIdWithDeleted.get(edge.source);
                const target = nodesByIdWithDeleted.get(edge.target);
                if (!source || !target) return null;

                const isAddedAtStep =
                  Boolean(timeTravelPreview?.diff.addedEdgeIds.has(edge.id));
                const sx = source.x + NODE_WIDTH;
                const sy = source.y + NODE_HEIGHT / 2;
                const tx = target.x;
                const ty = target.y + NODE_HEIGHT / 2;

                const d = buildCubicBezierPath(sx, sy, tx, ty);
                const midX = (sx + tx) / 2;
                const midY = (sy + ty) / 2;

                return (
                  <g key={edge.id}>
                    <path
                      d={d}
                      fill="none"
                      stroke={
                        isAddedAtStep
                          ? 'rgba(52, 211, 153, 0.32)'
                          : 'rgba(56, 189, 248, 0.18)'
                      }
                      strokeWidth={isAddedAtStep ? 7 : 5}
                    />
                    <path
                      d={d}
                      fill="none"
                      stroke={isAddedAtStep ? '#34d399' : '#38bdf8'}
                      strokeWidth={isAddedAtStep ? 2.6 : 2}
                      markerEnd={`url(#${
                        isAddedAtStep ? `arrow-added-${peerSlot}` : `arrow-cyan-${peerSlot}`
                      })`}
                      className="animate-edge-flow"
                    />
                    <foreignObject
                      x={midX - 60}
                      y={midY - 13}
                      width={120}
                      height={26}
                      className="pointer-events-auto overflow-visible"
                    >
                      <div className="flex items-center justify-center">
                        <div
                          className={`group flex items-center gap-1 rounded-full border px-2 py-0.5 text-[10px] font-mono shadow-md backdrop-blur ${
                            isAddedAtStep
                              ? 'border-emerald-400/70 bg-emerald-950/90 text-emerald-200'
                              : 'border-slate-700/90 bg-slate-950/95 text-sky-300'
                          }`}
                        >
                          <button
                            type="button"
                            disabled={isTimeTravelMode}
                            onClick={(e) => {
                              e.stopPropagation();
                              cycleEdgeProtocol(edge);
                            }}
                            className="hover:text-white transition disabled:cursor-default"
                            title={
                              isTimeTravelMode
                                ? 'Read-only preview'
                                : 'Click to cycle transport protocol'
                            }
                          >
                            {isAddedAtStep ? `+ ${edge.label}` : edge.label}
                          </button>
                          {!isTimeTravelMode && (
                            <button
                              type="button"
                              onClick={(e) => {
                                e.stopPropagation();
                                storeRef.current?.deleteEdge(edge.id);
                              }}
                              className="ml-0.5 hidden group-hover:inline-flex items-center justify-center rounded-full text-slate-400 hover:text-rose-400"
                              title="Delete edge"
                            >
                              <X className="h-2.5 w-2.5" />
                            </button>
                          )}
                        </div>
                      </div>
                    </foreignObject>
                  </g>
                );
              })}

              {/* Deleted Edges Ghost Overlay in Time-Travel Preview */}
              {timeTravelPreview?.diff.deletedEdges.map((delEdge) => {
                const source = nodesByIdWithDeleted.get(delEdge.source);
                const target = nodesByIdWithDeleted.get(delEdge.target);
                if (!source || !target) return null;

                const sx = source.x + NODE_WIDTH;
                const sy = source.y + NODE_HEIGHT / 2;
                const tx = target.x;
                const ty = target.y + NODE_HEIGHT / 2;
                const d = buildCubicBezierPath(sx, sy, tx, ty);

                return (
                  <path
                    key={`del-edge-${delEdge.id}`}
                    d={d}
                    fill="none"
                    stroke="#fb7185"
                    strokeWidth={2}
                    strokeDasharray="5 5"
                    opacity={0.75}
                    markerEnd={`url(#arrow-deleted-${peerSlot})`}
                  />
                );
              })}

              {/* Live Magnetic Wire Connection Preview */}
              {!isTimeTravelMode && wirePreview && (() => {
                const source = nodesByIdWithDeleted.get(wirePreview.sourceId);
                if (!source) return null;
                const sx = source.x + NODE_WIDTH;
                const sy = source.y + NODE_HEIGHT / 2;
                const hoveredNode = wirePreview.hoveredTargetId
                  ? nodesByIdWithDeleted.get(wirePreview.hoveredTargetId)
                  : null;
                const tx = hoveredNode ? hoveredNode.x : wirePreview.targetWorldX;
                const ty = hoveredNode
                  ? hoveredNode.y + NODE_HEIGHT / 2
                  : wirePreview.targetWorldY;

                return (
                  <path
                    d={buildCubicBezierPath(sx, sy, tx, ty)}
                    fill="none"
                    stroke="#22d3ee"
                    strokeWidth={2.5}
                    strokeDasharray="5 5"
                    markerEnd={`url(#arrow-preview-${peerSlot})`}
                  />
                );
              })()}
            </svg>

            {/* Deleted Node Ghost Tombstones (Time-Travel Preview Diff) */}
            {timeTravelPreview?.diff.deletedNodes.map((ghost) => {
              const theme = getComponentTheme(ghost.kind);
              const IconComponent = theme.Icon;
              return (
                <div
                  key={`deleted-ghost-${ghost.id}`}
                  style={{
                    width: NODE_WIDTH,
                    minHeight: NODE_HEIGHT,
                    transform: `translate3d(${ghost.x}px, ${ghost.y}px, 0)`,
                  }}
                  className="pointer-events-none absolute left-0 top-0 rounded-2xl border-2 border-dashed border-rose-500/75 bg-rose-950/25 p-3 opacity-85 shadow-[0_0_24px_rgba(244,63,94,0.25)]"
                >
                  <div className="absolute -top-5 left-2 rounded-full border border-rose-400/60 bg-rose-500/25 px-2 py-0.2 font-mono text-[9px] font-bold uppercase tracking-wider text-rose-200">
                    − Deleted @ seq #{timeTravelPreview.seqId}
                  </div>
                  <div className="flex items-center gap-1.5 opacity-80">
                    <span className="flex h-6 w-6 items-center justify-center rounded-lg border border-rose-500/40 bg-slate-950 text-rose-300">
                      <IconComponent className="h-3.5 w-3.5" />
                    </span>
                    <span className="rounded-md border border-rose-500/30 bg-rose-500/15 px-1.5 py-0.5 text-[10px] font-medium text-rose-200">
                      {ghost.kind}
                    </span>
                  </div>
                  <div className="mt-2.5 line-through text-sm font-semibold text-rose-200/80 truncate">
                    {ghost.label}
                  </div>
                  <div className="mt-1 font-mono text-[10px] text-rose-300/60 truncate">
                    {ghost.specs}
                  </div>
                </div>
              );
            })}

            {/* Architecture Component Node Cards */}
            {displayNodes.map((node) => {
              const theme = getComponentTheme(node.kind);
              const IconComponent = theme.Icon;
              const isSelected = !isTimeTravelMode && selectedNodeId === node.id;
              const isEditing = !isTimeTravelMode && editingNodeId === node.id;
              const isConnectSource = !isTimeTravelMode && connectSourceId === node.id;
              const isSnapTarget = !isTimeTravelMode && wirePreview?.hoveredTargetId === node.id;

              const isDiffAdded = Boolean(timeTravelPreview?.diff.addedNodeIds.has(node.id));
              const diffChange = timeTravelPreview?.diff.movedOrEditedNodes.get(node.id);

              const remoteSelectors = isTimeTravelMode
                ? []
                : (remoteSelectionsByNode.get(node.id) ?? []);
              const primaryRemoteSelector = remoteSelectors[0];

              let boxShadow = '0 10px 25px -8px rgba(0,0,0,0.65)';
              if (isDiffAdded) {
                boxShadow = '0 0 0 2px #34d399, 0 0 26px rgba(52, 211, 153, 0.35)';
              } else if (diffChange) {
                boxShadow = '0 0 0 2px #fbbf24, 0 0 26px rgba(251, 191, 36, 0.32)';
              } else if (primaryRemoteSelector) {
                boxShadow = `0 0 0 2px ${primaryRemoteSelector.user.color}, 0 0 22px ${primaryRemoteSelector.user.color}44`;
              } else if (isSelected) {
                boxShadow = `0 0 0 2px ${theme.accentHex}, 0 12px 30px -8px rgba(0,0,0,0.75)`;
              }

              return (
                <div
                  key={node.id}
                  onPointerDown={(e) => handleNodePointerDown(e, node)}
                  onPointerMove={handleNodePointerMove}
                  onPointerUp={handleNodePointerUp}
                  onDoubleClick={(e) => {
                    e.stopPropagation();
                    if (isTimeTravelMode) return;
                    setSelectedNodeId(node.id);
                    setEditingNodeId(node.id);
                  }}
                  style={{
                    width: NODE_WIDTH,
                    minHeight: NODE_HEIGHT,
                    transform: `translate3d(${node.x}px, ${node.y}px, 0)`,
                    boxShadow,
                  }}
                  className={`group absolute left-0 top-0 rounded-2xl border bg-slate-950/95 p-3 transition-shadow will-change-transform ${
                    isDiffAdded
                      ? 'border-emerald-400'
                      : diffChange
                        ? 'border-amber-400'
                        : isSnapTarget
                          ? 'border-cyan-400 ring-2 ring-cyan-400/50'
                          : isConnectSource
                            ? 'border-cyan-400/90'
                            : isSelected
                              ? 'border-slate-600'
                              : 'border-slate-800/90 hover:border-slate-700'
                  }`}
                >
                  {/* Time-Travel Step Diff Pill Badge (+ADDED / ↻MOVED / ✎EDITED) */}
                  {isDiffAdded && (
                    <div className="pointer-events-none absolute -top-5 left-2 rounded-full border border-emerald-400/60 bg-emerald-500/25 px-2 py-0.2 font-mono text-[9px] font-bold uppercase tracking-wider text-emerald-200 shadow">
                      + Added
                    </div>
                  )}
                  {!isDiffAdded && diffChange && (
                    <div className="pointer-events-none absolute -top-5 left-2 rounded-full border border-amber-400/60 bg-amber-500/25 px-2 py-0.2 font-mono text-[9px] font-bold uppercase tracking-wider text-amber-200 shadow">
                      {diffChange.moved && diffChange.edited
                        ? '↻ Moved & Edited'
                        : diffChange.moved
                          ? '↻ Moved'
                          : '✎ Specs Edited'}
                    </div>
                  )}

                  {/* Remote Peer Active Selection Badge (Yjs Awareness) */}
                  {remoteSelectors.length > 0 && (
                    <div className="pointer-events-none absolute -top-6 right-1 flex items-center gap-1">
                      {remoteSelectors.map((rp) => (
                        <span
                          key={rp.clientId}
                          className="rounded-full px-2 py-0.5 text-[10px] font-semibold text-slate-950 shadow-md"
                          style={{ backgroundColor: rp.user.color }}
                        >
                          {rp.user.name}
                        </span>
                      ))}
                    </div>
                  )}

                  {/* Left Input Port Dot */}
                  <div
                    className="absolute -left-2 top-1/2 -translate-y-1/2 h-3.5 w-3.5 rounded-full border-2 border-slate-700 bg-slate-950 transition group-hover:border-sky-400"
                    title="Inbound connection port"
                  />

                  {/* Right Draggable Output Port Handle */}
                  {!isTimeTravelMode && (
                    <button
                      type="button"
                      onPointerDown={(e) => handleOutputPortPointerDown(e, node)}
                      onClick={(e) => {
                        e.stopPropagation();
                        setConnectSourceId((prev) => (prev === node.id ? null : node.id));
                      }}
                      className="absolute -right-2.5 top-1/2 -translate-y-1/2 flex h-5 w-5 items-center justify-center rounded-full border border-cyan-500/60 bg-slate-900 text-cyan-300 shadow transition hover:scale-125 hover:bg-cyan-500 hover:text-slate-950"
                      title="Drag or click to connect outbound directed edge"
                    >
                      <Plus className="h-3 w-3" />
                    </button>
                  )}

                  {/* Card Header */}
                  <div className="flex items-center justify-between gap-1.5">
                    <div className="flex items-center gap-1.5 min-w-0">
                      <span
                        className="flex h-6 w-6 shrink-0 items-center justify-center rounded-lg border border-slate-800 bg-slate-900"
                        style={{ color: theme.accentHex }}
                      >
                        <IconComponent className="h-3.5 w-3.5" />
                      </span>
                      <span
                        className={`truncate rounded-md border px-1.5 py-0.5 text-[10px] font-medium ${theme.badgeBg}`}
                      >
                        {node.kind}
                      </span>
                    </div>

                    {!isTimeTravelMode && (
                      <div className="flex items-center gap-0.5 opacity-0 group-hover:opacity-100 focus-within:opacity-100 transition-opacity">
                        <button
                          type="button"
                          onClick={(e) => {
                            e.stopPropagation();
                            setSelectedNodeId(node.id);
                            setEditingNodeId((prev) => (prev === node.id ? null : node.id));
                          }}
                          className="rounded p-1 text-slate-400 hover:bg-slate-800 hover:text-cyan-300"
                          title="Edit node label & technical specs inline"
                        >
                          <Pencil className="h-3 w-3" />
                        </button>
                        <button
                          type="button"
                          onClick={(e) => {
                            e.stopPropagation();
                            setConnectSourceId((prev) => (prev === node.id ? null : node.id));
                          }}
                          className={`rounded p-1 hover:bg-slate-800 ${
                            isConnectSource
                              ? 'text-cyan-300 bg-cyan-500/15'
                              : 'text-slate-400 hover:text-sky-300'
                          }`}
                          title="Connect directed edge to another node"
                        >
                          <Link2 className="h-3 w-3" />
                        </button>
                        <button
                          type="button"
                          onClick={(e) => {
                            e.stopPropagation();
                            storeRef.current?.deleteNode(node.id);
                            if (selectedNodeId === node.id) setSelectedNodeId(null);
                          }}
                          className="rounded p-1 text-slate-400 hover:bg-slate-800 hover:text-rose-400"
                          title="Delete component"
                        >
                          <Trash2 className="h-3 w-3" />
                        </button>
                      </div>
                    )}
                  </div>

                  {/* Card Body: Inline Editable Label & Specs */}
                  {isEditing ? (
                    <div
                      className="mt-2 space-y-1.5"
                      onPointerDown={(e) => e.stopPropagation()}
                    >
                      <input
                        type="text"
                        value={node.label}
                        autoFocus
                        onChange={(e) =>
                          storeRef.current?.updateNodeDetails(node.id, {
                            label: e.target.value,
                          })
                        }
                        onKeyDown={(e) => {
                          if (e.key === 'Enter') setEditingNodeId(null);
                        }}
                        placeholder="Component name"
                        className="w-full rounded-md border border-cyan-500/50 bg-slate-900 px-2 py-1 text-xs font-semibold text-white outline-none focus:border-cyan-400"
                      />
                      <input
                        type="text"
                        value={node.specs}
                        onChange={(e) =>
                          storeRef.current?.updateNodeDetails(node.id, {
                            specs: e.target.value,
                          })
                        }
                        onKeyDown={(e) => {
                          if (e.key === 'Enter') setEditingNodeId(null);
                        }}
                        placeholder="Specs (e.g. 8 Replicas · p99 < 2ms)"
                        className="w-full rounded-md border border-slate-700 bg-slate-900 px-2 py-1 font-mono text-[10px] text-slate-300 outline-none focus:border-cyan-400"
                      />
                    </div>
                  ) : (
                    <div className="mt-2.5">
                      <div className="truncate text-sm font-semibold tracking-tight text-slate-100">
                        {node.label || node.kind}
                      </div>
                      <div className="mt-1 truncate font-mono text-[10px] text-slate-400">
                        {node.specs || 'Double-click to set specs'}
                      </div>
                      {node.annotation && (
                        <div
                          className="mt-1.5 flex items-start gap-1 rounded-md border border-fuchsia-500/25 bg-fuchsia-950/35 px-1.5 py-1 text-[9px] leading-snug text-fuchsia-200/90"
                          title={node.annotation}
                        >
                          <Bot className="h-2.5 w-2.5 shrink-0 mt-0.5 text-fuchsia-300" />
                          <span className="line-clamp-2">{node.annotation}</span>
                        </div>
                      )}
                    </div>
                  )}
                </div>
              );
            })}

            {/* Real-Time Multiplayer Cursors (hidden during historical preview) */}
            {!isTimeTravelMode &&
              remotePeers.map((rp) => {
                if (!rp.cursor) return null;
                return (
                  <div
                    key={`cursor-${rp.clientId}`}
                    className="pointer-events-none absolute left-0 top-0 z-40 transition-transform duration-75 ease-out will-change-transform"
                    style={{
                      transform: `translate3d(${rp.cursor.x}px, ${rp.cursor.y}px, 0)`,
                    }}
                  >
                    <MousePointer2
                      className="h-4 w-4 -translate-x-0.5 -translate-y-0.5 drop-shadow-[0_2px_6px_rgba(0,0,0,0.8)]"
                      style={{
                        color: rp.user.color,
                        fill: rp.user.color,
                      }}
                    />
                    <div
                      className="ml-3 -mt-1 whitespace-nowrap rounded-full px-2 py-0.5 text-[10px] font-semibold text-slate-950 shadow-lg"
                      style={{ backgroundColor: rp.user.color }}
                    >
                      {rp.user.name}
                    </div>
                  </div>
                );
              })}
          </div>

          {/* Bottom-Right Floating Viewport HUD */}
          <div className="absolute bottom-3 right-3 z-20 flex items-center gap-1.5 rounded-xl border border-slate-800/90 bg-slate-950/90 px-2.5 py-1.5 text-[11px] text-slate-400 shadow-xl backdrop-blur">
            <span className="font-mono text-[10px] text-slate-500 mr-1">
              {displayNodes.length} nodes · {displayEdges.length} edges
            </span>
            <button
              type="button"
              onClick={() =>
                setViewport((v) => ({
                  ...v,
                  zoom: Math.max(0.45, Number((v.zoom - 0.1).toFixed(2))),
                }))
              }
              className="rounded p-1 hover:bg-slate-800 hover:text-slate-200"
              title="Zoom out"
            >
              <ZoomOut className="h-3.5 w-3.5" />
            </button>
            <span className="w-10 text-center font-mono text-[10px] text-slate-300">
              {Math.round(viewport.zoom * 100)}%
            </span>
            <button
              type="button"
              onClick={() =>
                setViewport((v) => ({
                  ...v,
                  zoom: Math.min(1.65, Number((v.zoom + 0.1).toFixed(2))),
                }))
              }
              className="rounded p-1 hover:bg-slate-800 hover:text-slate-200"
              title="Zoom in"
            >
              <ZoomIn className="h-3.5 w-3.5" />
            </button>
            <button
              type="button"
              onClick={() =>
                setViewport({
                  x: 36,
                  y: 28,
                  zoom: isCompactHeader ? 0.8 : 0.9,
                })
              }
              className="rounded p-1 hover:bg-slate-800 hover:text-slate-200"
              title="Reset pan & zoom"
            >
              <Maximize2 className="h-3.5 w-3.5" />
            </button>
          </div>
        </div>
      </div>

      {/* Bottom Git-Like CRDT Time-Travel Scrubber (`TimeTravelBar.tsx`) */}
      <TimeTravelBar
        roomId={roomId}
        transportMode={transportMode}
        liveDocVersion={liveDocVersion}
        isPreviewActive={isTimeTravelMode}
        previewState={timeTravelPreview}
        getLocalHistory={() =>
          storeRef.current?.getLocalHistory() ?? {
            roomId,
            totalFrames: 0,
            latestSeqId: 0,
            latestSnapshotSeqId: 0,
            snapshotInterval: 50,
            frames: [],
          }
        }
        getLocalCompactedSnapshots={() =>
          storeRef.current?.getLocalCompactedSnapshots() ?? new Map<number, Uint8Array>()
        }
        onEnterPreview={handleEnterPreview}
        onExitPreview={handleExitPreview}
        onRestoreRevision={handleRestoreRevision}
      />
    </div>
  );
}
