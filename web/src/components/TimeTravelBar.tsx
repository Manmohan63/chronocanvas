'use client';

import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import {
  ChevronLeft,
  ChevronRight,
  Clock,
  Diamond,
  Eye,
  GitCommitHorizontal,
  History,
  Pause,
  Play,
  RefreshCw,
  RotateCcw,
  SkipBack,
  X,
} from 'lucide-react';

import {
  getApiBaseUrl,
  reconstructStepWithDiff,
  type RoomHistoryResponse,
  type SyncTransportMode,
  type TimeTravelPreviewState,
} from '@/lib/crdt';

export interface TimeTravelBarProps {
  roomId: string;
  transportMode: SyncTransportMode;
  liveDocVersion: number;
  isPreviewActive: boolean;
  previewState: TimeTravelPreviewState | null;
  getLocalHistory: () => RoomHistoryResponse;
  getLocalCompactedSnapshots: () => ReadonlyMap<number, Uint8Array>;
  onEnterPreview: (preview: TimeTravelPreviewState) => void;
  onExitPreview: () => void;
  onRestoreRevision: (preview: TimeTravelPreviewState) => void;
}

function shortRevisionHash(seqId: number, base64Payload?: string): string {
  if (!base64Payload) return '0000000';
  let acc = (seqId * 2654435761) >>> 0;
  for (let i = 0; i < Math.min(24, base64Payload.length); i += 1) {
    acc = ((acc << 5) - acc + base64Payload.charCodeAt(i)) >>> 0;
  }
  return acc.toString(16).padStart(7, '0').slice(0, 7);
}

function formatShortTime(isoTimestamp?: string | null): string {
  if (!isoTimestamp) return 'Genesis';
  const date = new Date(isoTimestamp);
  if (Number.isNaN(date.getTime())) return '';
  return date.toLocaleTimeString([], {
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
  });
}

/**
 * Bottom Git-like CRDT Time-Travel timeline scrubber (`TimeTravelBar.tsx`):
 *   - Uses `/api/rooms/:roomId/history` + `/snapshot/:seqId` when connected to `/server`.
 *   - Seamlessly uses the browser-side 50-op compacted snapshot ledger in Serverless Local-Mesh
 *     mode (GitHub Pages) so scrubbing, step diffs, and forward CRDT restore work 100% offline.
 */
export default function TimeTravelBar({
  roomId,
  transportMode,
  liveDocVersion,
  isPreviewActive,
  previewState,
  getLocalHistory,
  getLocalCompactedSnapshots,
  onEnterPreview,
  onExitPreview,
  onRestoreRevision,
}: TimeTravelBarProps) {
  const [history, setHistory] = useState<RoomHistoryResponse | null>(null);
  const [loading, setLoading] = useState(false);
  const [isPlaying, setIsPlaying] = useState(false);
  const [checkpointMeta, setCheckpointMeta] = useState<{
    seqId: number;
    baseSnapshotSeqId: number;
    deltasReplayed: number;
  } | null>(null);

  const playTimerRef = useRef<ReturnType<typeof setInterval> | null>(null);

  const fetchHistory = useCallback(async () => {
    if (transportMode === 'local-mesh') {
      const local = getLocalHistory();
      setHistory(local);
      return local;
    }

    try {
      setLoading(true);
      const res = await fetch(
        `${getApiBaseUrl()}/api/rooms/${encodeURIComponent(roomId)}/history`,
        { cache: 'no-store' }
      );
      if (!res.ok) {
        throw new Error(`HTTP ${res.status}`);
      }
      const data = (await res.json()) as RoomHistoryResponse;
      setHistory(data);
      return data;
    } catch {
      const local = getLocalHistory();
      setHistory(local);
      return local;
    } finally {
      setLoading(false);
    }
  }, [getLocalHistory, roomId, transportMode]);

  useEffect(() => {
    if (isPreviewActive) return;
    const timer = setTimeout(() => {
      void fetchHistory();
    }, transportMode === 'local-mesh' ? 60 : 240);
    return () => clearTimeout(timer);
  }, [fetchHistory, isPreviewActive, liveDocVersion, transportMode]);

  const latestSeqId = history?.latestSeqId ?? 0;
  const currentSeqId = isPreviewActive
    ? (previewState?.seqId ?? latestSeqId)
    : latestSeqId;

  const scrubToSeq = useCallback(
    (targetSeq: number, sourceHistory?: RoomHistoryResponse | null) => {
      const activeHistory = sourceHistory ?? history;
      if (!activeHistory) return;

      const clamped = Math.max(0, Math.min(targetSeq, activeHistory.latestSeqId));
      const reconstructed = reconstructStepWithDiff(
        activeHistory.frames,
        clamped,
        activeHistory.snapshotInterval || 50,
        transportMode === 'local-mesh' ? getLocalCompactedSnapshots() : undefined
      );
      onEnterPreview(reconstructed);
      setCheckpointMeta({
        seqId: reconstructed.seqId,
        baseSnapshotSeqId: reconstructed.baseSnapshotSeqId,
        deltasReplayed: reconstructed.deltasReplayed,
      });

      if (transportMode === 'websocket') {
        void fetch(
          `${getApiBaseUrl()}/api/rooms/${encodeURIComponent(roomId)}/snapshot/${clamped}`,
          { cache: 'no-store' }
        )
          .then(async (res) => {
            if (!res.ok) return;
            const snap = (await res.json()) as {
              seqId: number;
              baseSnapshotSeqId: number;
              deltasReplayed: number;
            };
            setCheckpointMeta({
              seqId: snap.seqId,
              baseSnapshotSeqId: snap.baseSnapshotSeqId,
              deltasReplayed: snap.deltasReplayed,
            });
          })
          .catch(() => {
            // Local frame reconstruction already populated preview
          });
      }
    },
    [getLocalCompactedSnapshots, history, onEnterPreview, roomId, transportMode]
  );

  useEffect(() => {
    if (!isPlaying) {
      if (playTimerRef.current) {
        clearInterval(playTimerRef.current);
        playTimerRef.current = null;
      }
      return;
    }

    playTimerRef.current = setInterval(() => {
      if (!history || history.latestSeqId === 0) {
        setIsPlaying(false);
        return;
      }
      const nextSeq = currentSeqId + 1;
      if (nextSeq > history.latestSeqId) {
        setIsPlaying(false);
        return;
      }
      scrubToSeq(nextSeq, history);
    }, 450);

    return () => {
      if (playTimerRef.current) {
        clearInterval(playTimerRef.current);
        playTimerRef.current = null;
      }
    };
  }, [currentSeqId, history, isPlaying, scrubToSeq]);

  const handleTogglePlay = useCallback(async () => {
    if (isPlaying) {
      setIsPlaying(false);
      return;
    }
    const fresh = history ?? (await fetchHistory());
    if (!fresh || fresh.latestSeqId === 0) return;

    if (!isPreviewActive || currentSeqId >= fresh.latestSeqId) {
      scrubToSeq(0, fresh);
    }
    setIsPlaying(true);
  }, [currentSeqId, fetchHistory, history, isPlaying, isPreviewActive, scrubToSeq]);

  const handleStepBack = useCallback(async () => {
    setIsPlaying(false);
    const fresh = isPreviewActive ? history : await fetchHistory();
    const active = fresh ?? history;
    if (!active || active.latestSeqId === 0) return;

    const base = isPreviewActive ? currentSeqId : active.latestSeqId;
    scrubToSeq(Math.max(0, base - 1), active);
  }, [currentSeqId, fetchHistory, history, isPreviewActive, scrubToSeq]);

  const handleStepForward = useCallback(() => {
    setIsPlaying(false);
    if (!history || !isPreviewActive) return;
    if (currentSeqId >= history.latestSeqId) {
      onExitPreview();
      return;
    }
    scrubToSeq(currentSeqId + 1, history);
  }, [currentSeqId, history, isPreviewActive, onExitPreview, scrubToSeq]);

  const activeFrame = useMemo(() => {
    if (!history || currentSeqId === 0) return null;
    if (isPreviewActive && previewState?.frame) return previewState.frame;
    return history.frames.find((f) => f.seq_id === currentSeqId) ?? null;
  }, [currentSeqId, history, isPreviewActive, previewState]);

  const diffCounts = useMemo(() => {
    if (!isPreviewActive || !previewState) {
      return { added: 0, modified: 0, deleted: 0 };
    }
    return {
      added: previewState.diff.addedNodeIds.size + previewState.diff.addedEdgeIds.size,
      modified: previewState.diff.movedOrEditedNodes.size,
      deleted:
        previewState.diff.deletedNodes.length + previewState.diff.deletedEdges.length,
    };
  }, [isPreviewActive, previewState]);

  const checkpointMarkers = useMemo(() => {
    if (!history || history.latestSeqId <= 0) return [];
    const interval = history.snapshotInterval || 50;
    const markers: number[] = [];
    for (let s = interval; s <= history.latestSeqId; s += interval) {
      markers.push(s);
    }
    return markers;
  }, [history]);

  return (
    <footer
      className={`z-30 shrink-0 border-t px-3 py-2 transition-colors backdrop-blur-md ${
        isPreviewActive
          ? 'border-amber-500/45 bg-amber-950/25'
          : 'border-slate-800/85 bg-slate-950/92'
      }`}
    >
      <div className="flex flex-wrap items-center justify-between gap-3">
        {/* Left: Playback & Step Controls */}
        <div className="flex items-center gap-1.5">
          <div
            className={`flex items-center gap-1.5 rounded-lg border px-2 py-1 text-[11px] font-semibold ${
              isPreviewActive
                ? 'border-amber-400/50 bg-amber-500/20 text-amber-200'
                : 'border-slate-800 bg-slate-900 text-slate-300'
            }`}
          >
            {isPreviewActive ? (
              <>
                <Eye className="h-3.5 w-3.5 text-amber-300" />
                <span>TIME-TRAVEL</span>
              </>
            ) : (
              <>
                <History className="h-3.5 w-3.5 text-cyan-400" />
                <span>TIMELINE</span>
              </>
            )}
          </div>

          <button
            type="button"
            onClick={() => {
              setIsPlaying(false);
              scrubToSeq(0);
            }}
            disabled={latestSeqId === 0}
            className="rounded-lg border border-slate-800 bg-slate-900/90 p-1.5 text-slate-300 transition hover:border-slate-700 hover:bg-slate-800 disabled:opacity-40"
            title="Jump to Genesis (seq 0)"
          >
            <SkipBack className="h-3.5 w-3.5" />
          </button>

          <button
            type="button"
            onClick={() => void handleStepBack()}
            disabled={latestSeqId === 0 || (isPreviewActive && currentSeqId === 0)}
            className="flex items-center gap-1 rounded-lg border border-slate-800 bg-slate-900/90 px-2 py-1 text-xs font-medium text-slate-200 transition hover:border-slate-700 hover:bg-slate-800 disabled:opacity-40"
            title="Step Back 1 CRDT delta frame"
          >
            <ChevronLeft className="h-3.5 w-3.5" />
            <span className="hidden sm:inline">Step-Back</span>
          </button>

          <button
            type="button"
            onClick={() => void handleTogglePlay()}
            disabled={latestSeqId === 0}
            className={`flex items-center gap-1 rounded-lg border px-2.5 py-1 text-xs font-semibold transition disabled:opacity-40 ${
              isPlaying
                ? 'border-cyan-400/60 bg-cyan-500/25 text-cyan-100'
                : 'border-cyan-500/35 bg-cyan-500/15 text-cyan-200 hover:bg-cyan-500/25'
            }`}
            title={isPlaying ? 'Pause historical replay' : 'Play full CRDT revision timeline'}
          >
            {isPlaying ? (
              <>
                <Pause className="h-3.5 w-3.5" />
                <span>Pause</span>
              </>
            ) : (
              <>
                <Play className="h-3.5 w-3.5" />
                <span>Play</span>
              </>
            )}
          </button>

          <button
            type="button"
            onClick={handleStepForward}
            disabled={!isPreviewActive}
            className="rounded-lg border border-slate-800 bg-slate-900/90 p-1.5 text-slate-300 transition hover:border-slate-700 hover:bg-slate-800 disabled:opacity-40"
            title="Step Forward 1 CRDT delta frame"
          >
            <ChevronRight className="h-3.5 w-3.5" />
          </button>

          <button
            type="button"
            onClick={() => void fetchHistory()}
            className="rounded-lg border border-slate-800 bg-slate-900/90 p-1.5 text-slate-400 transition hover:border-slate-700 hover:text-slate-200"
            title="Refresh room delta history"
          >
            <RefreshCw className={`h-3.5 w-3.5 ${loading ? 'animate-spin text-cyan-400' : ''}`} />
          </button>
        </div>

        {/* Center: Git-Like Timeline Slider + Commit Metadata */}
        <div className="flex flex-1 min-w-[220px] flex-col gap-1">
          <div className="relative flex items-center gap-2.5">
            <span className="font-mono text-[11px] font-semibold text-cyan-300 shrink-0">
              r{String(currentSeqId).padStart(3, '0')}/{String(latestSeqId).padStart(3, '0')}
            </span>

            <div className="relative flex-1 flex items-center">
              <input
                type="range"
                min={0}
                max={Math.max(1, latestSeqId)}
                step={1}
                disabled={latestSeqId === 0}
                value={currentSeqId}
                onChange={(e) => {
                  setIsPlaying(false);
                  const val = Number(e.target.value);
                  if (val >= latestSeqId && !isPreviewActive) return;
                  scrubToSeq(val);
                }}
                className="w-full h-1.5 cursor-pointer appearance-none rounded-full bg-slate-800 accent-cyan-400 disabled:cursor-not-allowed disabled:opacity-40"
              />

              {latestSeqId > 0 &&
                checkpointMarkers.map((snapSeq) => {
                  const pct = (snapSeq / latestSeqId) * 100;
                  return (
                    <span
                      key={snapSeq}
                      style={{ left: `${pct}%` }}
                      className="pointer-events-none absolute -top-2 -translate-x-1/2 text-cyan-400"
                      title={`Compacted Binary Snapshot Checkpoint @ seq #${snapSeq}`}
                    >
                      <Diamond className="h-2.5 w-2.5 fill-cyan-400/40" />
                    </span>
                  );
                })}
            </div>
          </div>

          <div className="flex flex-wrap items-center justify-between gap-2 text-[10px] text-slate-400">
            <div className="flex items-center gap-2 min-w-0 truncate">
              <span className="inline-flex items-center gap-1 font-mono text-slate-300">
                <GitCommitHorizontal className="h-3 w-3 text-cyan-400" />
                {shortRevisionHash(currentSeqId, activeFrame?.binary_update_base64)}
              </span>

              {latestSeqId === 0 ? (
                <span className="text-slate-500">
                  No commits yet — add, drag, or generate components to record CRDT deltas
                </span>
              ) : currentSeqId === 0 ? (
                <span className="text-slate-400">Genesis empty architecture workspace</span>
              ) : (
                <>
                  <span className="rounded bg-slate-900 px-1.5 py-0.2 font-medium text-slate-300">
                    {activeFrame?.actor ?? 'peer'}
                  </span>
                  <span className="truncate text-slate-400">
                    {activeFrame?.action_summary ?? 'CRDT delta'}
                  </span>
                  <span className="hidden lg:inline-flex items-center gap-1 text-slate-500 font-mono">
                    <Clock className="h-2.5 w-2.5" />
                    {formatShortTime(activeFrame?.timestamp)}
                  </span>
                </>
              )}
            </div>

            {isPreviewActive && previewState && (
              <div className="flex items-center gap-1.5 shrink-0 font-mono">
                {diffCounts.added > 0 && (
                  <span className="rounded bg-emerald-500/20 border border-emerald-500/40 px-1.5 py-0.2 text-emerald-300">
                    +{diffCounts.added} added
                  </span>
                )}
                {diffCounts.modified > 0 && (
                  <span className="rounded bg-amber-500/20 border border-amber-500/40 px-1.5 py-0.2 text-amber-300">
                    ↻{diffCounts.modified} changed
                  </span>
                )}
                {diffCounts.deleted > 0 && (
                  <span className="rounded bg-rose-500/20 border border-rose-500/40 px-1.5 py-0.2 text-rose-300">
                    −{diffCounts.deleted} deleted
                  </span>
                )}
                {checkpointMeta && checkpointMeta.seqId === currentSeqId && (
                  <span className="hidden xl:inline text-slate-500">
                    snap@{checkpointMeta.baseSnapshotSeqId} +{checkpointMeta.deltasReplayed}Δ
                  </span>
                )}
              </div>
            )}
          </div>
        </div>

        {/* Right: Restore Revision Forward CRDT Patch & Exit Preview */}
        {isPreviewActive && previewState && (
          <div className="flex items-center gap-1.5 shrink-0">
            <button
              type="button"
              onClick={() => {
                setIsPlaying(false);
                onRestoreRevision(previewState);
              }}
              className="flex items-center gap-1.5 rounded-lg border border-emerald-400/60 bg-emerald-500/20 px-3 py-1.5 text-xs font-semibold text-emerald-200 shadow-[0_0_16px_rgba(16,185,129,0.22)] transition hover:bg-emerald-500/30"
              title="Applies a forward CRDT transaction restoring this exact revision across all peers"
            >
              <RotateCcw className="h-3.5 w-3.5 text-emerald-300" />
              <span>Restore This Revision</span>
            </button>

            <button
              type="button"
              onClick={() => {
                setIsPlaying(false);
                onExitPreview();
              }}
              className="flex items-center gap-1 rounded-lg border border-slate-700 bg-slate-900 px-2.5 py-1.5 text-xs font-medium text-slate-200 transition hover:bg-slate-800"
              title="Exit read-only Time-Travel Preview and return to live collaborative head"
            >
              <X className="h-3.5 w-3.5" />
              <span>Exit Preview</span>
            </button>
          </div>
        )}
      </div>
    </footer>
  );
}
