'use client';

import React from 'react';
import {
  CheckCircle2,
  Flame,
  Gauge,
  GitMerge,
  HardDrive,
  Radio,
  Wifi,
  WifiOff,
  X,
} from 'lucide-react';
import type { NetworkChaosTelemetry, StateVectorMergeReport } from '@/lib/crdt';

export interface NetworkSimProps {
  telemetry: NetworkChaosTelemetry;
  peerLabel: string;
  compact?: boolean;
  onToggleWifiDrop: () => void;
  onToggleJitter: () => void;
  onDismissMergeReport: () => void;
}

/**
 * Top-bar "Chaos & Offline Lab" control panel for live distributed-systems demos:
 *   a) "Simulate Wi-Fi Drop" toggle: severs WebSocket transport while keeping `y-indexeddb`
 *      active, displaying `"Offline — Edits Queued Locally (N ops)"`.
 *   b) "Inject 300ms Network Jitter" toggle: routes WebSocket frames through a FIFO latency
 *      pipe to showcase 0ms optimistic local CRDT responsiveness under WAN degradation.
 */
export default function NetworkSim({
  telemetry,
  peerLabel,
  compact = false,
  onToggleWifiDrop,
  onToggleJitter,
  onDismissMergeReport,
}: NetworkSimProps) {
  return (
    <div className="flex items-center gap-1.5">
      {/* Chaos & Offline Lab Control Pill */}
      <div className="flex items-center gap-1 rounded-xl border border-slate-800/90 bg-slate-900/90 px-2 py-1 shadow-inner">
        <span
          className="hidden 2xl:inline-flex items-center gap-1 pr-1.5 mr-0.5 border-r border-slate-800 text-[10px] font-semibold uppercase tracking-wider text-slate-400"
          title={`Chaos & Offline Lab (${peerLabel})`}
        >
          <Flame className="h-3 w-3 text-orange-400" />
          <span>Chaos Lab</span>
        </span>

        {/* (a) Simulate Wi-Fi Drop Toggle */}
        <button
          type="button"
          onClick={onToggleWifiDrop}
          className={`flex items-center gap-1.5 rounded-lg border px-2 py-1 text-[11px] font-medium transition ${
            telemetry.wifiDropped
              ? 'border-amber-400/60 bg-amber-500/20 text-amber-200 shadow-[0_0_14px_rgba(251,191,36,0.18)] hover:bg-amber-500/30'
              : 'border-slate-700/70 bg-slate-950/80 text-slate-300 hover:border-amber-500/40 hover:text-amber-200'
          }`}
          title="Cuts WebSocket connection while keeping local IndexedDB persistence active"
        >
          {telemetry.wifiDropped ? (
            <>
              <Wifi className="h-3.5 w-3.5 text-emerald-400" />
              <span>Reconnect Wi-Fi</span>
            </>
          ) : (
            <>
              <WifiOff className="h-3.5 w-3.5 text-amber-400" />
              <span>{compact ? 'Wi-Fi Drop' : 'Simulate Wi-Fi Drop'}</span>
            </>
          )}
        </button>

        {/* (b) Inject 300ms Network Jitter Toggle */}
        <button
          type="button"
          onClick={onToggleJitter}
          className={`flex items-center gap-1.5 rounded-lg border px-2 py-1 text-[11px] font-medium transition ${
            telemetry.jitterEnabled
              ? 'border-fuchsia-400/60 bg-fuchsia-500/20 text-fuchsia-200 shadow-[0_0_14px_rgba(232,121,249,0.2)] hover:bg-fuchsia-500/30'
              : 'border-slate-700/70 bg-slate-950/80 text-slate-300 hover:border-fuchsia-500/40 hover:text-fuchsia-200'
          }`}
          title="Injects 300ms (+/- 60ms) FIFO network jitter on WebSocket sync frames while local UI stays 0ms optimistic"
        >
          <Gauge
            className={`h-3.5 w-3.5 ${
              telemetry.jitterEnabled ? 'text-fuchsia-300 animate-pulse' : 'text-fuchsia-400'
            }`}
          />
          <span>
            {compact ? '300ms Jitter' : 'Inject 300ms Network Jitter'}
          </span>
          {telemetry.jitterEnabled && telemetry.inFlightFrames > 0 && (
            <span className="rounded-full bg-fuchsia-400/25 px-1.5 py-0.2 font-mono text-[10px] text-fuchsia-100">
              {telemetry.inFlightFrames}
            </span>
          )}
        </button>
      </div>

      {/* Prominent Queued Offline Edits Badge when Wi-Fi is dropped */}
      {telemetry.wifiDropped && (
        <div className="flex items-center gap-1.5 rounded-xl border border-amber-400/50 bg-amber-500/15 px-2.5 py-1 text-[11px] font-semibold text-amber-200 shadow-[0_0_18px_rgba(245,158,11,0.16)] animate-pulse">
          <HardDrive className="h-3.5 w-3.5 text-amber-300 shrink-0" />
          <span className="whitespace-nowrap">
            Offline — Edits Queued Locally ({telemetry.queuedOfflineOps}{' '}
            {telemetry.queuedOfflineOps === 1 ? 'op' : 'ops'})
          </span>
        </div>
      )}

      {/* Subtle Jitter Telemetry Pill when active */}
      {!telemetry.wifiDropped && telemetry.jitterEnabled && (
        <div className="hidden xl:flex items-center gap-1.5 rounded-full border border-fuchsia-500/35 bg-fuchsia-950/40 px-2.5 py-1 font-mono text-[10px] text-fuchsia-200">
          <Radio className="h-3 w-3 text-fuchsia-400 animate-ping" />
          <span>
            RTT ~{telemetry.lastSimulatedDelayMs ?? telemetry.jitterBaseMs}ms · UI 0ms
          </span>
        </div>
      )}

      {/* Floating Binary State-Vector Diff Merge Visualizer Toast on Reconnection */}
      {telemetry.mergeReport && (
        <StateVectorMergeOverlay
          report={telemetry.mergeReport}
          onDismiss={onDismissMergeReport}
        />
      )}
    </div>
  );
}

function StateVectorMergeOverlay({
  report,
  onDismiss,
}: {
  report: StateVectorMergeReport;
  onDismiss: () => void;
}) {
  return (
    <div className="fixed top-16 left-1/2 z-50 -translate-x-1/2 pointer-events-auto">
      <div className="relative overflow-hidden rounded-2xl border border-emerald-400/50 bg-slate-950/95 px-4 py-3 text-slate-100 shadow-[0_0_36px_rgba(16,185,129,0.28)] backdrop-blur-xl min-w-[360px] max-w-[540px]">
        {/* Animated gradient merge beam */}
        <div className="absolute inset-x-0 top-0 h-0.5 bg-gradient-to-r from-cyan-400 via-emerald-400 to-fuchsia-400 animate-pulse" />

        <div className="flex items-start justify-between gap-3">
          <div className="flex items-center gap-2">
            <div className="flex h-8 w-8 shrink-0 items-center justify-center rounded-xl border border-emerald-400/40 bg-emerald-500/15 text-emerald-300">
              <GitMerge className="h-4 w-4" />
            </div>
            <div>
              <div className="flex items-center gap-1.5 text-xs font-semibold text-emerald-300">
                <CheckCircle2 className="h-3.5 w-3.5" />
                <span>Binary State-Vector Diff Merged Seamlessly</span>
              </div>
              <p className="mt-0.5 text-[11px] text-slate-400">
                Yjs SyncStep1 ⇄ SyncStep2 converged with 0 conflicts
              </p>
            </div>
          </div>

          <button
            type="button"
            onClick={onDismiss}
            className="rounded-lg p-1 text-slate-400 hover:bg-slate-800 hover:text-slate-200"
            title="Dismiss merge report"
          >
            <X className="h-3.5 w-3.5" />
          </button>
        </div>

        {/* Visual Binary Vector Pipeline */}
        <div className="mt-2.5 grid grid-cols-3 gap-2 rounded-xl border border-slate-800/90 bg-slate-900/75 p-2 font-mono text-[10px]">
          <div className="rounded-lg bg-slate-950/80 px-2 py-1.5 border border-cyan-500/25">
            <div className="text-slate-500">STATE VECTOR</div>
            <div className="mt-0.5 text-cyan-300 font-semibold">
              {report.stateVectorBytes}B frontier
            </div>
          </div>
          <div className="rounded-lg bg-slate-950/80 px-2 py-1.5 border border-amber-500/25">
            <div className="text-slate-500">LOCAL QUEUE FLUSH</div>
            <div className="mt-0.5 text-amber-300 font-semibold">
              {report.queuedOpsMerged} ops · {report.outboundDeltaBytes}B
            </div>
          </div>
          <div className="rounded-lg bg-slate-950/80 px-2 py-1.5 border border-emerald-500/25">
            <div className="text-slate-500">PEER DIFF MERGED</div>
            <div className="mt-0.5 text-emerald-300 font-semibold">
              +{report.inboundDiffBytes}B · {report.convergedNodes}N/{report.convergedEdges}E
            </div>
          </div>
        </div>
      </div>
    </div>
  );
}
