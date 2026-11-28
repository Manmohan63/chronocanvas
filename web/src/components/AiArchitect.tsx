'use client';

import React, { useCallback, useEffect, useRef, useState } from 'react';
import {
  Bot,
  CheckCircle2,
  Command,
  CornerDownLeft,
  Globe2,
  KeyRound,
  Loader2,
  RotateCcw,
  Sparkles,
  Wallet,
  X,
} from 'lucide-react';

import {
  getApiBaseUrl,
  type CanvasEdge,
  type CanvasNode,
} from '@/lib/crdt';

export interface AiArchitectPreset {
  title:
    | 'Scalable RAG Pipeline'
    | 'Event-Driven Payment System'
    | 'Multi-Region Read Replica'
    | 'Zero-Trust API Gateway';
  prompt: string;
  subtitle: string;
  Icon: React.ComponentType<{ className?: string }>;
  accent: string;
}

export const AI_ARCHITECT_PRESETS: readonly AiArchitectPreset[] = [
  {
    title: 'Scalable RAG Pipeline',
    prompt:
      'Design a Scalable RAG Pipeline with semantic Redis query cache, pgvector knowledge base, async Kafka document ingestion, and split Embedding + Synthesis LLM worker pools.',
    subtitle: 'Semantic Cache · pgvector · GPU Pools',
    Icon: Sparkles,
    accent: 'text-fuchsia-300 border-fuchsia-500/30 bg-fuchsia-500/10 hover:border-fuchsia-400/60',
  },
  {
    title: 'Event-Driven Payment System',
    prompt:
      'Design an Event-Driven Payment System with Redis idempotency locks, serializable double-entry PostgreSQL ledger, Kafka CDC outbox, real-time ML fraud scorer, and settlement dead-letter queue.',
    subtitle: 'Idempotency · Outbox · Settlement DLQ',
    Icon: Wallet,
    accent: 'text-emerald-300 border-emerald-500/30 bg-emerald-500/10 hover:border-emerald-400/60',
  },
  {
    title: 'Multi-Region Read Replica',
    prompt:
      'Design a Multi-Region Read Replica architecture across us-east-1 and eu-central-1 with Anycast GeoDNS load balancing, WAL CDC replication, causal LSN reads, and regional Redis cache.',
    subtitle: 'Anycast GeoDNS · WAL Stream · EU Reads',
    Icon: Globe2,
    accent: 'text-sky-300 border-sky-500/30 bg-sky-500/10 hover:border-sky-400/60',
  },
  {
    title: 'Zero-Trust API Gateway',
    prompt:
      'Design a Zero-Trust API Gateway and SPIFFE mTLS service mesh with Redis sliding-window rate limiting + JTI revocation, OPA policy decision engine, RLS PostgreSQL vault, and SIEM audit stream.',
    subtitle: 'SPIFFE mTLS · OPA AuthZ · SIEM Stream',
    Icon: KeyRound,
    accent: 'text-cyan-300 border-cyan-500/30 bg-cyan-500/10 hover:border-cyan-400/60',
  },
] as const;

interface AiArchitectApiResponse {
  roomId: string;
  actor: string;
  source: 'gemini' | 'deterministic-fallback';
  summary: string;
  preSeqId: number;
  postSeqId: number;
  stepsApplied: number;
  operations: {
    add_nodes: Array<{ id: string; kind: string; label: string }>;
    add_edges: Array<{ id: string; source: string; target: string; label: string }>;
    annotate: Array<{ target_node_id?: string; badge?: string; note: string }>;
  };
}

export interface AiArchitectProps {
  roomId: string;
  disabled?: boolean;
  compact?: boolean;
  getCurrentSnapshot: () => { nodes: CanvasNode[]; edges: CanvasEdge[] };
  onUndoSnapshot: (snapshot: { nodes: CanvasNode[]; edges: CanvasEdge[] }) => void;
}

/**
 * Floating `Cmd+K` / `Ctrl+K` AI System Architect Copilot command bar (`AiArchitect.tsx`).
 * Dispatches natural-language prompts + current canvas JSON topology to
 * `POST /api/rooms/:roomId/ai-architect`, streaming `AI-Architect` graph mutations
 * node-by-node directly through the room's server-side `Y.Doc`.
 */
export default function AiArchitect({
  roomId,
  disabled = false,
  compact = false,
  getCurrentSnapshot,
  onUndoSnapshot,
}: AiArchitectProps) {
  const [open, setOpen] = useState(false);
  const [prompt, setPrompt] = useState('');
  const [submitting, setSubmitting] = useState(false);
  const [errorMsg, setErrorMsg] = useState<string | null>(null);
  const [lastResult, setLastResult] = useState<AiArchitectApiResponse | null>(null);
  const [undoSnapshot, setUndoSnapshot] = useState<{
    nodes: CanvasNode[];
    edges: CanvasEdge[];
  } | null>(null);

  const inputRef = useRef<HTMLInputElement | null>(null);

  // Global Cmd+K / Ctrl+K keyboard shortcut
  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent): void => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === 'k') {
        e.preventDefault();
        if (!disabled) {
          setOpen((prev) => !prev);
          setErrorMsg(null);
        }
      } else if (e.key === 'Escape' && open && !submitting) {
        setOpen(false);
      }
    };
    window.addEventListener('keydown', onKeyDown);
    return () => window.removeEventListener('keydown', onKeyDown);
  }, [disabled, open, submitting]);

  useEffect(() => {
    if (open) {
      const id = setTimeout(() => inputRef.current?.focus(), 20);
      return () => clearTimeout(id);
    }
  }, [open]);

  const executeArchitectPrompt = useCallback(
    async (targetPrompt: string) => {
      const trimmed = targetPrompt.trim();
      if (!trimmed || submitting) return;

      const snapshotBeforeAi = getCurrentSnapshot();
      setSubmitting(true);
      setErrorMsg(null);

      try {
        const res = await fetch(
          `${getApiBaseUrl()}/api/rooms/${encodeURIComponent(roomId)}/ai-architect`,
          {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
              prompt: trimmed,
              canvasState: snapshotBeforeAi,
            }),
          }
        );

        if (!res.ok) {
          const errPayload = (await res.json().catch(() => ({}))) as { error?: string };
          throw new Error(errPayload.error ?? `Server returned HTTP ${res.status}`);
        }

        const data = (await res.json()) as AiArchitectApiResponse;
        setLastResult(data);
        setUndoSnapshot(snapshotBeforeAi);
        setPrompt('');
        setOpen(false);
      } catch (err) {
        setErrorMsg(
          err instanceof Error
            ? `${err.message} (Ensure /server is running on port 4000)`
            : 'Failed to reach AI-Architect endpoint'
        );
      } finally {
        setSubmitting(false);
      }
    },
    [getCurrentSnapshot, roomId, submitting]
  );

  const handleFormSubmit = useCallback(
    (e: React.FormEvent) => {
      e.preventDefault();
      void executeArchitectPrompt(prompt);
    },
    [executeArchitectPrompt, prompt]
  );

  return (
    <>
      {/* Top-Bar Trigger Button + Quick Undo Pill */}
      <div className="flex items-center gap-1.5">
        <button
          type="button"
          disabled={disabled}
          onClick={() => {
            setOpen((prev) => !prev);
            setErrorMsg(null);
          }}
          className="flex items-center gap-1.5 rounded-lg border border-fuchsia-500/45 bg-gradient-to-r from-fuchsia-500/20 via-violet-500/20 to-cyan-500/20 px-2.5 py-1.5 text-xs font-semibold text-fuchsia-100 shadow-[0_0_16px_rgba(217,70,239,0.18)] transition hover:border-fuchsia-400 hover:from-fuchsia-500/30 hover:to-cyan-500/30 disabled:opacity-40"
          title="Open AI System Architect Copilot (Cmd+K / Ctrl+K)"
        >
          <Bot className="h-3.5 w-3.5 text-fuchsia-300" />
          <span>{compact ? 'AI Architect' : 'AI Architect'}</span>
          <kbd className="hidden sm:inline-flex items-center gap-0.5 rounded border border-fuchsia-400/35 bg-slate-950/80 px-1.5 py-0.2 font-mono text-[10px] text-fuchsia-200">
            <Command className="h-2.5 w-2.5" />K
          </kbd>
        </button>

        {undoSnapshot && !disabled && (
          <button
            type="button"
            onClick={() => {
              onUndoSnapshot(undoSnapshot);
              setUndoSnapshot(null);
              setLastResult(null);
            }}
            className="flex items-center gap-1 rounded-lg border border-violet-500/40 bg-violet-950/50 px-2 py-1.5 text-[11px] font-medium text-violet-200 transition hover:bg-violet-900/60"
            title="Revert the last AI-Architect generation via a forward CRDT patch"
          >
            <RotateCcw className="h-3 w-3 text-violet-300" />
            <span className="hidden xl:inline">Undo AI</span>
          </button>
        )}
      </div>

      {/* Subtle Post-Generation Architect Summary Banner */}
      {lastResult && !open && (
        <div className="fixed bottom-16 left-1/2 z-40 flex -translate-x-1/2 items-center gap-2.5 rounded-2xl border border-fuchsia-500/40 bg-slate-950/92 px-3.5 py-2 text-xs text-slate-200 shadow-[0_0_28px_rgba(192,132,252,0.22)] backdrop-blur-xl max-w-xl">
          <CheckCircle2 className="h-4 w-4 shrink-0 text-fuchsia-300" />
          <div className="min-w-0">
            <div className="flex items-center gap-2 font-semibold text-fuchsia-200">
              <span>AI-Architect</span>
              <span className="rounded bg-fuchsia-500/20 px-1.5 py-0.2 font-mono text-[10px] text-fuchsia-300">
                +{lastResult.operations.add_nodes.length}N · +{lastResult.operations.add_edges.length}E · seq #{lastResult.preSeqId + 1}..#{lastResult.postSeqId}
              </span>
            </div>
            <p className="truncate text-[11px] text-slate-400">{lastResult.summary}</p>
          </div>
          {undoSnapshot && (
            <button
              type="button"
              onClick={() => {
                onUndoSnapshot(undoSnapshot);
                setUndoSnapshot(null);
                setLastResult(null);
              }}
              className="shrink-0 rounded-lg border border-slate-700 bg-slate-900 px-2 py-1 text-[11px] font-medium text-slate-200 hover:border-fuchsia-400/50 hover:text-white"
            >
              Undo
            </button>
          )}
          <button
            type="button"
            onClick={() => setLastResult(null)}
            className="shrink-0 rounded p-0.5 text-slate-500 hover:text-slate-200"
            title="Dismiss"
          >
            <X className="h-3.5 w-3.5" />
          </button>
        </div>
      )}

      {/* Floating Cmd+K Command Palette (translucent top placement so live canvas assembly stays visible!) */}
      {open && (
        <div
          className={`fixed inset-0 z-50 flex items-start justify-center pt-16 px-4 transition ${
            submitting ? 'bg-slate-950/15 pointer-events-none' : 'bg-slate-950/55 backdrop-blur-[2px]'
          }`}
          onClick={() => {
            if (!submitting) setOpen(false);
          }}
        >
          <div
            onClick={(e) => e.stopPropagation()}
            className="pointer-events-auto w-full max-w-2xl overflow-hidden rounded-2xl border border-fuchsia-500/40 bg-slate-950/95 shadow-[0_24px_70px_rgba(0,0,0,0.85),0_0_40px_rgba(192,132,252,0.18)] backdrop-blur-xl"
          >
            {/* Command Input Row */}
            <form
              onSubmit={handleFormSubmit}
              className="flex items-center gap-2.5 border-b border-slate-800/90 px-4 py-3"
            >
              {submitting ? (
                <Loader2 className="h-4 w-4 shrink-0 animate-spin text-fuchsia-400" />
              ) : (
                <Bot className="h-4 w-4 shrink-0 text-fuchsia-400" />
              )}

              <input
                ref={inputRef}
                type="text"
                disabled={submitting}
                value={prompt}
                onChange={(e) => setPrompt(e.target.value)}
                placeholder='Describe an architecture (e.g. "Design a rate-limited webhook ingestion pipeline with dead-letter queue")...'
                className="flex-1 bg-transparent text-sm text-slate-100 placeholder-slate-500 outline-none disabled:opacity-60"
              />

              <button
                type="submit"
                disabled={submitting || prompt.trim().length === 0}
                className="inline-flex items-center gap-1.5 rounded-lg border border-fuchsia-400/50 bg-fuchsia-500/20 px-3 py-1.5 text-xs font-semibold text-fuchsia-100 transition hover:bg-fuchsia-500/30 disabled:opacity-40"
              >
                <span>{submitting ? 'Assembling Live...' : 'Generate'}</span>
                <CornerDownLeft className="h-3.5 w-3.5" />
              </button>

              <button
                type="button"
                disabled={submitting}
                onClick={() => setOpen(false)}
                className="rounded-lg p-1 text-slate-400 hover:bg-slate-800 hover:text-slate-200"
                title="Close (Esc)"
              >
                <X className="h-4 w-4" />
              </button>
            </form>

            {/* Live Streaming Banner while AI-Architect mutates server Y.Doc node-by-node */}
            {submitting ? (
              <div className="flex items-center justify-between gap-3 bg-fuchsia-950/30 px-4 py-3 text-xs text-fuchsia-200">
                <div className="flex items-center gap-2">
                  <span className="h-2 w-2 rounded-full bg-fuchsia-400 animate-ping" />
                  <span>
                    <strong>AI-Architect</strong> is streaming CRDT nodes, directed edges, and
                    annotations live into the room&apos;s <code className="font-mono">Y.Doc</code>
                    — watch the canvas below!
                  </span>
                </div>
              </div>
            ) : (
              <div className="p-3.5">
                {errorMsg && (
                  <div className="mb-3 rounded-xl border border-rose-500/40 bg-rose-950/40 px-3 py-2 text-xs text-rose-200">
                    {errorMsg}
                  </div>
                )}

                <div className="mb-2 flex items-center justify-between text-[10px] font-semibold uppercase tracking-wider text-slate-400 px-1">
                  <span>One-Click Architecture Blueprints</span>
                  <span className="font-mono text-slate-500">
                    Actor: AI-Architect · Full Time-Travel Support
                  </span>
                </div>

                {/* 4 One-Click Architecture Presets */}
                <div className="grid grid-cols-1 sm:grid-cols-2 gap-2">
                  {AI_ARCHITECT_PRESETS.map((preset) => {
                    const PresetIcon = preset.Icon;
                    return (
                      <button
                        key={preset.title}
                        type="button"
                        onClick={() => {
                          setPrompt(preset.prompt);
                          void executeArchitectPrompt(preset.prompt);
                        }}
                        className={`group flex items-start gap-2.5 rounded-xl border p-2.5 text-left transition ${preset.accent}`}
                      >
                        <div className="mt-0.5 flex h-7 w-7 shrink-0 items-center justify-center rounded-lg border border-white/10 bg-slate-950/80">
                          <PresetIcon className="h-3.5 w-3.5" />
                        </div>
                        <div className="min-w-0">
                          <div className="text-xs font-semibold text-slate-100 group-hover:text-white">
                            {preset.title}
                          </div>
                          <div className="mt-0.5 font-mono text-[10px] text-slate-400 truncate">
                            {preset.subtitle}
                          </div>
                        </div>
                      </button>
                    );
                  })}
                </div>
              </div>
            )}
          </div>
        </div>
      )}
    </>
  );
}
