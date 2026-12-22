'use client';

import React, { Suspense, useMemo, useState } from 'react';
import { useSearchParams } from 'next/navigation';
import CanvasBoard from '@/components/CanvasBoard';

function ChronoCanvasWorkspaceShell() {
  const searchParams = useSearchParams();

  const roomId = searchParams.get('room') ?? 'chronocanvas-main';
  const peerSlot = searchParams.get('peer') ?? '1';
  const isEmbeddedSplitChild = searchParams.get('embed') === '1';

  const [splitScreenOpen, setSplitScreenOpen] = useState(false);

  const embeddedPeerUrl = useMemo(() => {
    const params = new URLSearchParams();
    params.set('room', roomId);
    params.set('peer', peerSlot === '2' ? '3' : '2');
    params.set('embed', '1');
    const basePath = (process.env.NEXT_PUBLIC_BASE_PATH ?? '').replace(/\/+$/, '');
    return `${basePath}/?${params.toString()}`;
  }, [roomId, peerSlot]);

  if (isEmbeddedSplitChild) {
    return (
      <main className="h-screen w-screen overflow-hidden bg-[#06080d]">
        <CanvasBoard
          roomId={roomId}
          peerSlot={peerSlot}
          isEmbeddedSplitChild
        />
      </main>
    );
  }

  return (
    <main className="flex h-screen w-screen overflow-hidden bg-[#06080d]">
      {/* Primary Client Viewport (stays continuously mounted when Split-Screen toggles) */}
      <section
        className={`h-full min-w-0 transition-all duration-200 ${
          splitScreenOpen ? 'w-1/2 border-r-2 border-cyan-500/30' : 'w-full'
        }`}
      >
        <CanvasBoard
          roomId={roomId}
          peerSlot={peerSlot}
          splitScreenActive={splitScreenOpen}
          onToggleSplitScreen={() => setSplitScreenOpen((prev) => !prev)}
        />
      </section>

      {/* Embedded Side-by-Side Second Client (?peer=2) for Live Multi-User Demo */}
      {splitScreenOpen && (
        <section className="relative h-full w-1/2 min-w-0 bg-[#06080d]">
          <iframe
            title="ChronoCanvas Split-Screen Peer 2"
            src={embeddedPeerUrl}
            className="h-full w-full border-0"
          />
        </section>
      )}
    </main>
  );
}

export default function HomePage() {
  return (
    <Suspense
      fallback={
        <div className="flex h-screen w-screen items-center justify-center bg-[#06080d] text-xs font-mono text-slate-400">
          Initializing ChronoCanvas CRDT Engine...
        </div>
      }
    >
      <ChronoCanvasWorkspaceShell />
    </Suspense>
  );
}
