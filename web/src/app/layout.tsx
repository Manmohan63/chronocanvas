import type { Metadata } from 'next';
import './globals.css';

export const metadata: Metadata = {
  title: 'ChronoCanvas — Distributed CRDT System Architecture Studio',
  description:
    'Local-first collaborative system architecture workspace powered by Yjs CRDTs, IndexedDB offline persistence, and real-time WebSocket synchronization.',
};

export default function RootLayout({
  children,
}: Readonly<{
  children: React.ReactNode;
}>) {
  return (
    <html lang="en" className="dark">
      <body className="antialiased selection:bg-cyan-500/30 selection:text-cyan-100">
        {children}
      </body>
    </html>
  );
}
