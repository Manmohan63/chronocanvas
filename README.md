# ChronoCanvas ⚡

[![TypeScript](https://img.shields.io/badge/TypeScript-5.7-3178C6?logo=typescript&logoColor=white)](https://www.typescriptlang.org/)
[![Next.js 14](https://img.shields.io/badge/Next.js-14_App_Router-000000?logo=next.js&logoColor=white)](https://nextjs.org/)
[![Yjs CRDT](https://img.shields.io/badge/CRDT-Yjs_%2B_y--protocols-00B4D8)](https://docs.yjs.dev/)
[![WebSockets](https://img.shields.io/badge/Sync-Binary_WebSockets-10B981)](./server/src/syncEngine.ts)
[![Redis & PostgreSQL](https://img.shields.io/badge/Scale-Redis_%2B_PostgreSQL_%2B_SQLite-DC382D?logo=redis&logoColor=white)](./server/src/storage.ts)
[![AI Copilot](https://img.shields.io/badge/AI_Copilot-Gemini_%2B_Fallback-C084FC)](./server/src/aiArchitect.ts)

**ChronoCanvas** is a **local-first, distributed CRDT system-architecture workspace** combining real-time binary **Yjs** multiplayer collaboration, **`y-indexeddb`** zero-latency offline persistence, **Git-like Time-Travel revision scrubbing**, an interactive **Network Chaos & Offline Lab**, and a live **`Cmd+K` AI System Architect** that streams components directly into the room's authoritative `Y.Doc`.

> 📖 **Deep-Dive Docs:** [System Architecture & CRDT Internals (`docs/ARCHITECTURE.md`)](./docs/ARCHITECTURE.md)

---

## ✨ Signature Capabilities

| Pillar | What It Does |
| :--- | :--- |
| **Local-First Yjs CRDT Engine** | Per-field nested `Y.Map` document model (`nodes`, `edges`) wired simultaneously to `y-indexeddb` and binary `y-protocols/sync` (`SyncStep1`, `SyncStep2`, incremental varint deltas) + `y-protocols/awareness` multiplayer cursors and selection rings. |
| **Split-Screen Peer Demo** | One-click top-bar toggle mounts a side-by-side embedded second peer (`?peer=2`) with an isolated `Y.Doc`, IndexedDB replica, and WebSocket stream so a single presenter can demonstrate concurrent multi-user conflicts in one window. |
| **Chaos & Offline Lab (`NetworkSim.tsx`)** | Toggle **Simulate Wi-Fi Drop** (queues edits in IndexedDB with a live `Offline — Edits Queued Locally (N ops)` counter and animates binary State-Vector diff reconciliation on reconnect) or **Inject 300ms Network Jitter** (FIFO latency pipe demonstrating `0ms` optimistic UI). |
| **Git-Like Time-Travel (`TimeTravelBar.tsx`)** | Scrubs event-sourced delta frames backed by 50-op compacted binary `Y.Doc` checkpoints. Read-only preview mode highlights `+Added` emerald rings, `↻Moved` dashed motion vectors, and `−Deleted` rose-red CRDT tombstones, with **Restore This Revision** committing an append-only forward CRDT patch. |
| **AI System Architect (`Cmd+K`)** | Streams `add_nodes`, `add_edges`, and `annotate` operations node-by-node into the server-side `Y.Doc` as actor `AI-Architect` (powered by `GEMINI_API_KEY` with an automatic deterministic blueprint fallback)—100% live, collaborative, and scrubbable. |
| **Zero-Config Standalone Fallbacks** | Scales horizontally with **Redis Pub/Sub** (`REDIS_URL`) + **PostgreSQL** (`DATABASE_URL`), and automatically falls back to `EventEmitter` + built-in **`node:sqlite` WAL** / JSON disk storage when env vars are unset. |

---

## 🏗️ System Architecture

```mermaid
flowchart LR
    subgraph Browser ["Next.js 14 Studio (:3000)"]
        UI["CanvasBoard 60fps + Split-Screen Peer 2"]
        Chaos["Chaos Lab (Wi-Fi Drop + 300ms FIFO Jitter)"]
        IDB[("y-indexeddb Local Store")]
        TT["TimeTravelBar + Cmd+K AI Architect"]
        UI <--> IDB
        UI <--> Chaos
    end

    subgraph Cluster ["ChronoCanvas Sync Tier (:4000)"]
        WS["WS /ws/:roomId (y-protocols Sync & Awareness)"]
        Engine["Room-Isolated Y.Doc SyncEngine"]
        AI["AI-Architect Actor (Gemini + Rule Fallback)"]
        API["REST (/history, /snapshot/:seqId, /metrics)"]
        WS <--> Engine
        AI --> Engine
        API <--> Engine
    end

    subgraph Infra ["Scale & Persistence Backends"]
        PubSub[("Redis Pub/Sub or Local EventEmitter")]
        Store[("PostgreSQL or SQLite WAL (50-op Snapshots + Deltas)")]
    end

    Chaos <== "Binary Varint Frames" ==> WS
    TT == "HTTP JSON" ==> API
    Engine <--> PubSub
    Engine <--> Store
```

---

## 🚀 Quickstart

### Option A — Zero-Dependency Standalone Mode (No Docker / Redis / Postgres Required)

```bash
# 1. Install dependencies
cd server && npm install
cd ../web && npm install

# 2. Terminal 1 — Start WebSocket & Time-Travel Server on http://localhost:4000
cd server && npm run dev

# 3. Terminal 2 — Start Next.js 14 Studio on http://localhost:3000
cd web && npm run dev
```

Open **[http://localhost:3000](http://localhost:3000)** and click **Split-Screen Peer Demo** in the top-right corner.

### Option B — Full Distributed Stack via Docker Compose (`server` + `web` + `redis` + `postgres`)

```bash
# Optional: export GEMINI_API_KEY="your-key" for LLM-backed Cmd+K synthesis
docker compose up --build
```

- **Web Studio**: `http://localhost:3000`
- **Sync Server & Metrics**: `http://localhost:4000/api/metrics`

---

## 🔌 Server API & WebSocket Endpoints

| Method & Path | Description |
| :--- | :--- |
| `WS /ws/:roomId` | Binary `y-protocols/sync` (`SyncStep1`, `SyncStep2`, `Update`) and `y-protocols/awareness` live cursor/selection channel. |
| `GET /api/rooms/:roomId/history` | Ordered timeline of incremental `DeltaFrame` records (`seq_id`, `timestamp`, `actor`, `action_summary`, `binary_update_base64`). |
| `GET /api/rooms/:roomId/snapshot/:seqId` | Bounded `O(K)` (`K < 50`) reconstruction of binary + canonical JSON `Y.Doc` state at historical `seqId`. |
| `POST /api/rooms/:roomId/ai-architect` | Generates (`add_nodes`, `add_edges`, `annotate`) and streams them live into the room `Y.Doc` as actor `AI-Architect`. |
| `GET /api/metrics` | Operational telemetry: `activeRooms`, `connectedPeers`, `messagesPerSec`, `avgSyncPropagationLatencyMs`, and `binaryCompressionSavings`. |

---

## 🧪 Testing & Distributed Load Benchmarks

Run the CRDT convergence, room isolation, 50-update snapshot compaction, multi-node Pub/Sub fan-out, and `AI-Architect` test suite:

```bash
npm test
```

Run the **25-peer, 2,500-concurrent-mutation** distributed WebSocket load benchmark ([`benchmarks/sync_bench.ts`](./benchmarks/sync_bench.ts)):

```bash
npm run bench
```

### Benchmark Results (`benchmarks/sync_bench.ts`)

> Paste output from `npm run bench` directly below when benchmarking on target hardware:

| Metric | Measured Result | Engineering Breakdown |
| :--- | :--- | :--- |
| **End-to-End State Convergence** | **100% deterministic hash match across all 25 peers (`sha256:2e9d138bdd17e9b0…`)** | 25/25 concurrent WebSocket clients converged identically after `2,500` conflicting mutations over `11.06s` (`226.0 ops/sec`) |
| **Delta Broadcast Latency (p50 / p95 / p99)** | **`1827.73 ms` / `6633.38 ms` / `7411.79 ms`** | Sub-millisecond `performance.timeOrigin` clock across `17,122` end-to-end `Peer A -> WS Server -> Peer B Y.Doc` deliveries |
| **Avg Binary Yjs Update vs Raw JSON** | **`68.2 B` vs `346.0 B` (`80.3%` bandwidth saved)** | Compact `lib0` varint Yjs CRDT delta vs equivalent UTF-8 JSON WebSocket event payload |
| **Snapshot Compaction Throughput** | **`52 snapshots/sec` (`2,607 deltas/sec`)** | `19.18 ms/snapshot` (50-op windows) · Compacted `162.3 KiB` -> `46.8 KiB` (`71.1%` storage saved) |

---

## 📂 Repository Layout

```text
chronocanvas/
├── server/                     # TypeScript WebSocket CRDT Sync & Persistence Server (:4000)
│   ├── src/
│   │   ├── syncEngine.ts       # Room-isolated Y.Doc sync, Awareness, & AI-Architect actor
│   │   ├── pubsub.ts           # Redis Pub/Sub horizontal fan-out + EventEmitter fallback
│   │   ├── storage.ts          # 50-op compacted snapshots + delta log (Postgres/SQLite/JSON)
│   │   ├── aiArchitect.ts      # Gemini Structured JSON + deterministic blueprint synthesizer
│   │   └── index.ts            # HTTP REST API, WS upgrade router, keepalive & metrics
│   └── tests/
│       └── chronocanvas.test.ts
├── web/                        # Next.js 14 Dark-Mode Collaborative Studio (:3000)
│   └── src/
│       ├── lib/crdt.ts         # Y.Doc + y-indexeddb + custom binary WS + Chaos/Time-Travel
│       ├── components/
│       │   ├── CanvasBoard.tsx # 60fps interactive architecture canvas & diff overlays
│       │   ├── TimeTravelBar.tsx # Git-like timeline scrubber & forward CRDT restore
│       │   ├── NetworkSim.tsx  # Wi-Fi drop queue counter, 300ms jitter & SV merge overlay
│       │   └── AiArchitect.tsx # Cmd+K copilot bar with 4 one-click blueprints
│       └── app/page.tsx        # App Router shell + Split-Screen Peer Demo (?peer=2)
├── benchmarks/
│   └── sync_bench.ts           # Multi-worker 25-peer, 2,500-op convergence & latency suite
├── docs/
│   └── ARCHITECTURE.md         # Mermaid sequence/flowchart diagrams & CRDT trade-offs
└── docker-compose.yml          # One-command containerized deployment
```
