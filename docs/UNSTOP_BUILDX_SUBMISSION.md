# ChronoCanvas — Unstop BuildAndBreak India (BuildX) Round-1 & Round-2 Proposal

> **Track:** Full-Stack Distributed Systems & Agentic AI  
> **Live Working App (Zero-Cold-Start Static Serverless Mesh):** [https://manmohan63.github.io/chronocanvas/](https://manmohan63.github.io/chronocanvas/)  
> **Public Open-Source Repository (MIT):** [https://github.com/Manmohan63/chronocanvas](https://github.com/Manmohan63/chronocanvas)

---

## 1. Executive Summary & Problem Statement

Modern engineering teams design mission-critical cloud architectures (microservices, Kafka pipelines, pgvector RAG clusters, multi-region databases) using tools built for **static drawing**, not **distributed systems engineering**:

1. **Centralized Round-Trip Latency & Offline Fragility**: Traditional cloud whiteboards lock edits behind centralized servers—breaking completely on spotty Wi-Fi, dropping work during transient disconnects, and failing under concurrent conflicting edits to the same component.
2. **No Git-Grade Version Diffing or Safe Rollback**: Architecture diagrams drift silently without per-operation attribution, causal history, visual diffs (`+Added`, `↻Moved`, `−Deleted`), or safe non-destructive revision rollback.
3. **Disconnected, Single-Player AI Diagramming**: Current LLM architecture generators dump static Mermaid text or overwrite an entire canvas destructively—never collaborating live alongside engineers inside a shared multiplayer session.

**ChronoCanvas** solves all three problems in a single **local-first CRDT architecture studio** that combines:
- **Zero-Conflict Multiplayer CRDTs (Yjs + YATA)** backed simultaneously by `y-indexeddb`, binary WebSockets (`/server`), and a **Serverless Local-Mesh (`BroadcastChannel`)** for instant zero-backend-sleep browser collaboration.
- **Event-Sourced 50-Op Compacted Snapshots & Git-Like Time-Travel Scrubbing** with visual structural diffs (`+Added` emerald rings, `↻Moved` dashed motion vectors, `−Deleted` rose-red CRDT tombstones) and append-only forward CRDT revision restoration.
- **Built-In Chaos & Offline Engineering Lab** to prove local-first durability live (`Simulate Wi-Fi Drop` with queued local op counters + animated binary State-Vector merge, plus FIFO `300ms Network Jitter`).
- **Agentic `AI-Architect` Peer (`Cmd+K`)** that joins the room as a first-class CRDT actor—streaming architecture components, animated protocol edges, and SLO annotations node-by-node live across all connected peers.

---

## 2. System Architecture (Dual-Mode Local-First + Agentic CRDT)

ChronoCanvas runs seamlessly in **two deployment topologies** with identical CRDT guarantees:

### A. Production Horizontal Cluster Mode (`/server` + `/web` + Docker Compose)
- **Room-Isolated Yjs Sync Engine (`server/src/syncEngine.ts`)**: Binary `y-protocols/sync` (`SyncStep1`, `SyncStep2`, incremental `lib0` varint updates) + `y-protocols/awareness` live multiplayer cursors & active selection rings, with pre-hydration frame buffering so cold-room `SyncStep1` handshakes are 100% lossless.
- **Horizontal Multi-Node Fan-Out (`server/src/pubsub.ts`)**: Selective per-room Redis Pub/Sub (`chronocanvas:room:<roomId>`) with UUIDv4 `originNodeId` echo suppression and automatic `EventEmitter` standalone fallback.
- **Hybrid Checkpoint + Delta Log Persistence (`server/src/storage.ts`)**: Appends every incremental `DeltaFrame` (`seq_id`, `timestamp`, `actor`, `action_summary`, `binary_update_base64`) to PostgreSQL (`pg_advisory_xact_lock` monotonic sequence allocation) with automatic local SQLite WAL / JSON disk fallback, compacting `gc: true` binary `Y.Doc` snapshots every **50 updates** for bounded `O(K)` (`K < 50`) Time-Travel reconstruction.
- **Server-Side Agentic Actor (`server/src/aiArchitect.ts`)**: `POST /api/rooms/:roomId/ai-architect` synthesizes structured JSON graph operations (`add_nodes`, `add_edges`, `annotate`) via Gemini (`GEMINI_API_KEY`) or a deterministic systems-blueprint synthesizer and streams them directly into the room's `Y.Doc` as actor `AI-Architect`.

### B. Zero-Backend-Sleep Serverless Local-Mesh Mode (Live on GitHub Pages)
- Automatically activates on `https://manmohan63.github.io/chronocanvas/` (or whenever `/server` is offline).
- Uses **`BroadcastChannel('chronocanvas-room')` + `y-indexeddb`** to execute the **exact same binary `y-protocols/sync` (`SyncStep1` ⇄ `SyncStep2`) and `y-protocols/awareness` wire protocol** across sibling tabs and the embedded Split-Screen Peer 2 iframe.
- Includes a browser-side **50-op compacted snapshot Time-Travel ledger** and browser-side **`AI-Architect`** with optional **BYOK `GEMINI_API_KEY`** (kept strictly in browser RAM) or zero-key deterministic blueprints—so every single judge can test the full distributed experience immediately with **zero cold-starts and zero login walls**.

---

## 3. Judge Verification Guide (60-Second Interactive Walkthrough)

Open **[https://manmohan63.github.io/chronocanvas/](https://manmohan63.github.io/chronocanvas/)** (no sign-in required):

1. **Test Live Dual-Peer CRDT Collaboration**: Click **"Load Reference Cloud Topology"**, then click **"Split-Screen Peer Demo"** (top-right). Drag components, wire animated protocol edges from any node's right `+` handle, and observe live Yjs Awareness cursors & selection rings across Peer 1 (`Maya`) and Peer 2 (`Liam`).
2. **Test Chaos Lab & Offline Conflict-Free Merging**:
   - Click **"Inject 300ms Network Jitter"** on Peer 1 and drag a node rapidly—local rendering stays locked at 60fps (`0ms` optimistic UI) while Peer 2 converges ~300ms later.
   - Click **"Simulate Wi-Fi Drop"** on Peer 1 (`Offline — Edits Queued Locally`). Move `Edge API Gateway` and add a `Redis Cache` on offline Peer 1 while concurrently editing `Edge API Gateway`'s specs on online Peer 2. Click **"Reconnect Wi-Fi"** to watch the animated **Binary State-Vector Diff Merged Seamlessly** overlay reconcile both peers with `0` lost fields.
3. **Test Git-Like Time-Travel Scrubbing**: Delete any node, then drag the bottom **TIMELINE** slider or click **Step-Back / Play**. Inspect read-only `+Added` emerald rings, `↻Moved` dashed motion vectors, and `−Deleted` rose-red CRDT tombstones, then click **"Restore This Revision"** to commit a forward CRDT patch.
4. **Test Agentic `Cmd+K` AI System Architect**: Press **`Cmd+K`** (`Ctrl+K`) or click **AI Architect**, pick **"Scalable RAG Pipeline"** (or type any prompt, optionally supplying a BYOK `GEMINI_API_KEY`), and watch **`AI-Architect`'s violet cursor** assemble nodes, protocol edges, and architectural SLO annotations live across both peers—then scrub or click **Undo AI**.

---

## 4. Verified Scalability & Convergence Benchmarks

Executed via [`benchmarks/sync_bench.ts`](../benchmarks/sync_bench.ts) against an isolated ChronoCanvas server process with **25 concurrent virtual WebSocket + `Y.Doc` clients** across multi-core `worker_threads` firing **2,500 conflicting node mutations**:

| Benchmark Metric | Measured Result | Engineering Breakdown |
| :--- | :--- | :--- |
| **End-to-End State Convergence** | **100% deterministic SHA-256 match (25/25 peers)** | Identical canonical state (`sha256:2e9d138bdd17e9b0…`) after 2,500 overlapping concurrent edits over `11.06s` (`226.0 ops/sec`) |
| **Wire Payload Efficiency (Yjs Binary vs JSON)** | **`68.2 B` vs `346.0 B` (`80.3%` bandwidth saved)** | Compact `lib0` varint CRDT delta framing vs UTF-8 JSON mutation payloads |
| **Snapshot Compaction Throughput** | **`52 snapshots/sec` (`2,607 deltas/sec`)** | `19.18 ms/snapshot` (50-op windows) · Compacted `162.3 KiB` → `46.8 KiB` (`71.1%` storage saved) |
| **Automated CRDT & Server Test Suite** | **`6/6` Vitest suites passing (`0` warnings/errors)** | Partitioned LWW + YATA convergence, room isolation, Awareness cleanup, 65-op Time-Travel replay, multi-node Pub/Sub fan-out, and live `AI-Architect` streaming |

---

## 5. Technical Novelty & Competitive Differentiation

| Capability | Miro / Lucidchart | Excalidraw | Mermaid + ChatGPT | **ChronoCanvas** |
| :--- | :---: | :---: | :---: | :---: |
| **Field-Level Nested `Y.Map` CRDT Merge** | ❌ Central lock | Partial | ❌ | ✅ Zero lost concurrent edits |
| **True Offline Queue + State-Vector Diff UI** | ❌ | Basic | ❌ | ✅ `y-indexeddb` + live SV merge telemetry |
| **Git-Like Per-Delta Time-Travel & Tombstone Diffs** | Version list only | ❌ | ❌ | ✅ Bounded `O(K)` 50-op checkpoints + forward restore |
| **Multiplayer Agentic `AI-Architect` Peer** | Static template | ❌ | Static text | ✅ Live cursor + node-by-node `Y.Doc` streaming |
| **Built-In Split-Screen & 300ms Chaos Lab** | ❌ | ❌ | ❌ | ✅ Single-viewport dual-peer & FIFO jitter pipe |
| **Zero-Backend Static Mesh + Full Redis/PG Cluster** | SaaS only | SaaS / Self-host | SaaS only | ✅ Seamless `BroadcastChannel` + Node/Redis/PG |

---

## 6. Real-World Impact & Roadmap

- **Immediate Developer Utility**: Eliminates diagram drift in RFCs, postmortems, and distributed-systems design reviews with instant shareable rooms, offline resilience for remote/traveling engineers, and auditable revision trails.
- **Next Milestones**:
  1. **WebRTC Peer-to-Peer Signaling (`y-webrtc`)** for cross-device serverless rooms beyond single-browser `BroadcastChannel`.
  2. **IaC Export & Drift Linting**: One-click Terraform / Kubernetes YAML export from the live `Y.Doc` graph plus automated SPOF (Single Point of Failure) architecture audits inside `AI-Architect`.
  3. **End-to-End Encrypted Rooms**: Client-side WebCrypto AES-GCM frame encryption so relay servers only route opaque ciphertext deltas.
