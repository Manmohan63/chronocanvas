# ChronoCanvas — System Architecture & CRDT Internals

ChronoCanvas is a **local-first, horizontally scalable collaborative system-architecture studio** built on **Yjs (YATA CRDTs)**, binary `lib0` / `y-protocols` WebSocket framing, **Redis Pub/Sub** multi-node fan-out, **hybrid checkpoint + event-sourced delta storage** (PostgreSQL / SQLite / JSON), and a server-side **AI System Architect** actor.

---

## 1. Offline-First Yjs State Vector Sync & Multi-Node Redis Pub/Sub Fan-Out

Every browser peer maintains an authoritative local `Y.Doc` persisted instantaneously to **`y-indexeddb`**, giving `0 ms` local UI responsiveness even when completely offline or under `300 ms+` WAN jitter. When WebSocket connectivity is available, peers synchronize over `/ws/:roomId` using compact binary State Vectors while multiple stateless/semi-stateful server nodes stay synchronized via Redis Pub/Sub.

```mermaid
sequenceDiagram
    autonumber
    participant IDB as Browser IndexedDB
    participant P1 as Peer 1 (Y.Doc Client A)
    participant N1 as Server Node 1 (:4000)
    participant Redis as Redis Pub/Sub Bus
    participant N2 as Server Node 2 (:4000)
    participant P2 as Peer 2 (Y.Doc Client B)

    Note over P1,IDB: Offline Phase (Wi-Fi Dropped)
    P1->>IDB: Persist local binary updates (queuedOfflineOps++)
    P2->>N2: MESSAGE_SYNC (Update Δ_B)
    N2->>Redis: PUBLISH chronocanvas:room:id (originNodeId=N2, Δ_B)
    Redis-->>N1: Deliver Δ_B (N1 != originNodeId)

    Note over P1,N1: Reconnection & State-Vector Anti-Entropy
    P1->>N1: WebSocket Upgrade /ws/:roomId
    N1->>P1: MESSAGE_SYNC / SyncStep1 (SV_server)
    P1->>N1: MESSAGE_SYNC / SyncStep1 (SV_clientA)
    N1->>P1: MESSAGE_SYNC / SyncStep2 (Missing diff Δ_B where clock >= SV_clientA)
    P1->>N1: MESSAGE_SYNC / SyncStep2 (Queued offline diff Δ_A where clock >= SV_server)

    N1->>Redis: PUBLISH chronocanvas:room:id (originNodeId=N1, Δ_A)
    Redis-->>N1: Drop self-echo (originNodeId == N1)
    Redis-->>N2: Deliver Δ_A (measure cross-node latency)
    N2->>P2: MESSAGE_SYNC / Update (Δ_A)

    Note over P1,P2: 100% Deterministic Convergence (Identical SHA-256 State)
```

### Key Protocol Properties

1. **State Vectors (`Map<clientID, clock>`)**:
   Each replica summarizes its entire causal history as a dense frontier map of `(clientID -> nextExpectedClock)` encoded in `O(active_clients)` varints (~16–48 bytes). During **Sync Step 1**, peers exchange state vectors; during **Sync Step 2**, `Y.encodeStateAsUpdate(doc, remoteStateVector)` slices the struct store to transmit *only* missing operations plus the `DeleteSet`.
2. **Idempotent At-Most-Once Horizontal Fan-Out**:
   Because Yjs updates are **commutative**, **associative**, and **idempotent**, `RedisPubSubBus` ([server/src/pubsub.ts](../server/src/pubsub.ts)) does not require distributed consensus locks on the hot broadcast path. Each server node stamps envelopes with a UUIDv4 `originNodeId` to suppress echo loops and subscribes selectively only to rooms with local active peers (`chronocanvas:room:<roomId>`). When `REDIS_URL` is unset, `LocalEventPubSubBus` activates automatically.
3. **Pre-Hydration Frame Buffering**:
   `SyncEngine.handleConnection` ([server/src/syncEngine.ts](../server/src/syncEngine.ts)) attaches WebSocket listeners synchronously on HTTP `101 Switching Protocols` before awaiting asynchronous database room hydration, ensuring `SyncStep1` frames sent immediately on browser `ws.onopen` are never dropped on cold room boots.

---

## 2. Event-Sourced Delta Frames & Time-Travel Snapshot Reconstruction

ChronoCanvas solves the tension between **fast `O(1)` room boot times** and **granular per-operation Time-Travel scrubbing** through a hybrid **Periodic Checkpoint Snapshot + Append-Only Delta Log** architecture in [server/src/storage.ts](../server/src/storage.ts).

```mermaid
flowchart TD
    Ingress["Incoming Binary CRDT Update (Peer or AI-Architect)"] --> ApplyLive["Apply to Live Room Y.Doc (gc: true)"]
    ApplyLive --> AppendDelta["Append Immutable DeltaFrame (seq_id, actor, action_summary, base64)"]
    AppendDelta --> CheckMod{"seq_id % 50 == 0?"}

    CheckMod -- "No" --> StoreTail["Persisted in chronocanvas_deltas (PostgreSQL / SQLite WAL / JSON)"]
    CheckMod -- "Yes" --> Coalesce["Y.mergeUpdates(priorSnapshot + 50 deltas) + GC Pass"]
    Coalesce --> SaveSnap["Persist CompactedSnapshot at seq_id in chronocanvas_snapshots"]

    subgraph TimeTravel ["Bounded O(K) Time-Travel Reconstruction (K < 50)"]
        Req["GET /api/rooms/:roomId/snapshot/:seqId"] --> FindBase["Query Latest CompactedSnapshot <= seqId"]
        FindBase --> FetchTail["Fetch DeltaFrames in (baseSnapshot.seq_id, seqId]"]
        FetchTail --> ReplayEphemeral["Replay <= 49 Deltas into Isolated Ephemeral Y.Doc"]
        ReplayEphemeral --> DiffCompute["Compute Step Diff vs seqId - 1 (+Added, Moved, -Deleted Tombstones)"]
        DiffCompute --> PreviewUI["Read-Only Canvas Preview or Forward CRDT Restore Patch"]
    end

    StoreTail --> FetchTail
    SaveSnap --> FindBase
```

### Tombstones & Snapshot Compaction Trade-Offs

| Storage Strategy | Write Cost | Room Boot / Scrub Cost | Per-Edit Time-Travel | Space Efficiency |
| :--- | :--- | :--- | :--- | :--- |
| **Append-Only Delta Log** | `O(1)` | `O(N)` replay from `seq 1` | Exact `seq_id` scrubbing | Low (unmerged drag coordinates) |
| **Overwrite-Only Snapshot** | `O(\|Doc\|)` | `O(1)` single decode | Impossible (history overwritten) | Highest |
| **ChronoCanvas Hybrid (`N=50`)** | `O(1)` amortized | **`O(K)` bounded (`K < 50`)** | **Exact `seq_id` scrubbing + diffs** | **70%–90% payload compaction** |

- **Why Tombstones Cannot Be Blindly Erased**: In YATA sequence/map CRDTs, deleted items leave behind structural anchors `(id, length, origin, rightOrigin)` so concurrent insertions referencing a deleted neighbor still converge deterministically across out-of-order network deliveries.
- **Garbage Collection (`gc: true`)**: While structural `ID` ranges remain coalesced inside Yjs's varint `DeleteSet`, `gc: true` discards the heavyweight overwritten JSON/string payloads (`ContentAny`), collapsing hundreds of `60fps` node drag updates into ~8-byte run-length `GC` structs.
- **Append-Only Forward Revision Restore**: Clicking **"Restore This Revision"** in [web/src/components/TimeTravelBar.tsx](../web/src/components/TimeTravelBar.tsx) never mutates historical rows or resets peer state vectors—instead, `applyForwardRevisionRestore` ([web/src/lib/crdt.ts](../web/src/lib/crdt.ts)) executes a single forward `doc.transact` commit (`seq_id = latest + 1`) that converges cleanly across all live and offline peers.

---

## 3. Server-Side `AI-Architect` CRDT Actor Streaming

Unlike conventional AI diagram generators that overwrite client state with a static blob, `POST /api/rooms/:roomId/ai-architect` ([server/src/aiArchitect.ts](../server/src/aiArchitect.ts)):
1. Synthesizes structured graph operations (`add_nodes`, `add_edges`, `annotate`) via **Gemini Structured JSON Outputs** (`GEMINI_API_KEY`) or the deterministic distributed-systems blueprint engine, automatically offsetting `Y` coordinates below existing room components.
2. Streams each node, directed protocol edge, and architectural rationale annotation directly into the server's authoritative `Y.Doc` as named actor **`AI-Architect`** while broadcasting a live `AI-Architect` Yjs Awareness cursor across connected peers—making every AI action collaborative, observable in real time, and individually scrubbable in the Time-Travel timeline.
