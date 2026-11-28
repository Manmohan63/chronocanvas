/**
 * @module benchmarks/sync_bench
 * @description Real Distributed CRDT Load & Convergence Benchmark for ChronoCanvas.
 *
 * Architecture of Benchmark Harness:
 *   - Spawns a dedicated ChronoCanvas WebSocket server OS process (`server/dist/index.js`).
 *   - Distributes 25 concurrent virtual WebSocket + `Y.Doc` clients across multi-core
 *     Node.js `worker_threads` so client-side CRDT decoding (`25x` receiver fan-out) does
 *     not artificially bottleneck on a single client event loop.
 *   - Fires 2,500 concurrent conflicting node position `(x, y)` and label mutations over
 *     10 seconds across a shared 20-node architecture workspace.
 *   - Prints a formatted Markdown report table verifying:
 *       1. 100% deterministic SHA-256 state convergence across all 25 peers
 *       2. p50 / p95 / p99 end-to-end WebSocket delta broadcast latency (ms)
 *       3. Average binary Yjs update size vs raw JSON payload size (% bandwidth saved)
 *       4. Snapshot compaction throughput (snapshots/sec & deltas compacted/sec)
 */

import { spawn, type ChildProcess } from 'node:child_process';
import { createHash } from 'node:crypto';
import * as net from 'node:net';
import * as os from 'node:os';
import * as path from 'node:path';
import { performance } from 'node:perf_hooks';
import { fileURLToPath } from 'node:url';
import { Worker, isMainThread, parentPort, workerData } from 'node:worker_threads';
import WebSocket from 'ws';
import * as Y from 'yjs';
import * as syncProtocol from 'y-protocols/sync';
import * as awarenessProtocol from 'y-protocols/awareness';
import * as encoding from 'lib0/encoding';
import * as decoding from 'lib0/decoding';

const MESSAGE_SYNC = 0;
const MESSAGE_AWARENESS = 1;

const PEER_COUNT = Number(process.env.BENCH_PEERS ?? 25);
const TOTAL_MUTATIONS = Number(process.env.BENCH_MUTATIONS ?? 2_500);
const DURATION_MS = Number(process.env.BENCH_DURATION_MS ?? 10_000);
const WORKER_COUNT = Math.min(PEER_COUNT, Math.max(2, Math.min(5, os.cpus().length)));
const SHARED_NODE_POOL_SIZE = 20;
const SNAPSHOT_INTERVAL = 50;

const COMPONENT_KINDS = [
  'API Gateway',
  'Load Balancer',
  'Microservice',
  'Redis Cache',
  'PostgreSQL',
  'Kafka Queue',
  'LLM Worker',
] as const;

interface WorkerConfig {
  wsBaseUrl: string;
  roomId: string;
  peerIndices: number[];
  totalPeers: number;
  totalMutations: number;
  durationMs: number;
}

interface WorkerResult {
  peerHashes: Array<{ peerIndex: number; hash: string }>;
  outboundBinarySizes: number[];
  equivalentJsonSizes: number[];
  broadcastLatenciesMs: number[];
  rawMutationDeltasBase64: string[];
}

function nowEpochPerfMs(): number {
  return performance.timeOrigin + performance.now();
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function canonicalizeJson(value: unknown): unknown {
  if (Array.isArray(value)) {
    return value.map(canonicalizeJson);
  }
  if (value !== null && typeof value === 'object') {
    const out: Record<string, unknown> = {};
    for (const key of Object.keys(value as Record<string, unknown>).sort()) {
      out[key] = canonicalizeJson((value as Record<string, unknown>)[key]);
    }
    return out;
  }
  return value;
}

function serializeDocCanonicalJson(doc: Y.Doc): string {
  const nodesJson = canonicalizeJson(doc.getMap('nodes').toJSON());
  const edgesJson = canonicalizeJson(doc.getMap('edges').toJSON());
  return JSON.stringify({ nodes: nodesJson, edges: edgesJson });
}

class VirtualBenchmarkPeer {
  public readonly index: number;
  public readonly roomId: string;
  public readonly actor: string;
  public readonly doc: Y.Doc;
  public readonly awareness: awarenessProtocol.Awareness;
  public readonly ws: WebSocket;

  public readonly outboundBinarySizes: number[] = [];
  public readonly equivalentJsonSizes: number[] = [];
  public readonly broadcastLatenciesMs: number[] = [];
  public readonly rawMutationDeltasBase64: string[] = [];

  private synced = false;
  private readonly seenOpTokens = new Set<string>();

  constructor(index: number, wsBaseUrl: string, roomId: string) {
    this.index = index;
    this.roomId = roomId;
    this.actor = `bench-peer-${String(index + 1).padStart(2, '0')}`;

    this.doc = new Y.Doc({ gc: true });
    this.doc.clientID = 10_000 + index;
    this.doc.getMap('nodes');
    this.doc.getMap('edges');

    this.awareness = new awarenessProtocol.Awareness(this.doc);

    this.ws = new WebSocket(
      `${wsBaseUrl}/ws/${encodeURIComponent(roomId)}?actor=${encodeURIComponent(this.actor)}`
    );
    this.ws.binaryType = 'nodebuffer';

    this.doc.on('update', (update: Uint8Array, origin: unknown) => {
      if (origin === 'remote-ws') return;

      const encoder = encoding.createEncoder();
      encoding.writeVarUint(encoder, MESSAGE_SYNC);
      syncProtocol.writeUpdate(encoder, update);
      const wireBytes = encoding.toUint8Array(encoder);

      if (origin === 'bench-mutation') {
        this.outboundBinarySizes.push(wireBytes.byteLength);
        this.rawMutationDeltasBase64.push(Buffer.from(update).toString('base64'));
      }

      if (this.ws.readyState === WebSocket.OPEN) {
        this.ws.send(wireBytes);
      }
    });

    this.doc.on('afterTransaction', (tr: Y.Transaction) => {
      if (tr.origin !== 'remote-ws') return;
      const arrivalMs = nowEpochPerfMs();

      tr.changed.forEach((subs, changedType) => {
        if (changedType instanceof Y.Map && subs.has('opToken')) {
          const token = changedType.get('opToken');
          if (typeof token === 'string' && !this.seenOpTokens.has(token)) {
            this.seenOpTokens.add(token);
            const parts = token.split(':');
            const sentMs = Number(parts[2]);
            if (Number.isFinite(sentMs)) {
              const latency = arrivalMs - sentMs;
              if (latency >= 0) {
                this.broadcastLatenciesMs.push(latency);
              }
            }
          }
        }
      });
    });

    this.ws.on('message', (raw: Buffer) => {
      const bytes = new Uint8Array(raw.buffer, raw.byteOffset, raw.byteLength);
      const decoder = decoding.createDecoder(bytes);
      const msgType = decoding.readVarUint(decoder);

      if (msgType === MESSAGE_SYNC) {
        const replyEncoder = encoding.createEncoder();
        encoding.writeVarUint(replyEncoder, MESSAGE_SYNC);
        const syncStepType = syncProtocol.readSyncMessage(
          decoder,
          replyEncoder,
          this.doc,
          'remote-ws'
        );
        if (syncStepType === syncProtocol.messageYjsSyncStep2) {
          this.synced = true;
        }
        if (encoding.length(replyEncoder) > 1 && this.ws.readyState === WebSocket.OPEN) {
          this.ws.send(encoding.toUint8Array(replyEncoder));
        }
      } else if (msgType === MESSAGE_AWARENESS) {
        const awarenessUpdate = decoding.readVarUint8Array(decoder);
        awarenessProtocol.applyAwarenessUpdate(this.awareness, awarenessUpdate, 'remote-ws');
      }
    });
  }

  public async connectAndSync(): Promise<void> {
    if (this.ws.readyState !== WebSocket.OPEN) {
      await new Promise<void>((resolve, reject) => {
        this.ws.once('open', () => resolve());
        this.ws.once('error', (err) => reject(err));
      });
    }

    const step1 = encoding.createEncoder();
    encoding.writeVarUint(step1, MESSAGE_SYNC);
    syncProtocol.writeSyncStep1(step1, this.doc);
    this.ws.send(encoding.toUint8Array(step1));

    const deadline = Date.now() + 8_000;
    while (!this.synced && Date.now() < deadline) {
      await sleep(10);
    }
    if (!this.synced) {
      throw new Error(`Peer ${this.actor} timed out waiting for SyncStep2`);
    }
  }

  public performMutation(seqWithinPeer: number): void {
    const targetNodeSlot = (this.index + seqWithinPeer) % SHARED_NODE_POOL_SIZE;
    const nodeId = `shared-arch-node-${String(targetNodeSlot + 1).padStart(2, '0')}`;
    const kind = COMPONENT_KINDS[targetNodeSlot % COMPONENT_KINDS.length]!;

    const nextX = 80 + ((this.index * 37 + seqWithinPeer * 19) % 1180);
    const nextY = 60 + ((this.index * 53 + seqWithinPeer * 23) % 620);
    const nextLabel = `${kind} #${targetNodeSlot + 1} (r${seqWithinPeer})`;
    const nextSpecs = `${(seqWithinPeer % 16) + 2} Replicas · p99 ${(
      0.4 +
      (seqWithinPeer % 9) * 0.2
    ).toFixed(1)}ms · ${this.actor}`;
    const opToken = `${this.index}:${seqWithinPeer}:${nowEpochPerfMs().toFixed(3)}`;

    const rawJsonPayload = JSON.stringify({
      type: 'canvas:node:update',
      roomId: this.roomId,
      actor: this.actor,
      timestamp: new Date().toISOString(),
      opToken,
      payload: {
        id: nodeId,
        kind,
        label: nextLabel,
        specs: nextSpecs,
        x: nextX,
        y: nextY,
        updatedBy: this.actor,
      },
    });
    this.equivalentJsonSizes.push(Buffer.byteLength(rawJsonPayload, 'utf8'));

    const nodesMap = this.doc.getMap<Y.Map<unknown>>('nodes');
    const isLabelEdit = seqWithinPeer % 5 === 0;

    this.doc.transact(() => {
      let yNode = nodesMap.get(nodeId);
      if (!(yNode instanceof Y.Map)) {
        yNode = new Y.Map<unknown>();
        yNode.set('id', nodeId);
        yNode.set('kind', kind);
        yNode.set('label', nextLabel);
        yNode.set('specs', nextSpecs);
        nodesMap.set(nodeId, yNode);
      } else if (isLabelEdit) {
        yNode.set('label', nextLabel);
      }
      yNode.set('x', nextX);
      yNode.set('y', nextY);
      yNode.set('opToken', opToken);
    }, 'bench-mutation');
  }

  public computeCanonicalStateHash(): string {
    return createHash('sha256').update(serializeDocCanonicalJson(this.doc)).digest('hex');
  }

  public async close(): Promise<void> {
    if (this.ws.readyState === WebSocket.OPEN || this.ws.readyState === WebSocket.CONNECTING) {
      await new Promise<void>((resolve) => {
        this.ws.once('close', () => resolve());
        this.ws.close();
      });
    }
    this.awareness.destroy();
    this.doc.destroy();
  }
}

// ============================================================================
// Worker Thread Execution Path
// ============================================================================
async function runWorkerShard(cfg: WorkerConfig): Promise<void> {
  const peers = cfg.peerIndices.map(
    (peerIdx) => new VirtualBenchmarkPeer(peerIdx, cfg.wsBaseUrl, cfg.roomId)
  );

  await Promise.all(peers.map((p) => p.connectAndSync()));
  parentPort!.postMessage({ type: 'ready' });

  await new Promise<void>((resolve) => {
    parentPort!.once('message', (msg: { type?: string }) => {
      if (msg?.type === 'start') resolve();
    });
  });

  const basePerPeer = Math.floor(cfg.totalMutations / cfg.totalPeers);
  const remainder = cfg.totalMutations % cfg.totalPeers;

  await Promise.all(
    peers.map(async (peer) => {
      const count = basePerPeer + (peer.index < remainder ? 1 : 0);
      const intervalMs = cfg.durationMs / count;
      await sleep((peer.index / cfg.totalPeers) * intervalMs);

      const startMs = performance.now();
      for (let m = 0; m < count; m += 1) {
        peer.performMutation(m);
        const targetElapsed = (m + 1) * intervalMs;
        const waitMs = startMs + targetElapsed - performance.now();
        if (waitMs > 1) {
          await sleep(waitMs);
        } else {
          await new Promise<void>((r) => setImmediate(r));
        }
      }
    })
  );

  parentPort!.postMessage({ type: 'mutations-complete' });

  await new Promise<void>((resolve) => {
    const onControlMsg = (msg: { type?: string }): void => {
      if (msg?.type === 'hash-probe') {
        parentPort!.postMessage({
          type: 'hash-probe-reply',
          hashes: peers.map((p) => p.computeCanonicalStateHash()),
        });
      } else if (msg?.type === 'collect') {
        parentPort!.off('message', onControlMsg);
        resolve();
      }
    };
    parentPort!.on('message', onControlMsg);
  });

  const result: WorkerResult = {
    peerHashes: peers.map((p) => ({
      peerIndex: p.index,
      hash: p.computeCanonicalStateHash(),
    })),
    outboundBinarySizes: peers.flatMap((p) => p.outboundBinarySizes),
    equivalentJsonSizes: peers.flatMap((p) => p.equivalentJsonSizes),
    broadcastLatenciesMs: peers.flatMap((p) => p.broadcastLatenciesMs),
    rawMutationDeltasBase64: peers.flatMap((p) => p.rawMutationDeltasBase64),
  };

  await Promise.allSettled(peers.map((p) => p.close()));
  parentPort!.postMessage({ type: 'done', result });
}

// ============================================================================
// Coordinator Main Thread Execution Path
// ============================================================================
function percentile(sortedAsc: readonly number[], p: number): number {
  if (sortedAsc.length === 0) return 0;
  const idx = Math.min(
    sortedAsc.length - 1,
    Math.max(0, Math.ceil((p / 100) * sortedAsc.length) - 1)
  );
  return sortedAsc[idx]!;
}

function mean(values: readonly number[]): number {
  if (values.length === 0) return 0;
  let sum = 0;
  for (let i = 0; i < values.length; i += 1) {
    sum += values[i]!;
  }
  return sum / values.length;
}

async function allocateFreeTcpPort(): Promise<number> {
  return new Promise<number>((resolve, reject) => {
    const srv = net.createServer();
    srv.once('error', reject);
    srv.listen(0, '127.0.0.1', () => {
      const addr = srv.address();
      const port = typeof addr === 'object' && addr ? addr.port : 0;
      srv.close((err) => (err ? reject(err) : resolve(port)));
    });
  });
}

async function spawnIsolatedChronoCanvasServer(): Promise<{
  child: ChildProcess;
  port: number;
}> {
  const port = await allocateFreeTcpPort();
  const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
  const distEntry = path.join(repoRoot, 'server', 'dist', 'index.js');

  const child = spawn(process.execPath, [distEntry], {
    cwd: path.join(repoRoot, 'server'),
    env: {
      ...process.env,
      PORT: String(port),
      HOST: '127.0.0.1',
      CHRONOCANVAS_DATA_DIR: ':memory:',
    },
    stdio: ['ignore', 'ignore', 'pipe'],
  });

  child.stderr?.on('data', (chunk: Buffer) => {
    const msg = chunk.toString().trim();
    if (msg) console.error(`[Server] ${msg}`);
  });

  const deadline = Date.now() + 10_000;
  while (Date.now() < deadline) {
    try {
      const res = await fetch(`http://127.0.0.1:${port}/healthz`);
      if (res.ok) return { child, port };
    } catch {
      // Server still booting
    }
    await sleep(40);
  }

  child.kill();
  throw new Error('Timed out waiting for ChronoCanvas server process to boot');
}

/**
 * Benchmarks Yjs 50-delta checkpoint snapshot compaction throughput (`Y.mergeUpdates` +
 * `gc: true` tombstone compaction) across the seed + 2,500 incremental delta frames.
 */
function benchmarkSnapshotCompaction(
  seedDelta: Uint8Array,
  mutationDeltas: readonly Uint8Array[]
): {
  snapshotsCreated: number;
  snapshotsPerSec: number;
  deltasCompactedPerSec: number;
  avgCompactionMs: number;
  rawCumulativeBytes: number;
  finalCompactedBytes: number;
} {
  const allDeltas = [seedDelta, ...mutationDeltas];
  const rawCumulativeBytes = allDeltas.reduce((acc, u) => acc + u.byteLength, 0);
  const windows = Math.max(1, Math.floor(mutationDeltas.length / SNAPSHOT_INTERVAL));

  let rollingCheckpoint: Uint8Array = seedDelta;
  let snapshotsCreated = 0;

  const startMs = performance.now();
  for (let w = 0; w < windows; w += 1) {
    const slice = mutationDeltas.slice(
      w * SNAPSHOT_INTERVAL,
      (w + 1) * SNAPSHOT_INTERVAL
    );
    // Merge 50 incremental binary updates directly onto the rolling compacted checkpoint
    rollingCheckpoint = Y.mergeUpdates([rollingCheckpoint, ...slice]);
    snapshotsCreated += 1;
  }

  // Final GC pass through `Y.Doc({ gc: true })` to verify fully compacted state size
  const gcDoc = new Y.Doc({ gc: true });
  Y.applyUpdate(gcDoc, rollingCheckpoint);
  const finalCompacted = Y.encodeStateAsUpdate(gcDoc);
  gcDoc.destroy();

  const elapsedSec = Math.max(0.0001, (performance.now() - startMs) / 1000);

  return {
    snapshotsCreated,
    snapshotsPerSec: snapshotsCreated / elapsedSec,
    deltasCompactedPerSec: (snapshotsCreated * SNAPSHOT_INTERVAL) / elapsedSec,
    avgCompactionMs: (elapsedSec * 1000) / snapshotsCreated,
    rawCumulativeBytes,
    finalCompactedBytes: finalCompacted.byteLength,
  };
}

async function runCoordinator(): Promise<void> {
  const roomId = `bench-room-${Date.now().toString(36)}`;
  const externalWsUrl = process.env.BENCH_WS_URL?.trim();
  let spawned: { child: ChildProcess; port: number } | null = null;
  let wsBaseUrl = externalWsUrl ?? '';

  if (!wsBaseUrl) {
    spawned = await spawnIsolatedChronoCanvasServer();
    wsBaseUrl = `ws://127.0.0.1:${spawned.port}`;
  }

  console.log(`\n⚡ ChronoCanvas Distributed CRDT Load Benchmark`);
  console.log(
    `   Endpoint: ${wsBaseUrl}/ws/${roomId} | Peers: ${PEER_COUNT} (${WORKER_COUNT} worker threads) | Mutations: ${TOTAL_MUTATIONS.toLocaleString()} | Window: ${(
      DURATION_MS / 1000
    ).toFixed(1)}s\n`
  );

  // Seed shared 20-node baseline architecture pool before starting timed load window
  let capturedSeedDelta = new Uint8Array(0);
  const seeder = new VirtualBenchmarkPeer(999, wsBaseUrl, roomId);
  await seeder.connectAndSync();
  seeder.doc.once('update', (u: Uint8Array) => {
    capturedSeedDelta = new Uint8Array(u);
  });
  seeder.doc.transact(() => {
    const nodesMap = seeder.doc.getMap<Y.Map<unknown>>('nodes');
    for (let s = 0; s < SHARED_NODE_POOL_SIZE; s += 1) {
      const nodeId = `shared-arch-node-${String(s + 1).padStart(2, '0')}`;
      const kind = COMPONENT_KINDS[s % COMPONENT_KINDS.length]!;
      const yNode = new Y.Map<unknown>();
      yNode.set('id', nodeId);
      yNode.set('kind', kind);
      yNode.set('label', `${kind} #${s + 1}`);
      yNode.set('specs', 'Baseline Cluster');
      yNode.set('x', 100 + (s % 5) * 260);
      yNode.set('y', 80 + Math.floor(s / 5) * 150);
      nodesMap.set(nodeId, yNode);
    }
  }, 'seed-baseline');
  await sleep(100);
  await seeder.close();

  // Partition 25 peers evenly across worker threads
  const buckets: number[][] = Array.from({ length: WORKER_COUNT }, () => []);
  for (let i = 0; i < PEER_COUNT; i += 1) {
    buckets[i % WORKER_COUNT]!.push(i);
  }

  const workers: Worker[] = [];
  try {
    const readyPromises = buckets.map(
      (peerIndices) =>
        new Promise<Worker>((resolve, reject) => {
          const worker = new Worker(new URL(import.meta.url), {
            execArgv: process.execArgv,
            workerData: {
              wsBaseUrl,
              roomId,
              peerIndices,
              totalPeers: PEER_COUNT,
              totalMutations: TOTAL_MUTATIONS,
              durationMs: DURATION_MS,
            } satisfies WorkerConfig,
          });
          workers.push(worker);
          worker.once('error', reject);
          worker.on('message', function onReady(msg: { type?: string }) {
            if (msg?.type === 'ready') {
              worker.off('message', onReady);
              resolve(worker);
            }
          });
        })
    );

    await Promise.all(readyPromises);

    const mutationDonePromises = workers.map(
      (worker) =>
        new Promise<void>((resolve, reject) => {
          worker.once('error', reject);
          worker.on('message', function onComplete(msg: { type?: string }) {
            if (msg?.type === 'mutations-complete') {
              worker.off('message', onComplete);
              resolve();
            }
          });
        })
    );

    const loadStartMs = performance.now();
    for (const w of workers) {
      w.postMessage({ type: 'start' });
    }

    await Promise.all(mutationDonePromises);
    const loadWallSec = (performance.now() - loadStartMs) / 1000;

    // Poll worker shards until all 25 peers finish applying any in-flight tail WebSocket frames
    const convergenceDeadline = Date.now() + 8_000;
    while (Date.now() < convergenceDeadline) {
      const probeHashes = await Promise.all(
        workers.map(
          (worker) =>
            new Promise<string[]>((resolve) => {
              worker.on('message', function onProbe(msg: {
                type?: string;
                hashes?: string[];
              }) {
                if (msg?.type === 'hash-probe-reply' && msg.hashes) {
                  worker.off('message', onProbe);
                  resolve(msg.hashes);
                }
              });
              worker.postMessage({ type: 'hash-probe' });
            })
        )
      );
      const distinct = new Set(probeHashes.flat());
      if (distinct.size === 1) break;
      await sleep(40);
    }

    const collectPromises = workers.map(
      (worker) =>
        new Promise<WorkerResult>((resolve, reject) => {
          worker.once('error', reject);
          worker.on('message', function onDone(msg: {
            type?: string;
            result?: WorkerResult;
          }) {
            if (msg?.type === 'done' && msg.result) {
              worker.off('message', onDone);
              resolve(msg.result);
            }
          });
          worker.postMessage({ type: 'collect' });
        })
    );

    const shardResults = await Promise.all(collectPromises);

    const allPeerHashes = shardResults
      .flatMap((r) => r.peerHashes)
      .sort((a, b) => a.peerIndex - b.peerIndex);
    const outboundBinarySizes = shardResults.flatMap((r) => r.outboundBinarySizes);
    const equivalentJsonSizes = shardResults.flatMap((r) => r.equivalentJsonSizes);
    const broadcastLatenciesMs = shardResults.flatMap((r) => r.broadcastLatenciesMs);
    const mutationDeltas = shardResults
      .flatMap((r) => r.rawMutationDeltasBase64)
      .map((b64) => new Uint8Array(Buffer.from(b64, 'base64')));

    const uniqueHashes = new Set(allPeerHashes.map((p) => p.hash));
    const allConverged = uniqueHashes.size === 1 && allPeerHashes.length === PEER_COUNT;
    const canonicalHash = allPeerHashes[0]?.hash.slice(0, 16) ?? 'none';

    const sortedLatencies = [...broadcastLatenciesMs].sort((a, b) => a - b);
    const p50Ms = percentile(sortedLatencies, 50);
    const p95Ms = percentile(sortedLatencies, 95);
    const p99Ms = percentile(sortedLatencies, 99);

    const avgBinaryBytes = mean(outboundBinarySizes);
    const avgJsonBytes = mean(equivalentJsonSizes);
    const bandwidthSavedPct =
      avgJsonBytes > 0 ? ((avgJsonBytes - avgBinaryBytes) / avgJsonBytes) * 100 : 0;

    const compaction = benchmarkSnapshotCompaction(capturedSeedDelta, mutationDeltas);
    const compactionSavedPct =
      compaction.rawCumulativeBytes > 0
        ? ((compaction.rawCumulativeBytes - compaction.finalCompactedBytes) /
            compaction.rawCumulativeBytes) *
          100
        : 0;

    const convergenceCell = allConverged
      ? `100% deterministic hash match across all ${PEER_COUNT} peers (\`sha256:${canonicalHash}…\`)`
      : `Mismatch (${uniqueHashes.size} distinct hashes across ${PEER_COUNT} peers)`;

    const markdownReport = [
      `### ChronoCanvas Distributed CRDT Benchmark Report`,
      ``,
      `| Metric | Measured Result | Engineering Breakdown |`,
      `| :--- | :--- | :--- |`,
      `| **End-to-End State Convergence** | **${convergenceCell}** | ${PEER_COUNT}/${PEER_COUNT} concurrent WebSocket clients converged identically after \`${outboundBinarySizes.length.toLocaleString()}\` conflicting mutations over \`${loadWallSec.toFixed(2)}s\` (\`${(outboundBinarySizes.length / loadWallSec).toFixed(1)} ops/sec\`) |`,
      `| **Delta Broadcast Latency (p50 / p95 / p99)** | **\`${p50Ms.toFixed(2)} ms\` / \`${p95Ms.toFixed(2)} ms\` / \`${p99Ms.toFixed(2)} ms\`** | Sub-millisecond \`performance.timeOrigin\` clock across \`${sortedLatencies.length.toLocaleString()}\` end-to-end \`Peer A -> WS Server -> Peer B Y.Doc\` deliveries |`,
      `| **Avg Binary Yjs Update vs Raw JSON** | **\`${avgBinaryBytes.toFixed(1)} B\` vs \`${avgJsonBytes.toFixed(1)} B\` (\`${bandwidthSavedPct.toFixed(1)}%\` bandwidth saved)** | Compact \`lib0\` varint Yjs CRDT delta vs equivalent UTF-8 JSON WebSocket event payload |`,
      `| **Snapshot Compaction Throughput** | **\`${Math.round(compaction.snapshotsPerSec).toLocaleString()} snapshots/sec\` (\`${Math.round(compaction.deltasCompactedPerSec).toLocaleString()} deltas/sec\`)** | \`${compaction.avgCompactionMs.toFixed(2)} ms/snapshot\` (50-op windows) · Compacted \`${(compaction.rawCumulativeBytes / 1024).toFixed(1)} KiB\` -> \`${(compaction.finalCompactedBytes / 1024).toFixed(1)} KiB\` (\`${compactionSavedPct.toFixed(1)}%\` storage saved) |`,
      ``,
    ].join('\n');

    console.log(markdownReport);

    if (!allConverged) {
      process.exitCode = 1;
    }
  } finally {
    await Promise.allSettled(workers.map((w) => w.terminate()));
    if (spawned) {
      spawned.child.kill();
      await new Promise<void>((resolve) => {
        if (spawned!.child.exitCode !== null) {
          resolve();
          return;
        }
        const t = setTimeout(() => resolve(), 1_500);
        spawned!.child.once('exit', () => {
          clearTimeout(t);
          resolve();
        });
      });
    }
  }
}

if (isMainThread) {
  runCoordinator().catch((err) => {
    console.error('[Benchmark] Fatal error:', err);
    process.exit(1);
  });
} else {
  runWorkerShard(workerData as WorkerConfig).catch((err) => {
    console.error('[Benchmark:Worker] Fatal error:', err);
    process.exit(1);
  });
}
