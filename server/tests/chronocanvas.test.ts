import { EventEmitter } from 'node:events';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { isDeepStrictEqual } from 'node:util';
import { describe, it, expect, afterEach } from 'vitest';
import WebSocket from 'ws';
import * as Y from 'yjs';
import * as syncProtocol from 'y-protocols/sync';
import * as awarenessProtocol from 'y-protocols/awareness';
import * as encoding from 'lib0/encoding';
import * as decoding from 'lib0/decoding';

import {
  createChronoCanvasServer,
  type ChronoCanvasServerInstance,
} from '../src/index.js';
import {
  MESSAGE_SYNC,
  MESSAGE_AWARENESS,
} from '../src/syncEngine.js';
import {
  materializeYDocToJson,
  StorageEngine,
} from '../src/storage.js';

/**
 * Lightweight Yjs WebSocket test client implementing the exact binary `y-protocols/sync`
 * (Step 1, Step 2, Update) and `y-protocols/awareness` framing over `ws`.
 */
class TestYjsWsClient {
  public readonly doc: Y.Doc;
  public readonly awareness: awarenessProtocol.Awareness;
  public readonly ws: WebSocket;
  private synced = false;

  constructor(url: string, clientId?: number) {
    this.doc = new Y.Doc();
    if (clientId !== undefined) {
      this.doc.clientID = clientId;
    }
    this.awareness = new awarenessProtocol.Awareness(this.doc);
    this.ws = new WebSocket(url);
    this.ws.binaryType = 'nodebuffer';

    this.doc.on('update', (update: Uint8Array, origin: unknown) => {
      if (origin === 'remote-ws' || this.ws.readyState !== WebSocket.OPEN) return;
      const encoder = encoding.createEncoder();
      encoding.writeVarUint(encoder, MESSAGE_SYNC);
      syncProtocol.writeUpdate(encoder, update);
      this.ws.send(encoding.toUint8Array(encoder));
    });

    this.awareness.on(
      'update',
      (
        { added, updated, removed }: { added: number[]; updated: number[]; removed: number[] },
        origin: unknown
      ) => {
        if (origin === 'remote-ws' || this.ws.readyState !== WebSocket.OPEN) return;
        const changed = added.concat(updated, removed);
        const encoder = encoding.createEncoder();
        encoding.writeVarUint(encoder, MESSAGE_AWARENESS);
        encoding.writeVarUint8Array(
          encoder,
          awarenessProtocol.encodeAwarenessUpdate(this.awareness, changed)
        );
        this.ws.send(encoding.toUint8Array(encoder));
      }
    );

    this.ws.on('message', (raw: Buffer) => {
      const bytes = new Uint8Array(raw.buffer, raw.byteOffset, raw.byteLength);
      const decoder = decoding.createDecoder(bytes);
      const msgType = decoding.readVarUint(decoder);

      if (msgType === MESSAGE_SYNC) {
        const replyEncoder = encoding.createEncoder();
        encoding.writeVarUint(replyEncoder, MESSAGE_SYNC);
        const syncMsgType = syncProtocol.readSyncMessage(
          decoder,
          replyEncoder,
          this.doc,
          'remote-ws'
        );
        if (syncMsgType === syncProtocol.messageYjsSyncStep2) {
          this.synced = true;
        }
        if (encoding.length(replyEncoder) > 1 && this.ws.readyState === WebSocket.OPEN) {
          this.ws.send(encoding.toUint8Array(replyEncoder));
        }
      } else if (msgType === MESSAGE_AWARENESS) {
        const update = decoding.readVarUint8Array(decoder);
        awarenessProtocol.applyAwarenessUpdate(this.awareness, update, 'remote-ws');
      }
    });
  }

  public async waitForReady(): Promise<void> {
    if (this.ws.readyState !== WebSocket.OPEN) {
      await new Promise<void>((resolve, reject) => {
        this.ws.once('open', () => resolve());
        this.ws.once('error', (err) => reject(err));
      });
    }

    // Send client's Sync Step 1 state vector to request server's Sync Step 2 diff
    const encoder = encoding.createEncoder();
    encoding.writeVarUint(encoder, MESSAGE_SYNC);
    syncProtocol.writeSyncStep1(encoder, this.doc);
    this.ws.send(encoding.toUint8Array(encoder));

    await waitForCondition(() => this.synced, 3_000);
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

async function waitForCondition(
  predicate: () => boolean | Promise<boolean>,
  timeoutMs = 4_000,
  pollMs = 15
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((r) => setTimeout(r, pollMs));
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for convergence condition`);
}

/** Runs bidirectional `y-protocols/sync` Step 1 -> Step 2 anti-entropy between two `Y.Doc`s. */
function exchangeSyncProtocolHandshake(docA: Y.Doc, docB: Y.Doc): void {
  // Step 1 from A -> Step 2 from B -> applied to A
  const step1A = encoding.createEncoder();
  syncProtocol.writeSyncStep1(step1A, docA);

  const step2FromB = encoding.createEncoder();
  syncProtocol.readSyncMessage(
    decoding.createDecoder(encoding.toUint8Array(step1A)),
    step2FromB,
    docB,
    'peer-a'
  );
  if (encoding.length(step2FromB) > 0) {
    syncProtocol.readSyncMessage(
      decoding.createDecoder(encoding.toUint8Array(step2FromB)),
      encoding.createEncoder(),
      docA,
      'peer-b'
    );
  }

  // Step 1 from B -> Step 2 from A -> applied to B
  const step1B = encoding.createEncoder();
  syncProtocol.writeSyncStep1(step1B, docB);

  const step2FromA = encoding.createEncoder();
  syncProtocol.readSyncMessage(
    decoding.createDecoder(encoding.toUint8Array(step1B)),
    step2FromA,
    docA,
    'peer-b'
  );
  if (encoding.length(step2FromA) > 0) {
    syncProtocol.readSyncMessage(
      decoding.createDecoder(encoding.toUint8Array(step2FromA)),
      encoding.createEncoder(),
      docB,
      'peer-a'
    );
  }
}

describe('ChronoCanvas CRDT Convergence & Synchronization Server', () => {
  const activeServers: ChronoCanvasServerInstance[] = [];
  const tempDirs: string[] = [];

  afterEach(async () => {
    while (activeServers.length > 0) {
      const srv = activeServers.pop()!;
      await srv.close();
    }
    while (tempDirs.length > 0) {
      const dir = tempDirs.pop()!;
      await fs.promises.rm(dir, { recursive: true, force: true });
    }
  });

  it('converges identically across two independent Y.Doc clients after concurrent conflicting edits', () => {
    const clientA = new Y.Doc();
    const clientB = new Y.Doc();
    // Deterministic distinct clientIDs to exercise deterministic YATA + LWW tie-breaking
    clientA.clientID = 101;
    clientB.clientID = 202;

    // 1. Seed shared initial architecture diagram on Client A and sync with Client B
    const nodesA = clientA.getMap<Y.Map<unknown>>('nodes');
    const edgesA = clientA.getArray<Record<string, unknown>>('edges');
    const notesA = clientA.getText('architectureNotes');

    clientA.transact(() => {
      const apiGw = new Y.Map<unknown>();
      apiGw.set('id', 'node-api-gw');
      apiGw.set('label', 'API Gateway');
      apiGw.set('x', 120);
      apiGw.set('y', 200);
      apiGw.set('replicas', 2);
      nodesA.set('node-api-gw', apiGw);

      const legacyAuth = new Y.Map<unknown>();
      legacyAuth.set('id', 'node-legacy-auth');
      legacyAuth.set('label', 'Legacy Auth Monolith');
      nodesA.set('node-legacy-auth', legacyAuth);

      edgesA.push([{ id: 'edge-1', from: 'node-api-gw', to: 'node-legacy-auth' }]);
      notesA.insert(0, 'System v1: Monolithic edge routing.');
    });

    exchangeSyncProtocolHandshake(clientA, clientB);
    expect(materializeYDocToJson(clientA)).toEqual(materializeYDocToJson(clientB));

    // 2. Partition network: capture incremental updates while both clients make conflicting edits
    const bufferedFromA: Uint8Array[] = [];
    const bufferedFromB: Uint8Array[] = [];
    clientA.on('update', (u: Uint8Array) => bufferedFromA.push(u));
    clientB.on('update', (u: Uint8Array) => bufferedFromB.push(u));

    // Client A conflicting edits:
    //  - Moves API Gateway to (400, 500) & scales replicas to 6
    //  - Deletes `node-legacy-auth` (creating tombstones)
    //  - Inserts " [Zero-Trust Mesh]" into `architectureNotes` and adds Kafka broker node/edge
    clientA.transact(() => {
      const gwA = nodesA.get('node-api-gw')!;
      gwA.set('x', 400);
      gwA.set('y', 500);
      gwA.set('replicas', 6);
      gwA.set('tlsMode', 'mTLS-strict');

      nodesA.delete('node-legacy-auth');

      const kafka = new Y.Map<unknown>();
      kafka.set('id', 'node-kafka');
      kafka.set('label', 'Event Backbone');
      nodesA.set('node-kafka', kafka);

      edgesA.push([{ id: 'edge-kafka', from: 'node-api-gw', to: 'node-kafka' }]);
      notesA.delete(7, 2); // Replace "v1"
      notesA.insert(7, 'v2-mesh');
    });

    // Client B concurrent conflicting edits on the SAME keys/positions without seeing Client A:
    //  - Moves API Gateway to (950, 125) & sets replicas to 12 (direct LWW conflict on x, y, replicas!)
    //  - Mutates `node-legacy-auth` even though Client A concurrently deleted it!
    //  - Inserts conflicting text at overlapping offset 7 in `architectureNotes` + pushes edge
    const nodesB = clientB.getMap<Y.Map<unknown>>('nodes');
    const edgesB = clientB.getArray<Record<string, unknown>>('edges');
    const notesB = clientB.getText('architectureNotes');

    clientB.transact(() => {
      const gwB = nodesB.get('node-api-gw')!;
      gwB.set('x', 950);
      gwB.set('y', 125);
      gwB.set('replicas', 12);
      gwB.set('region', 'eu-central-1');

      const legacyB = nodesB.get('node-legacy-auth')!;
      legacyB.set('deprecated', true);

      const postgres = new Y.Map<unknown>();
      postgres.set('id', 'node-pg');
      postgres.set('label', 'PostgreSQL Primary');
      nodesB.set('node-pg', postgres);

      edgesB.insert(0, [{ id: 'edge-pg', from: 'node-api-gw', to: 'node-pg' }]);
      notesB.insert(7, 'v2-cloud/');
    });

    // Ensure they have diverged prior to reconciliation
    expect(materializeYDocToJson(clientA)).not.toEqual(materializeYDocToJson(clientB));

    // 3. Deliver buffered updates in opposite / out-of-order sequences + run Sync Step 1/2
    for (const u of [...bufferedFromB].reverse()) {
      Y.applyUpdate(clientA, u);
    }
    for (const u of bufferedFromA) {
      Y.applyUpdate(clientB, u);
    }
    exchangeSyncProtocolHandshake(clientA, clientB);

    // 4. Verify deterministic CRDT convergence (identical JSON state AND identical state vectors)
    const finalJsonA = materializeYDocToJson(clientA);
    const finalJsonB = materializeYDocToJson(clientB);
    expect(finalJsonA).toEqual(finalJsonB);

    expect(Buffer.from(Y.encodeStateVector(clientA)).toString('hex')).toBe(
      Buffer.from(Y.encodeStateVector(clientB)).toString('hex')
    );

    // Verify expected CRDT semantics:
    // - Both non-conflicting properties (`tlsMode` from A, `region` from B) are preserved!
    // - Deleted `node-legacy-auth` stays deleted (tombstone wins over nested child property edit)
    // - Both concurrent nodes (`node-kafka`, `node-pg`) and edges exist in identical deterministic order
    const finalNodes = finalJsonA.nodes as Record<string, Record<string, unknown>>;
    expect(finalNodes['node-legacy-auth']).toBeUndefined();
    expect(finalNodes['node-kafka']?.label).toBe('Event Backbone');
    expect(finalNodes['node-pg']?.label).toBe('PostgreSQL Primary');
    expect(finalNodes['node-api-gw']?.tlsMode).toBe('mTLS-strict');
    expect(finalNodes['node-api-gw']?.region).toBe('eu-central-1');

    clientA.destroy();
    clientB.destroy();
  });

  it('synchronizes concurrent WebSocket clients, enforces room isolation, and propagates live awareness', async () => {
    const server = await createChronoCanvasServer({
      storage: { inMemorySqlite: true },
      sync: { idleRoomEvictionMs: 0 },
    });
    activeServers.push(server);
    const port = await server.listen(0, '127.0.0.1');

    const alice = new TestYjsWsClient(
      `ws://127.0.0.1:${port}/ws/room-alpha?actor=alice`,
      1001
    );
    const bob = new TestYjsWsClient(
      `ws://127.0.0.1:${port}/ws/room-alpha?actor=bob`,
      2002
    );
    const carolOtherRoom = new TestYjsWsClient(
      `ws://127.0.0.1:${port}/ws/room-beta?actor=carol`,
      3003
    );

    try {
      await Promise.all([
        alice.waitForReady(),
        bob.waitForReady(),
        carolOtherRoom.waitForReady(),
      ]);

      // Concurrent conflicting edits over live WebSockets in `room-alpha`
      alice.doc.transact(() => {
        const canvas = alice.doc.getMap<Record<string, unknown>>('nodes');
        canvas.set('service-auth', { label: 'Auth v1', x: 100, owner: 'alice' });
        canvas.set('service-cache', { label: 'Redis Cluster', x: 250 });
      });

      bob.doc.transact(() => {
        const canvas = bob.doc.getMap<Record<string, unknown>>('nodes');
        canvas.set('service-auth', { label: 'Auth OIDC', x: 420, owner: 'bob' });
        canvas.set('service-search', { label: 'OpenSearch', x: 600 });
      });

      // Carol edits `room-beta`
      carolOtherRoom.doc.getMap('nodes').set('isolated-node', { secret: true });

      await waitForCondition(() => {
        const a = materializeYDocToJson(alice.doc);
        const b = materializeYDocToJson(bob.doc);
        const nodesA = a.nodes as Record<string, unknown> | undefined;
        return (
          Boolean(nodesA?.['service-cache']) &&
          Boolean(nodesA?.['service-search']) &&
          isDeepStrictEqual(a, b)
        );
      });

      expect(materializeYDocToJson(alice.doc)).toEqual(materializeYDocToJson(bob.doc));
      // Verify strict room isolation: `isolated-node` from `room-beta` never leaks into `room-alpha`
      expect(
        (materializeYDocToJson(alice.doc).nodes as Record<string, unknown>)['isolated-node']
      ).toBeUndefined();

      // Verify live peer cursor / presence awareness propagation & disconnect cleanup
      alice.awareness.setLocalState({
        user: { name: 'Alice Architect', color: '#ff5722' },
        cursor: { x: 312, y: 188 },
      });

      await waitForCondition(() => {
        const bobSawAlice = bob.awareness.getStates().get(1001) as
          | { cursor?: { x: number; y: number } }
          | undefined;
        return bobSawAlice?.cursor?.x === 312 && bobSawAlice?.cursor?.y === 188;
      });

      // Disconnect Alice and verify Bob's awareness table removes Alice's cursor automatically
      await alice.close();
      await waitForCondition(() => !bob.awareness.getStates().has(1001));
    } finally {
      await Promise.allSettled([alice.close(), bob.close(), carolOtherRoom.close()]);
    }
  });

  it('compacts binary snapshots every 50 updates and reconstructs exact historical Y.Doc states via Time-Travel API', async () => {
    const server = await createChronoCanvasServer({
      storage: { inMemorySqlite: true, snapshotInterval: 50 },
      sync: { idleRoomEvictionMs: 0 },
    });
    activeServers.push(server);
    const port = await server.listen(0, '127.0.0.1');

    const roomId = 'chronocanvas-timetravel';
    const client = new TestYjsWsClient(
      `ws://127.0.0.1:${port}/ws/${roomId}?actor=lead-architect`,
      5005
    );

    const expectedStatesBySeq = new Map<number, Record<string, unknown>>();

    try {
      await client.waitForReady();
      const nodes = client.doc.getMap<Record<string, unknown>>('nodes');

      // Generate 65 distinct sequential updates (triggers snapshot compaction at seq 50 + 15 tail deltas)
      for (let seq = 1; seq <= 65; seq += 1) {
        client.doc.transact(() => {
          // Repeatedly move & update nodes to create real overwrite history that compacts well
          nodes.set('core-router', {
            step: seq,
            x: seq * 10,
            y: seq * 5,
            throughputGbps: seq * 2,
          });
          nodes.set(`microservice-${seq % 8}`, {
            lastTouchedAtSeq: seq,
            healthy: seq % 2 === 0,
          });
        });

        expectedStatesBySeq.set(
          seq,
          JSON.parse(JSON.stringify(materializeYDocToJson(client.doc))) as Record<
            string,
            unknown
          >
        );
      }

      // Wait until all 65 deltas are persisted on the server
      await waitForCondition(async () => {
        const res = await fetch(`http://127.0.0.1:${port}/api/rooms/${roomId}/history`);
        const body = (await res.json()) as { latestSeqId: number };
        return body.latestSeqId === 65;
      });

      // 1. Validate GET /api/rooms/:roomId/history
      const historyRes = await fetch(`http://127.0.0.1:${port}/api/rooms/${roomId}/history`);
      expect(historyRes.status).toBe(200);
      const historyJson = (await historyRes.json()) as {
        roomId: string;
        totalFrames: number;
        latestSeqId: number;
        latestSnapshotSeqId: number;
        snapshotInterval: number;
        frames: Array<{
          seq_id: number;
          timestamp: string;
          actor: string;
          action_summary: string;
          binary_update_base64: string;
        }>;
      };

      expect(historyJson.roomId).toBe(roomId);
      expect(historyJson.totalFrames).toBe(65);
      expect(historyJson.latestSnapshotSeqId).toBe(50);
      expect(historyJson.snapshotInterval).toBe(50);
      expect(historyJson.frames).toHaveLength(65);
      expect(historyJson.frames[0]!.seq_id).toBe(1);
      expect(historyJson.frames[0]!.actor).toBe('lead-architect');
      expect(historyJson.frames[0]!.action_summary).toContain('nodes');
      expect(historyJson.frames[64]!.seq_id).toBe(65);

      // 2. Validate Time-Travel reconstruction across Genesis (0), pre-snapshot (23),
      //    exact snapshot boundary (50), and post-snapshot tail (62 & 65)
      for (const targetSeq of [0, 1, 23, 50, 62, 65]) {
        const snapRes = await fetch(
          `http://127.0.0.1:${port}/api/rooms/${roomId}/snapshot/${targetSeq}`
        );
        expect(snapRes.status).toBe(200);
        const snapBody = (await snapRes.json()) as {
          seqId: number;
          baseSnapshotSeqId: number;
          deltasReplayed: number;
          binaryStateBase64: string;
          state: Record<string, unknown>;
        };

        expect(snapBody.seqId).toBe(targetSeq);
        if (targetSeq === 0) {
          expect(snapBody.state).toEqual({});
        } else {
          expect(snapBody.state).toEqual(expectedStatesBySeq.get(targetSeq));
        }

        if (targetSeq >= 50) {
          expect(snapBody.baseSnapshotSeqId).toBe(50);
          expect(snapBody.deltasReplayed).toBe(targetSeq - 50);
        } else {
          expect(snapBody.baseSnapshotSeqId).toBe(0);
          expect(snapBody.deltasReplayed).toBe(targetSeq);
        }

        // Verify returned binaryStateBase64 hydrates a clean standalone Y.Doc identically
        const verifiedDoc = new Y.Doc();
        Y.applyUpdate(
          verifiedDoc,
          new Uint8Array(Buffer.from(snapBody.binaryStateBase64, 'base64'))
        );
        expect(materializeYDocToJson(verifiedDoc)).toEqual(snapBody.state);
        verifiedDoc.destroy();
      }

      // Out-of-bounds sequence number returns 404
      const missingRes = await fetch(
        `http://127.0.0.1:${port}/api/rooms/${roomId}/snapshot/999`
      );
      expect(missingRes.status).toBe(404);

      // 3. Validate GET /api/metrics compression savings & live telemetry
      const metricsRes = await fetch(`http://127.0.0.1:${port}/api/metrics`);
      expect(metricsRes.status).toBe(200);
      const metrics = (await metricsRes.json()) as {
        activeRooms: number;
        connectedPeers: number;
        messagesPerSec: number;
        avgSyncPropagationLatencyMs: number;
        binaryCompressionSavings: {
          rawDeltaBytes: number;
          compactedStateBytes: number;
          compactionSavedBytes: number;
          compactionSavingsPercent: number;
        };
      };

      expect(metrics.activeRooms).toBe(1);
      expect(metrics.connectedPeers).toBe(1);
      expect(metrics.messagesPerSec).toBeGreaterThan(0);
      expect(metrics.avgSyncPropagationLatencyMs).toBeGreaterThanOrEqual(0);
      // 65 overwrites on 9 keys compact dramatically into a single Yjs state snapshot!
      expect(metrics.binaryCompressionSavings.rawDeltaBytes).toBeGreaterThan(
        metrics.binaryCompressionSavings.compactedStateBytes
      );
      expect(metrics.binaryCompressionSavings.compactionSavedBytes).toBeGreaterThan(0);
      expect(metrics.binaryCompressionSavings.compactionSavingsPercent).toBeGreaterThan(40);
    } finally {
      await client.close();
    }
  });

  it('fans out updates and awareness horizontally across multiple server instances via PubSub', async () => {
    const sharedPubSubHub = new EventEmitter();

    const node1 = await createChronoCanvasServer({
      pubsub: { nodeId: 'chrono-node-1', localHub: sharedPubSubHub },
      storage: { inMemorySqlite: true },
      sync: { idleRoomEvictionMs: 0 },
    });
    const node2 = await createChronoCanvasServer({
      pubsub: { nodeId: 'chrono-node-2', localHub: sharedPubSubHub },
      storage: { inMemorySqlite: true },
      sync: { idleRoomEvictionMs: 0 },
    });
    activeServers.push(node1, node2);

    const port1 = await node1.listen(0, '127.0.0.1');
    const port2 = await node2.listen(0, '127.0.0.1');

    const peerOnNode1 = new TestYjsWsClient(
      `ws://127.0.0.1:${port1}/ws/multi-node-room?actor=peer1`,
      7001
    );
    const peerOnNode2 = new TestYjsWsClient(
      `ws://127.0.0.1:${port2}/ws/multi-node-room?actor=peer2`,
      7002
    );

    try {
      await Promise.all([peerOnNode1.waitForReady(), peerOnNode2.waitForReady()]);

      peerOnNode1.doc.getMap('nodes').set('lb-1', { region: 'us-east-1', tier: 'edge' });
      peerOnNode2.doc.getMap('nodes').set('db-1', { region: 'eu-west-1', tier: 'storage' });

      await waitForCondition(() => {
        const j1 = materializeYDocToJson(peerOnNode1.doc);
        const j2 = materializeYDocToJson(peerOnNode2.doc);
        const n1 = j1.nodes as Record<string, unknown> | undefined;
        return Boolean(n1?.['lb-1']) && Boolean(n1?.['db-1']) && isDeepStrictEqual(j1, j2);
      });

      expect(materializeYDocToJson(peerOnNode1.doc)).toEqual(
        materializeYDocToJson(peerOnNode2.doc)
      );
      expect(node1.pubsub.getDiagnostics().suppressedSelfEchoes).toBeGreaterThan(0);
      expect(node2.pubsub.getDiagnostics().receivedFrames).toBeGreaterThan(0);
    } finally {
      await Promise.allSettled([peerOnNode1.close(), peerOnNode2.close()]);
    }
  });

  it('persists and replays history out of the box using the JSON disk fallback adapter', async () => {
    const tmpDir = await fs.promises.mkdtemp(path.join(os.tmpdir(), 'chronocanvas-json-'));
    tempDirs.push(tmpDir);

    const storage1 = new StorageEngine({
      dataDir: tmpDir,
      preferredLocalBackend: 'json-disk',
      snapshotInterval: 3,
    });
    await storage1.init();
    expect(storage1.adapter.backend).toBe('json-disk');

    const authoringDoc = new Y.Doc();
    for (let i = 1; i <= 5; i += 1) {
      let capturedUpdate: Uint8Array | null = null;
      const onUpdate = (u: Uint8Array): void => {
        capturedUpdate = u;
      };
      authoringDoc.on('update', onUpdate);
      authoringDoc.getMap('nodes').set(`node-${i}`, { index: i });
      authoringDoc.off('update', onUpdate);

      await storage1.recordDeltaAndMaybeCompact({
        roomId: 'disk-room',
        binaryUpdate: capturedUpdate!,
        actor: 'tester',
        actionSummary: `Added node-${i}`,
      });
    }
    await storage1.close();

    // Re-open from disk in a fresh StorageEngine instance to verify cold-restart durability
    const storage2 = new StorageEngine({
      dataDir: tmpDir,
      preferredLocalBackend: 'json-disk',
      snapshotInterval: 3,
    });
    await storage2.init();

    const rehydratedDoc = new Y.Doc();
    const stats = await storage2.hydrateRoomDoc('disk-room', rehydratedDoc);
    expect(stats.latestSeqId).toBe(5);
    expect(stats.baseSnapshotSeqId).toBe(3);
    expect(stats.deltasApplied).toBe(2);
    expect(materializeYDocToJson(rehydratedDoc)).toEqual(materializeYDocToJson(authoringDoc));

    await storage2.close();
    authoringDoc.destroy();
    rehydratedDoc.destroy();
  });

  it('streams AI-Architect graph operations into server Y.Doc and records scrubbable Time-Travel steps', async () => {
    const server = await createChronoCanvasServer({
      storage: { inMemorySqlite: true },
      sync: { idleRoomEvictionMs: 0 },
    });
    activeServers.push(server);
    const port = await server.listen(0, '127.0.0.1');

    const roomId = 'ai-architect-demo';
    const livePeer = new TestYjsWsClient(
      `ws://127.0.0.1:${port}/ws/${roomId}?actor=presenter`,
      8801
    );

    try {
      await livePeer.waitForReady();

      const aiRes = await fetch(
        `http://127.0.0.1:${port}/api/rooms/${roomId}/ai-architect`,
        {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            prompt:
              'Design a rate-limited webhook ingestion pipeline with dead-letter queue',
            canvasState: { nodes: [], edges: [] },
            stepDelayMs: 5,
          }),
        }
      );

      expect(aiRes.status).toBe(200);
      const aiBody = (await aiRes.json()) as {
        actor: string;
        preSeqId: number;
        postSeqId: number;
        stepsApplied: number;
        operations: {
          add_nodes: Array<{ id: string; kind: string; label: string }>;
          add_edges: Array<{ id: string; source: string; target: string }>;
          annotate: Array<{ note: string }>;
        };
      };

      expect(aiBody.actor).toBe('AI-Architect');
      expect(aiBody.operations.add_nodes.length).toBeGreaterThanOrEqual(5);
      expect(aiBody.operations.add_edges.length).toBeGreaterThanOrEqual(4);
      expect(aiBody.operations.annotate.length).toBeGreaterThanOrEqual(1);
      expect(aiBody.postSeqId).toBe(aiBody.stepsApplied);

      // Verify connected WebSocket peer received all AI-Architect nodes, edges, and annotations live!
      await waitForCondition(() => {
        const peerJson = materializeYDocToJson(livePeer.doc);
        const peerNodes = peerJson.nodes as Record<string, unknown> | undefined;
        return (
          Boolean(peerNodes) &&
          Object.keys(peerNodes!).length === aiBody.operations.add_nodes.length
        );
      });

      // Verify Time-Travel history attributed every step to `AI-Architect` and supports scrubbing to seq 0
      const historyRes = await fetch(
        `http://127.0.0.1:${port}/api/rooms/${roomId}/history`
      );
      const historyBody = (await historyRes.json()) as {
        latestSeqId: number;
        frames: Array<{ seq_id: number; actor: string; action_summary: string }>;
      };

      expect(historyBody.latestSeqId).toBe(aiBody.postSeqId);
      expect(historyBody.frames.every((f) => f.actor === 'AI-Architect')).toBe(true);

      const midSeq = 3;
      const midSnapRes = await fetch(
        `http://127.0.0.1:${port}/api/rooms/${roomId}/snapshot/${midSeq}`
      );
      const midSnap = (await midSnapRes.json()) as {
        state: { nodes?: Record<string, unknown> };
      };
      expect(Object.keys(midSnap.state.nodes ?? {})).toHaveLength(midSeq);
    } finally {
      await livePeer.close();
    }
  });
});
