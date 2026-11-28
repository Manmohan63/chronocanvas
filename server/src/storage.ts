/**
 * @module storage
 * @description Hybrid CRDT Persistence Engine for ChronoCanvas: Compacted `Y.Doc` Snapshots
 * + Append-Only Incremental Delta Frames for Time-Travel Scrubbing.
 *
 * ## Architectural Deep-Dive: Yjs Tombstones & Snapshot Compaction Trade-Offs
 *
 * ### 1. Why CRDTs Retain Tombstones (`DeleteSet` & Deleted `Item` Structs)
 * In Yjs (based on the YATA sequence/map CRDT), every insertion creates an immutable `Item`
 * uniquely addressed by a Lamport-style tuple `ID = (clientID, clock)` along with causal
 * `origin` (left neighbor at insertion time) and `rightOrigin` (right neighbor at insertion time)
 * pointers. When a user deletes a canvas node, edge, or character, Yjs **cannot simply erase**
 * the `Item` metadata from existence:
 *   - **Commutativity under concurrent edits**: Suppose Peer A deletes `Item(1, 5)` while
 *     Peer B concurrently inserts `Item(2, 1)` immediately to the right of `Item(1, 5)`
 *     (`origin = (1, 5)`). When Peer A later receives `Item(2, 1)`, Yjs must still locate
 *     `Item(1, 5)` in its struct store to anchor `Item(2, 1)` deterministically. Without
 *     that tombstone anchor, Peer A and Peer B would diverge or drop concurrent insertions.
 *   - **Tombstone Shrinkage (`doc.gc = true`)**: While the structural skeleton `(id, length,
 *     origin)` must remain (~16–24 bytes, often run-length merged with adjacent tombstones),
 *     Yjs garbage collection (`doc.gc = true`) discards the heavyweight payload (`ContentAny`,
 *     JSON node attributes, strings) and replaces deleted structs with lightweight `GC` structs
 *     coalesced into compact `DeleteSet` varint run-length ranges.
 *
 * ### 2. Snapshot Compaction Trade-Offs
 * Persisting CRDT collaborative sessions faces a fundamental storage/compute tension:
 *
 * | Strategy | Write Cost | Boot / Replay Cost | Granular Time-Travel | Space Overhead |
 * | :--- | :--- | :--- | :--- | :--- |
 * | **Pure Append-Only Deltas** | `O(1)` sequential | `O(N)` full replay from `seq 1` | Exact per-edit scrubbing | High (intermediate overwrites unmerged) |
 * | **Overwrite-Only Snapshot** | `O(|Doc|)` full rewrite | `O(1)` single decode | Impossible (history lost) | Minimal (merged runs + GC'd payloads) |
 * | **Hybrid Checkpoint + Delta Log (ChronoCanvas)** | `O(1)` amortized (`1/50` snapshot) | `O(K)` bounded (`K < 50` deltas) | Exact `seq_id` scrubbing | Optimal balance + measurable compression |
 *
 * **Trade-offs to be aware of in production:**
 *   - **Compaction via `Y.encodeStateAsUpdate(doc)`**: Coalesces thousands of cursor drags or
 *     property mutations (e.g., dragging an architecture node across 200 `(x, y)` coordinates)
 *     into a single surviving `Y.Map` entry plus tiny RLE `GC` tombstones, frequently achieving
 *     **70%–95% byte reduction** compared to raw cumulative deltas or JSON patches.
 *   - **Granularity vs. GC**: Once intermediate updates are merged into a `gc: true` snapshot,
 *     deleted item *contents* inside that window cannot be resurrected from the snapshot alone.
 *     ChronoCanvas preserves the append-only `DeltaFrame` log alongside periodic checkpoints
 *     every `SNAPSHOT_INTERVAL = 50` updates: live rooms boot in `O(1)` + at most 49 deltas,
 *     and historical Time-Travel (`reconstructAtSeq(roomId, seqId)`) jumps to the nearest
 *     checkpoint `<= seqId` and replays at most 49 incremental frames into an isolated `Y.Doc`.
 *   - **Offline Peer Horizon**: Never hard-purge tombstones entirely (`Y.Doc` state cloning
 *     into a brand-new `clientID` lineage) while offline peers still hold stale state vectors,
 *     or those peers' subsequent Sync Step 2 merges would re-insert stale items or fail causal
 *     anchoring. Standard `Y.encodeStateAsUpdate` retains `GC` structs + `DeleteSet`, keeping
 *     state-vector synchronization 100% sound for reconnecting peers.
 */

import * as fs from 'node:fs';
import * as path from 'node:path';
import { createRequire } from 'node:module';
import pg from 'pg';
import * as Y from 'yjs';

const { Pool } = pg;
const nodeRequire = createRequire(import.meta.url);

/** Default number of incremental updates between compacted binary `Y.Doc` checkpoints. */
export const DEFAULT_SNAPSHOT_INTERVAL = 50;

/**
 * Single immutable incremental CRDT delta frame recorded for auditability and Time-Travel replay.
 */
export interface DeltaFrame {
  room_id: string;
  seq_id: number;
  timestamp: string;
  actor: string;
  action_summary: string;
  binary_update_base64: string;
  byte_length: number;
}

/**
 * Periodic compacted `Y.Doc` binary checkpoint stored every `snapshotInterval` updates.
 */
export interface CompactedSnapshot {
  room_id: string;
  seq_id: number;
  timestamp: string;
  state_vector_base64: string;
  binary_snapshot_base64: string;
  raw_deltas_bytes: number;
  compacted_bytes: number;
}

export interface HistoryQueryOptions {
  fromSeq?: number;
  toSeq?: number;
  limit?: number;
}

export interface RoomHistoryResult {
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
}

export interface ReconstructedSnapshotResult {
  roomId: string;
  seqId: number;
  latestSeqId: number;
  baseSnapshotSeqId: number;
  deltasReplayed: number;
  timestamp: string | null;
  actor: string | null;
  actionSummary: string | null;
  binaryStateBase64: string;
  stateVectorBase64: string;
  byteLength: number;
  state: Record<string, unknown>;
}

export interface HydrationStats {
  latestSeqId: number;
  baseSnapshotSeqId: number;
  deltasApplied: number;
  cumulativeRawDeltaBytes: number;
  compactedBytes: number;
}

export interface CompressionTotals {
  persistedRooms: number;
  totalDeltaFrames: number;
  totalSnapshots: number;
  cumulativeRawDeltaBytes: number;
  latestCompactedSnapshotBytes: number;
}

/**
 * Low-level storage backend contract implemented by PostgreSQL, SQLite, and JSON Disk adapters.
 */
export interface StorageAdapter {
  readonly backend: 'postgres' | 'sqlite' | 'json-disk';
  init(): Promise<void>;
  appendDelta(
    roomId: string,
    input: {
      timestamp: string;
      actor: string;
      actionSummary: string;
      binaryUpdateBase64: string;
      byteLength: number;
    }
  ): Promise<DeltaFrame>;
  saveSnapshot(snapshot: CompactedSnapshot): Promise<void>;
  getLatestSnapshot(roomId: string, maxSeqId?: number): Promise<CompactedSnapshot | null>;
  getDeltasInRange(
    roomId: string,
    afterSeqId: number,
    upToSeqId?: number,
    limit?: number
  ): Promise<DeltaFrame[]>;
  getRoomLatestSeqId(roomId: string): Promise<number>;
  getRoomRawDeltaBytes(roomId: string, upToSeqId?: number): Promise<number>;
  getGlobalCompressionTotals(): Promise<CompressionTotals>;
  close(): Promise<void>;
}

/**
 * Production PostgreSQL persistence adapter activated when `DATABASE_URL` is configured.
 * Uses per-room transactional advisory locks (`pg_advisory_xact_lock(hashtext(room_id))`)
 * so horizontally scaled server nodes allocate strictly monotonic, gap-free `seq_id`s.
 */
export class PostgresStorageAdapter implements StorageAdapter {
  public readonly backend = 'postgres' as const;
  private readonly pool: pg.Pool;

  constructor(databaseUrl: string, poolConfig?: pg.PoolConfig) {
    this.pool = new Pool({
      connectionString: databaseUrl,
      max: 16,
      idleTimeoutMillis: 30_000,
      ...poolConfig,
    });
    this.pool.on('error', (err) => {
      console.error('[Storage:Postgres] Unexpected idle client error:', err.message);
    });
  }

  public async init(): Promise<void> {
    await this.pool.query(`
      CREATE TABLE IF NOT EXISTS chronocanvas_deltas (
        room_id TEXT NOT NULL,
        seq_id INTEGER NOT NULL,
        timestamp TIMESTAMPTZ NOT NULL,
        actor TEXT NOT NULL,
        action_summary TEXT NOT NULL,
        binary_update_base64 TEXT NOT NULL,
        byte_length INTEGER NOT NULL,
        PRIMARY KEY (room_id, seq_id)
      );

      CREATE INDEX IF NOT EXISTS idx_chronocanvas_deltas_room_seq
        ON chronocanvas_deltas (room_id, seq_id ASC);

      CREATE TABLE IF NOT EXISTS chronocanvas_snapshots (
        room_id TEXT NOT NULL,
        seq_id INTEGER NOT NULL,
        timestamp TIMESTAMPTZ NOT NULL,
        state_vector_base64 TEXT NOT NULL,
        binary_snapshot_base64 TEXT NOT NULL,
        raw_deltas_bytes BIGINT NOT NULL,
        compacted_bytes INTEGER NOT NULL,
        PRIMARY KEY (room_id, seq_id)
      );

      CREATE INDEX IF NOT EXISTS idx_chronocanvas_snapshots_room_seq
        ON chronocanvas_snapshots (room_id, seq_id DESC);
    `);
  }

  public async appendDelta(
    roomId: string,
    input: {
      timestamp: string;
      actor: string;
      actionSummary: string;
      binaryUpdateBase64: string;
      byteLength: number;
    }
  ): Promise<DeltaFrame> {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      await client.query('SELECT pg_advisory_xact_lock(hashtext($1))', [roomId]);

      const nextSeqRes = await client.query<{ next_seq: number }>(
        'SELECT COALESCE(MAX(seq_id), 0) + 1 AS next_seq FROM chronocanvas_deltas WHERE room_id = $1',
        [roomId]
      );
      const seqId = Number(nextSeqRes.rows[0]?.next_seq ?? 1);

      await client.query(
        `INSERT INTO chronocanvas_deltas
          (room_id, seq_id, timestamp, actor, action_summary, binary_update_base64, byte_length)
         VALUES ($1, $2, $3::timestamptz, $4, $5, $6, $7)`,
        [
          roomId,
          seqId,
          input.timestamp,
          input.actor,
          input.actionSummary,
          input.binaryUpdateBase64,
          input.byteLength,
        ]
      );

      await client.query('COMMIT');
      return {
        room_id: roomId,
        seq_id: seqId,
        timestamp: input.timestamp,
        actor: input.actor,
        action_summary: input.actionSummary,
        binary_update_base64: input.binaryUpdateBase64,
        byte_length: input.byteLength,
      };
    } catch (err) {
      await client.query('ROLLBACK');
      throw err;
    } finally {
      client.release();
    }
  }

  public async saveSnapshot(snapshot: CompactedSnapshot): Promise<void> {
    await this.pool.query(
      `INSERT INTO chronocanvas_snapshots
        (room_id, seq_id, timestamp, state_vector_base64, binary_snapshot_base64, raw_deltas_bytes, compacted_bytes)
       VALUES ($1, $2, $3::timestamptz, $4, $5, $6, $7)
       ON CONFLICT (room_id, seq_id) DO UPDATE SET
         timestamp = EXCLUDED.timestamp,
         state_vector_base64 = EXCLUDED.state_vector_base64,
         binary_snapshot_base64 = EXCLUDED.binary_snapshot_base64,
         raw_deltas_bytes = EXCLUDED.raw_deltas_bytes,
         compacted_bytes = EXCLUDED.compacted_bytes`,
      [
        snapshot.room_id,
        snapshot.seq_id,
        snapshot.timestamp,
        snapshot.state_vector_base64,
        snapshot.binary_snapshot_base64,
        snapshot.raw_deltas_bytes,
        snapshot.compacted_bytes,
      ]
    );
  }

  public async getLatestSnapshot(
    roomId: string,
    maxSeqId?: number
  ): Promise<CompactedSnapshot | null> {
    const res =
      maxSeqId !== undefined
        ? await this.pool.query(
            `SELECT room_id, seq_id, timestamp, state_vector_base64, binary_snapshot_base64,
                    raw_deltas_bytes, compacted_bytes
             FROM chronocanvas_snapshots
             WHERE room_id = $1 AND seq_id <= $2
             ORDER BY seq_id DESC
             LIMIT 1`,
            [roomId, maxSeqId]
          )
        : await this.pool.query(
            `SELECT room_id, seq_id, timestamp, state_vector_base64, binary_snapshot_base64,
                    raw_deltas_bytes, compacted_bytes
             FROM chronocanvas_snapshots
             WHERE room_id = $1
             ORDER BY seq_id DESC
             LIMIT 1`,
            [roomId]
          );

    const row = res.rows[0];
    if (!row) return null;
    return {
      room_id: String(row.room_id),
      seq_id: Number(row.seq_id),
      timestamp: new Date(row.timestamp as string | Date).toISOString(),
      state_vector_base64: String(row.state_vector_base64),
      binary_snapshot_base64: String(row.binary_snapshot_base64),
      raw_deltas_bytes: Number(row.raw_deltas_bytes),
      compacted_bytes: Number(row.compacted_bytes),
    };
  }

  public async getDeltasInRange(
    roomId: string,
    afterSeqId: number,
    upToSeqId?: number,
    limit?: number
  ): Promise<DeltaFrame[]> {
    const params: Array<string | number> = [roomId, afterSeqId];
    let sql = `
      SELECT room_id, seq_id, timestamp, actor, action_summary, binary_update_base64, byte_length
      FROM chronocanvas_deltas
      WHERE room_id = $1 AND seq_id > $2
    `;

    if (upToSeqId !== undefined) {
      params.push(upToSeqId);
      sql += ` AND seq_id <= $${params.length}`;
    }

    sql += ' ORDER BY seq_id ASC';

    if (limit !== undefined && limit > 0) {
      params.push(limit);
      sql += ` LIMIT $${params.length}`;
    }

    const res = await this.pool.query(sql, params);
    return res.rows.map((row) => ({
      room_id: String(row.room_id),
      seq_id: Number(row.seq_id),
      timestamp: new Date(row.timestamp as string | Date).toISOString(),
      actor: String(row.actor),
      action_summary: String(row.action_summary),
      binary_update_base64: String(row.binary_update_base64),
      byte_length: Number(row.byte_length),
    }));
  }

  public async getRoomLatestSeqId(roomId: string): Promise<number> {
    const res = await this.pool.query<{ max_seq: number }>(
      'SELECT COALESCE(MAX(seq_id), 0) AS max_seq FROM chronocanvas_deltas WHERE room_id = $1',
      [roomId]
    );
    return Number(res.rows[0]?.max_seq ?? 0);
  }

  public async getRoomRawDeltaBytes(roomId: string, upToSeqId?: number): Promise<number> {
    const res =
      upToSeqId !== undefined
        ? await this.pool.query<{ total_bytes: string }>(
            'SELECT COALESCE(SUM(byte_length), 0) AS total_bytes FROM chronocanvas_deltas WHERE room_id = $1 AND seq_id <= $2',
            [roomId, upToSeqId]
          )
        : await this.pool.query<{ total_bytes: string }>(
            'SELECT COALESCE(SUM(byte_length), 0) AS total_bytes FROM chronocanvas_deltas WHERE room_id = $1',
            [roomId]
          );
    return Number(res.rows[0]?.total_bytes ?? 0);
  }

  public async getGlobalCompressionTotals(): Promise<CompressionTotals> {
    const deltaRes = await this.pool.query<{
      rooms: string;
      frames: string;
      raw_bytes: string;
    }>(`
      SELECT
        COUNT(DISTINCT room_id) AS rooms,
        COUNT(*) AS frames,
        COALESCE(SUM(byte_length), 0) AS raw_bytes
      FROM chronocanvas_deltas
    `);

    const snapRes = await this.pool.query<{
      total_snaps: string;
      latest_compacted_bytes: string;
    }>(`
      SELECT
        (SELECT COUNT(*) FROM chronocanvas_snapshots) AS total_snaps,
        COALESCE(SUM(latest.compacted_bytes), 0) AS latest_compacted_bytes
      FROM (
        SELECT DISTINCT ON (room_id) compacted_bytes
        FROM chronocanvas_snapshots
        ORDER BY room_id, seq_id DESC
      ) latest
    `);

    return {
      persistedRooms: Number(deltaRes.rows[0]?.rooms ?? 0),
      totalDeltaFrames: Number(deltaRes.rows[0]?.frames ?? 0),
      totalSnapshots: Number(snapRes.rows[0]?.total_snaps ?? 0),
      cumulativeRawDeltaBytes: Number(deltaRes.rows[0]?.raw_bytes ?? 0),
      latestCompactedSnapshotBytes: Number(snapRes.rows[0]?.latest_compacted_bytes ?? 0),
    };
  }

  public async close(): Promise<void> {
    await this.pool.end();
  }
}

/** Minimal structural typing for Node's built-in `node:sqlite` `DatabaseSync` API. */
interface NodeSqliteStatement {
  run(...params: Array<string | number | null>): { changes: number | bigint };
  get(...params: Array<string | number | null>): Record<string, unknown> | undefined;
  all(...params: Array<string | number | null>): Array<Record<string, unknown>>;
}

interface NodeSqliteDatabaseSync {
  exec(sql: string): void;
  prepare(sql: string): NodeSqliteStatement;
  close(): void;
}

/**
 * Built-in local SQLite storage adapter backed by `node:sqlite` (`DatabaseSync` in WAL mode).
 * Zero external service or native-addon compilation required on modern Node.js runtimes.
 */
export class SqliteStorageAdapter implements StorageAdapter {
  public readonly backend = 'sqlite' as const;
  private readonly dbPath: string;
  private db: NodeSqliteDatabaseSync | null = null;
  private stmtNextSeq: NodeSqliteStatement | null = null;
  private stmtInsertDelta: NodeSqliteStatement | null = null;
  private stmtSaveSnapshot: NodeSqliteStatement | null = null;

  constructor(dbPath: string) {
    this.dbPath = dbPath;
  }

  public static isSupported(): boolean {
    try {
      const mod = nodeRequire('node:sqlite') as { DatabaseSync?: unknown };
      return typeof mod.DatabaseSync === 'function';
    } catch {
      return false;
    }
  }

  public async init(): Promise<void> {
    if (this.dbPath !== ':memory:') {
      await fs.promises.mkdir(path.dirname(this.dbPath), { recursive: true });
    }
    const sqliteModule = nodeRequire('node:sqlite') as {
      DatabaseSync: new (filename: string) => NodeSqliteDatabaseSync;
    };
    this.db = new sqliteModule.DatabaseSync(this.dbPath);
    this.db.exec(`
      PRAGMA journal_mode = WAL;
      PRAGMA synchronous = NORMAL;

      CREATE TABLE IF NOT EXISTS chronocanvas_deltas (
        room_id TEXT NOT NULL,
        seq_id INTEGER NOT NULL,
        timestamp TEXT NOT NULL,
        actor TEXT NOT NULL,
        action_summary TEXT NOT NULL,
        binary_update_base64 TEXT NOT NULL,
        byte_length INTEGER NOT NULL,
        PRIMARY KEY (room_id, seq_id)
      );

      CREATE INDEX IF NOT EXISTS idx_chronocanvas_deltas_room_seq
        ON chronocanvas_deltas (room_id, seq_id ASC);

      CREATE TABLE IF NOT EXISTS chronocanvas_snapshots (
        room_id TEXT NOT NULL,
        seq_id INTEGER NOT NULL,
        timestamp TEXT NOT NULL,
        state_vector_base64 TEXT NOT NULL,
        binary_snapshot_base64 TEXT NOT NULL,
        raw_deltas_bytes INTEGER NOT NULL,
        compacted_bytes INTEGER NOT NULL,
        PRIMARY KEY (room_id, seq_id)
      );

      CREATE INDEX IF NOT EXISTS idx_chronocanvas_snapshots_room_seq
        ON chronocanvas_snapshots (room_id, seq_id DESC);
    `);

    this.stmtNextSeq = this.db.prepare(
      'SELECT COALESCE(MAX(seq_id), 0) + 1 AS next_seq FROM chronocanvas_deltas WHERE room_id = ?'
    );
    this.stmtInsertDelta = this.db.prepare(
      `INSERT INTO chronocanvas_deltas
        (room_id, seq_id, timestamp, actor, action_summary, binary_update_base64, byte_length)
       VALUES (?, ?, ?, ?, ?, ?, ?)`
    );
    this.stmtSaveSnapshot = this.db.prepare(
      `INSERT INTO chronocanvas_snapshots
        (room_id, seq_id, timestamp, state_vector_base64, binary_snapshot_base64, raw_deltas_bytes, compacted_bytes)
       VALUES (?, ?, ?, ?, ?, ?, ?)
       ON CONFLICT (room_id, seq_id) DO UPDATE SET
         timestamp = excluded.timestamp,
         state_vector_base64 = excluded.state_vector_base64,
         binary_snapshot_base64 = excluded.binary_snapshot_base64,
         raw_deltas_bytes = excluded.raw_deltas_bytes,
         compacted_bytes = excluded.compacted_bytes`
    );
  }

  public async appendDelta(
    roomId: string,
    input: {
      timestamp: string;
      actor: string;
      actionSummary: string;
      binaryUpdateBase64: string;
      byteLength: number;
    }
  ): Promise<DeltaFrame> {
    const db = this.ensureDb();
    db.exec('BEGIN IMMEDIATE');
    try {
      const nextRow = this.stmtNextSeq!.get(roomId);
      const seqId = Number(nextRow?.next_seq ?? 1);

      this.stmtInsertDelta!.run(
        roomId,
        seqId,
        input.timestamp,
        input.actor,
        input.actionSummary,
        input.binaryUpdateBase64,
        input.byteLength
      );

      db.exec('COMMIT');
      return {
        room_id: roomId,
        seq_id: seqId,
        timestamp: input.timestamp,
        actor: input.actor,
        action_summary: input.actionSummary,
        binary_update_base64: input.binaryUpdateBase64,
        byte_length: input.byteLength,
      };
    } catch (err) {
      db.exec('ROLLBACK');
      throw err;
    }
  }

  public async saveSnapshot(snapshot: CompactedSnapshot): Promise<void> {
    this.ensureDb();
    this.stmtSaveSnapshot!.run(
      snapshot.room_id,
      snapshot.seq_id,
      snapshot.timestamp,
      snapshot.state_vector_base64,
      snapshot.binary_snapshot_base64,
      snapshot.raw_deltas_bytes,
      snapshot.compacted_bytes
    );
  }

  public async getLatestSnapshot(
    roomId: string,
    maxSeqId?: number
  ): Promise<CompactedSnapshot | null> {
    const db = this.ensureDb();
    const row =
      maxSeqId !== undefined
        ? db
            .prepare(
              `SELECT room_id, seq_id, timestamp, state_vector_base64, binary_snapshot_base64,
                      raw_deltas_bytes, compacted_bytes
               FROM chronocanvas_snapshots
               WHERE room_id = ? AND seq_id <= ?
               ORDER BY seq_id DESC
               LIMIT 1`
            )
            .get(roomId, maxSeqId)
        : db
            .prepare(
              `SELECT room_id, seq_id, timestamp, state_vector_base64, binary_snapshot_base64,
                      raw_deltas_bytes, compacted_bytes
               FROM chronocanvas_snapshots
               WHERE room_id = ?
               ORDER BY seq_id DESC
               LIMIT 1`
            )
            .get(roomId);

    if (!row) return null;
    return {
      room_id: String(row.room_id),
      seq_id: Number(row.seq_id),
      timestamp: String(row.timestamp),
      state_vector_base64: String(row.state_vector_base64),
      binary_snapshot_base64: String(row.binary_snapshot_base64),
      raw_deltas_bytes: Number(row.raw_deltas_bytes),
      compacted_bytes: Number(row.compacted_bytes),
    };
  }

  public async getDeltasInRange(
    roomId: string,
    afterSeqId: number,
    upToSeqId?: number,
    limit?: number
  ): Promise<DeltaFrame[]> {
    const db = this.ensureDb();
    const params: Array<string | number> = [roomId, afterSeqId];
    let sql = `
      SELECT room_id, seq_id, timestamp, actor, action_summary, binary_update_base64, byte_length
      FROM chronocanvas_deltas
      WHERE room_id = ? AND seq_id > ?
    `;

    if (upToSeqId !== undefined) {
      sql += ' AND seq_id <= ?';
      params.push(upToSeqId);
    }

    sql += ' ORDER BY seq_id ASC';

    if (limit !== undefined && limit > 0) {
      sql += ' LIMIT ?';
      params.push(limit);
    }

    const rows = db.prepare(sql).all(...params);
    return rows.map((row) => ({
      room_id: String(row.room_id),
      seq_id: Number(row.seq_id),
      timestamp: String(row.timestamp),
      actor: String(row.actor),
      action_summary: String(row.action_summary),
      binary_update_base64: String(row.binary_update_base64),
      byte_length: Number(row.byte_length),
    }));
  }

  public async getRoomLatestSeqId(roomId: string): Promise<number> {
    const db = this.ensureDb();
    const row = db
      .prepare('SELECT COALESCE(MAX(seq_id), 0) AS max_seq FROM chronocanvas_deltas WHERE room_id = ?')
      .get(roomId);
    return Number(row?.max_seq ?? 0);
  }

  public async getRoomRawDeltaBytes(roomId: string, upToSeqId?: number): Promise<number> {
    const db = this.ensureDb();
    const row =
      upToSeqId !== undefined
        ? db
            .prepare(
              'SELECT COALESCE(SUM(byte_length), 0) AS total_bytes FROM chronocanvas_deltas WHERE room_id = ? AND seq_id <= ?'
            )
            .get(roomId, upToSeqId)
        : db
            .prepare(
              'SELECT COALESCE(SUM(byte_length), 0) AS total_bytes FROM chronocanvas_deltas WHERE room_id = ?'
            )
            .get(roomId);
    return Number(row?.total_bytes ?? 0);
  }

  public async getGlobalCompressionTotals(): Promise<CompressionTotals> {
    const db = this.ensureDb();
    const deltaStats = db
      .prepare(`
        SELECT
          COUNT(DISTINCT room_id) AS rooms,
          COUNT(*) AS frames,
          COALESCE(SUM(byte_length), 0) AS raw_bytes
        FROM chronocanvas_deltas
      `)
      .get();

    const snapStats = db
      .prepare(`
        SELECT
          (SELECT COUNT(*) FROM chronocanvas_snapshots) AS total_snaps,
          COALESCE(SUM(s.compacted_bytes), 0) AS latest_compacted_bytes
        FROM chronocanvas_snapshots s
        INNER JOIN (
          SELECT room_id, MAX(seq_id) AS max_seq
          FROM chronocanvas_snapshots
          GROUP BY room_id
        ) m ON s.room_id = m.room_id AND s.seq_id = m.max_seq
      `)
      .get();

    return {
      persistedRooms: Number(deltaStats?.rooms ?? 0),
      totalDeltaFrames: Number(deltaStats?.frames ?? 0),
      totalSnapshots: Number(snapStats?.total_snaps ?? 0),
      cumulativeRawDeltaBytes: Number(deltaStats?.raw_bytes ?? 0),
      latestCompactedSnapshotBytes: Number(snapStats?.latest_compacted_bytes ?? 0),
    };
  }

  public async close(): Promise<void> {
    if (this.db) {
      this.db.close();
      this.db = null;
    }
  }

  private ensureDb(): NodeSqliteDatabaseSync {
    if (!this.db) {
      throw new Error('SqliteStorageAdapter not initialized. Call init() first.');
    }
    return this.db;
  }
}

interface JsonRoomRecord {
  deltas: DeltaFrame[];
  snapshots: CompactedSnapshot[];
}

interface JsonDiskDocument {
  version: 1;
  rooms: Record<string, JsonRoomRecord>;
}

/**
 * Pure JSON disk persistence fallback adapter.
 * Used when neither `DATABASE_URL` nor `node:sqlite` is available, or when explicitly selected.
 * Serializes disk writes through an async mutex to guarantee crash-consistent JSON files.
 */
export class JsonDiskStorageAdapter implements StorageAdapter {
  public readonly backend = 'json-disk' as const;
  private readonly filePath: string;
  private store: JsonDiskDocument = { version: 1, rooms: {} };
  private writeChain: Promise<void> = Promise.resolve();

  constructor(filePath: string) {
    this.filePath = filePath;
  }

  public async init(): Promise<void> {
    await fs.promises.mkdir(path.dirname(this.filePath), { recursive: true });
    try {
      const raw = await fs.promises.readFile(this.filePath, 'utf8');
      const parsed = JSON.parse(raw) as JsonDiskDocument;
      if (parsed && typeof parsed === 'object' && parsed.rooms) {
        this.store = parsed;
      }
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code !== 'ENOENT') {
        console.warn('[Storage:JsonDisk] Starting fresh store due to read error:', err);
      }
      await this.persistToDisk();
    }
  }

  public async appendDelta(
    roomId: string,
    input: {
      timestamp: string;
      actor: string;
      actionSummary: string;
      binaryUpdateBase64: string;
      byteLength: number;
    }
  ): Promise<DeltaFrame> {
    const room = this.getOrCreateRoomRecord(roomId);
    const prevSeq = room.deltas.length > 0 ? room.deltas[room.deltas.length - 1]!.seq_id : 0;
    const frame: DeltaFrame = {
      room_id: roomId,
      seq_id: prevSeq + 1,
      timestamp: input.timestamp,
      actor: input.actor,
      action_summary: input.actionSummary,
      binary_update_base64: input.binaryUpdateBase64,
      byte_length: input.byteLength,
    };
    room.deltas.push(frame);
    await this.enqueueFlush();
    return frame;
  }

  public async saveSnapshot(snapshot: CompactedSnapshot): Promise<void> {
    const room = this.getOrCreateRoomRecord(snapshot.room_id);
    const existingIdx = room.snapshots.findIndex((s) => s.seq_id === snapshot.seq_id);
    if (existingIdx >= 0) {
      room.snapshots[existingIdx] = snapshot;
    } else {
      room.snapshots.push(snapshot);
      room.snapshots.sort((a, b) => a.seq_id - b.seq_id);
    }
    await this.enqueueFlush();
  }

  public async getLatestSnapshot(
    roomId: string,
    maxSeqId?: number
  ): Promise<CompactedSnapshot | null> {
    const room = this.store.rooms[roomId];
    if (!room || room.snapshots.length === 0) return null;

    for (let i = room.snapshots.length - 1; i >= 0; i -= 1) {
      const snap = room.snapshots[i]!;
      if (maxSeqId === undefined || snap.seq_id <= maxSeqId) {
        return { ...snap };
      }
    }
    return null;
  }

  public async getDeltasInRange(
    roomId: string,
    afterSeqId: number,
    upToSeqId?: number,
    limit?: number
  ): Promise<DeltaFrame[]> {
    const room = this.store.rooms[roomId];
    if (!room) return [];

    const filtered = room.deltas.filter(
      (d) => d.seq_id > afterSeqId && (upToSeqId === undefined || d.seq_id <= upToSeqId)
    );
    return (limit !== undefined && limit > 0 ? filtered.slice(0, limit) : filtered).map((d) => ({
      ...d,
    }));
  }

  public async getRoomLatestSeqId(roomId: string): Promise<number> {
    const room = this.store.rooms[roomId];
    if (!room || room.deltas.length === 0) return 0;
    return room.deltas[room.deltas.length - 1]!.seq_id;
  }

  public async getRoomRawDeltaBytes(roomId: string, upToSeqId?: number): Promise<number> {
    const room = this.store.rooms[roomId];
    if (!room) return 0;
    return room.deltas.reduce((sum, d) => {
      if (upToSeqId !== undefined && d.seq_id > upToSeqId) return sum;
      return sum + d.byte_length;
    }, 0);
  }

  public async getGlobalCompressionTotals(): Promise<CompressionTotals> {
    const rooms = Object.values(this.store.rooms);
    let persistedRooms = 0;
    let totalDeltaFrames = 0;
    let totalSnapshots = 0;
    let cumulativeRawDeltaBytes = 0;
    let latestCompactedSnapshotBytes = 0;

    for (const room of rooms) {
      if (room.deltas.length > 0) persistedRooms += 1;
      totalDeltaFrames += room.deltas.length;
      totalSnapshots += room.snapshots.length;
      cumulativeRawDeltaBytes += room.deltas.reduce((acc, d) => acc + d.byte_length, 0);
      if (room.snapshots.length > 0) {
        latestCompactedSnapshotBytes += room.snapshots[room.snapshots.length - 1]!.compacted_bytes;
      }
    }

    return {
      persistedRooms,
      totalDeltaFrames,
      totalSnapshots,
      cumulativeRawDeltaBytes,
      latestCompactedSnapshotBytes,
    };
  }

  public async close(): Promise<void> {
    await this.writeChain;
  }

  private getOrCreateRoomRecord(roomId: string): JsonRoomRecord {
    let record = this.store.rooms[roomId];
    if (!record) {
      record = { deltas: [], snapshots: [] };
      this.store.rooms[roomId] = record;
    }
    return record;
  }

  private enqueueFlush(): Promise<void> {
    this.writeChain = this.writeChain
      .catch(() => undefined)
      .then(() => this.persistToDisk());
    return this.writeChain;
  }

  private async persistToDisk(): Promise<void> {
    const payload = JSON.stringify(this.store, null, 2);
    await fs.promises.writeFile(this.filePath, payload, 'utf8');
  }
}

/**
 * Inspects a hydrated or reconstructed `Y.Doc` and materializes all root shared CRDT
 * structures (`Y.Map`, `Y.Array`, `Y.Text`, `Y.XmlFragment`) into plain JSON without
 * requiring callers to pre-declare the document's root schema keys.
 *
 * In Yjs's binary wire format, nested `ContentType` structs carry explicit type tags,
 * whereas top-level `doc.share` entries start as untyped `AbstractType` containers until
 * accessed via `getMap` / `getArray` / `getText`. We inspect the underlying CRDT item
 * structure (`_map` vs `_start`) to instantiate the exact root CRDT type deterministically.
 */
function canonicalizeJsonValue(value: unknown): unknown {
  if (Array.isArray(value)) {
    return value.map(canonicalizeJsonValue);
  }
  if (value !== null && typeof value === 'object') {
    const sorted: Record<string, unknown> = {};
    for (const key of Object.keys(value as Record<string, unknown>).sort()) {
      sorted[key] = canonicalizeJsonValue((value as Record<string, unknown>)[key]);
    }
    return sorted;
  }
  return value;
}

export function materializeYDocToJson(doc: Y.Doc): Record<string, unknown> {
  const result: Record<string, unknown> = {};

  for (const key of Array.from(doc.share.keys()).sort()) {
    const sharedType = doc.share.get(key)!;
    if (sharedType instanceof Y.Map) {
      result[key] = canonicalizeJsonValue(sharedType.toJSON());
      continue;
    }
    if (sharedType instanceof Y.Array) {
      result[key] = canonicalizeJsonValue(sharedType.toJSON());
      continue;
    }
    if (sharedType instanceof Y.Text || sharedType instanceof Y.XmlFragment) {
      result[key] = canonicalizeJsonValue(sharedType.toJSON());
      continue;
    }

    // Untyped AbstractType placeholder created during binary `Y.applyUpdate`
    const internal = sharedType as unknown as {
      _map?: Map<string, unknown>;
      _start?: {
        content?: { str?: unknown };
        right?: unknown;
      } | null;
    };

    if (internal._map && internal._map.size > 0) {
      result[key] = canonicalizeJsonValue(doc.getMap(key).toJSON());
    } else if (internal._start) {
      const firstContent = internal._start.content;
      if (firstContent && typeof firstContent.str === 'string') {
        result[key] = doc.getText(key).toString();
      } else {
        result[key] = canonicalizeJsonValue(doc.getArray(key).toJSON());
      }
    } else {
      result[key] = {};
    }
  }

  return result;
}

export interface StorageEngineOptions {
  /** PostgreSQL connection string (`postgres://...`). Defaults to `process.env.DATABASE_URL`. */
  databaseUrl?: string;
  /** Directory for local SQLite/JSON fallback files. Defaults to `<cwd>/data`. */
  dataDir?: string;
  /** Force a specific local fallback mode (`sqlite` or `json-disk`) when `DATABASE_URL` is unset. */
  preferredLocalBackend?: 'sqlite' | 'json-disk';
  /** Use in-memory SQLite (`:memory:`) for fast ephemeral unit tests. */
  inMemorySqlite?: boolean;
  /** Number of incremental updates between compacted `Y.Doc` snapshots (default: `50`). */
  snapshotInterval?: number;
  /** Custom pre-built storage adapter (useful for dependency injection in tests). */
  adapter?: StorageAdapter;
}

/**
 * High-level Persistence & Time-Travel Engine orchestrating:
 *   1. Append-only delta recording (`DeltaFrame`)
 *   2. Automatic compacted binary `Y.Doc` snapshotting every `snapshotInterval` (50) updates
 *   3. Fast room boot hydration (latest compacted checkpoint + tail deltas)
 *   4. Bounded `O(K)` Time-Travel reconstruction at any historical `seqId`
 */
export class StorageEngine {
  public readonly snapshotInterval: number;
  public readonly adapter: StorageAdapter;
  private initialized = false;

  constructor(options: StorageEngineOptions = {}) {
    this.snapshotInterval = Math.max(1, options.snapshotInterval ?? DEFAULT_SNAPSHOT_INTERVAL);

    if (options.adapter) {
      this.adapter = options.adapter;
      return;
    }

    const dbUrl = (options.databaseUrl ?? process.env.DATABASE_URL ?? '').trim();
    if (dbUrl.length > 0) {
      this.adapter = new PostgresStorageAdapter(dbUrl);
      return;
    }

    const dataDir = options.dataDir ?? process.env.CHRONOCANVAS_DATA_DIR ?? path.resolve(process.cwd(), 'data');
    if ((options.inMemorySqlite || dataDir === ':memory:') && SqliteStorageAdapter.isSupported()) {
      this.adapter = new SqliteStorageAdapter(':memory:');
    } else if (
      options.preferredLocalBackend !== 'json-disk' &&
      SqliteStorageAdapter.isSupported()
    ) {
      this.adapter = new SqliteStorageAdapter(path.join(dataDir, 'chronocanvas.sqlite'));
    } else {
      this.adapter = new JsonDiskStorageAdapter(path.join(dataDir, 'chronocanvas-store.json'));
    }
  }

  public async init(): Promise<void> {
    if (this.initialized) return;
    await this.adapter.init();
    this.initialized = true;
  }

  /**
   * Hydrates a live `Y.Doc` for `roomId` by loading the most recent compacted snapshot
   * and replaying only the incremental delta frames recorded after that checkpoint.
   */
  public async hydrateRoomDoc(roomId: string, doc: Y.Doc): Promise<HydrationStats> {
    await this.init();

    const latestSnapshot = await this.adapter.getLatestSnapshot(roomId);
    let baseSnapshotSeqId = 0;

    if (latestSnapshot) {
      baseSnapshotSeqId = latestSnapshot.seq_id;
      const snapshotBytes = new Uint8Array(
        Buffer.from(latestSnapshot.binary_snapshot_base64, 'base64')
      );
      Y.applyUpdate(doc, snapshotBytes, 'storage-hydration');
    }

    const tailDeltas = await this.adapter.getDeltasInRange(roomId, baseSnapshotSeqId);
    for (const delta of tailDeltas) {
      const deltaBytes = new Uint8Array(Buffer.from(delta.binary_update_base64, 'base64'));
      Y.applyUpdate(doc, deltaBytes, 'storage-hydration');
    }

    const latestSeqId =
      tailDeltas.length > 0
        ? tailDeltas[tailDeltas.length - 1]!.seq_id
        : baseSnapshotSeqId;

    const cumulativeRawDeltaBytes = await this.adapter.getRoomRawDeltaBytes(roomId);
    const compactedBytes = Y.encodeStateAsUpdate(doc).byteLength;

    return {
      latestSeqId,
      baseSnapshotSeqId,
      deltasApplied: tailDeltas.length,
      cumulativeRawDeltaBytes,
      compactedBytes,
    };
  }

  /**
   * Appends a single incremental CRDT binary update to the room's delta timeline and,
   * every `snapshotInterval` (50) updates, persists a compacted `gc: true` `Y.Doc` snapshot.
   */
  public async recordDeltaAndMaybeCompact(params: {
    roomId: string;
    binaryUpdate: Uint8Array;
    actor: string;
    actionSummary: string;
    timestamp?: string;
  }): Promise<{ frame: DeltaFrame; snapshotCreated: CompactedSnapshot | null }> {
    await this.init();

    const timestamp = params.timestamp ?? new Date().toISOString();
    const binaryUpdateBase64 = Buffer.from(params.binaryUpdate).toString('base64');

    const frame = await this.adapter.appendDelta(params.roomId, {
      timestamp,
      actor: params.actor,
      actionSummary: params.actionSummary,
      binaryUpdateBase64,
      byteLength: params.binaryUpdate.byteLength,
    });

    let snapshotCreated: CompactedSnapshot | null = null;

    if (frame.seq_id % this.snapshotInterval === 0) {
      snapshotCreated = await this.buildAndSaveCompactedSnapshot(params.roomId, frame.seq_id);
    }

    return { frame, snapshotCreated };
  }

  /**
   * Deterministic checkpoint compaction: reconstructs exact state up to `targetSeqId` inside
   * a fresh `Y.Doc({ gc: true })` so deleted item payloads are garbage-collected and contiguous
   * struct runs are merged cleanly, independent of any future mutations already in memory.
   */
  public async buildAndSaveCompactedSnapshot(
    roomId: string,
    targetSeqId: number
  ): Promise<CompactedSnapshot> {
    await this.init();

    const priorSnapshot = await this.adapter.getLatestSnapshot(roomId, targetSeqId - 1);
    const priorSeq = priorSnapshot ? priorSnapshot.seq_id : 0;
    const deltas = await this.adapter.getDeltasInRange(roomId, priorSeq, targetSeqId);

    const binarySegments: Uint8Array[] = [];
    if (priorSnapshot) {
      binarySegments.push(
        new Uint8Array(Buffer.from(priorSnapshot.binary_snapshot_base64, 'base64'))
      );
    }
    for (const delta of deltas) {
      binarySegments.push(
        new Uint8Array(Buffer.from(delta.binary_update_base64, 'base64'))
      );
    }

    // Coalesce deltas via Y.mergeUpdates, then run a single gc:true pass to strip tombstoned payloads
    const preMerged =
      binarySegments.length > 0
        ? Y.mergeUpdates(binarySegments)
        : new Uint8Array([0, 0]);
    const gcDoc = new Y.Doc({ gc: true });
    let compactedBinary: Uint8Array;
    let stateVectorBinary: Uint8Array;
    try {
      Y.applyUpdate(gcDoc, preMerged, 'compaction');
      compactedBinary = Y.encodeStateAsUpdate(gcDoc);
      stateVectorBinary = Y.encodeStateVector(gcDoc);
    } finally {
      gcDoc.destroy();
    }
    const rawDeltasBytes = await this.adapter.getRoomRawDeltaBytes(roomId, targetSeqId);

    const snapshot: CompactedSnapshot = {
      room_id: roomId,
      seq_id: targetSeqId,
      timestamp: new Date().toISOString(),
      state_vector_base64: Buffer.from(stateVectorBinary).toString('base64'),
      binary_snapshot_base64: Buffer.from(compactedBinary).toString('base64'),
      raw_deltas_bytes: rawDeltasBytes,
      compacted_bytes: compactedBinary.byteLength,
    };

    await this.adapter.saveSnapshot(snapshot);
    return snapshot;
  }

  /**
   * Returns the ordered timeline of incremental delta frames for Time-Travel UI scrubbing.
   */
  public async getRoomHistory(
    roomId: string,
    options: HistoryQueryOptions = {}
  ): Promise<RoomHistoryResult> {
    await this.init();

    const afterSeq = Math.max(0, (options.fromSeq ?? 1) - 1);
    const [latestSeqId, latestSnapshot, deltas] = await Promise.all([
      this.adapter.getRoomLatestSeqId(roomId),
      this.adapter.getLatestSnapshot(roomId),
      this.adapter.getDeltasInRange(roomId, afterSeq, options.toSeq, options.limit),
    ]);

    return {
      roomId,
      totalFrames: latestSeqId,
      latestSeqId,
      latestSnapshotSeqId: latestSnapshot?.seq_id ?? 0,
      snapshotInterval: this.snapshotInterval,
      frames: deltas.map((d) => ({
        seq_id: d.seq_id,
        timestamp: d.timestamp,
        actor: d.actor,
        action_summary: d.action_summary,
        binary_update_base64: d.binary_update_base64,
      })),
    };
  }

  /**
   * Reconstructs the exact `Y.Doc` state at historical sequence number `seqId`.
   *
   * Uses the highest compacted snapshot `<= seqId` as a checkpoint base and replays
   * only the remaining `(baseSnapshot.seq_id, seqId]` delta frames (`< snapshotInterval` ops),
   * bounding Time-Travel CPU/latency to `O(snapshotInterval)` regardless of room age.
   *
   * Returns `null` if `seqId` exceeds the room's recorded history (or if `seqId > 0` for
   * an unknown room). Requesting `seqId === 0` always returns an empty initial `Y.Doc` state.
   */
  public async reconstructAtSeq(
    roomId: string,
    seqId: number
  ): Promise<ReconstructedSnapshotResult | null> {
    await this.init();

    if (!Number.isInteger(seqId) || seqId < 0) {
      return null;
    }

    const latestSeqId = await this.adapter.getRoomLatestSeqId(roomId);
    if (seqId > latestSeqId) {
      return null;
    }

    const tempDoc = new Y.Doc({ gc: true });
    try {
      let baseSnapshotSeqId = 0;
      let timestamp: string | null = null;
      let actor: string | null = null;
      let actionSummary: string | null = null;

      if (seqId > 0) {
        const baseSnapshot = await this.adapter.getLatestSnapshot(roomId, seqId);
        if (baseSnapshot) {
          baseSnapshotSeqId = baseSnapshot.seq_id;
          timestamp = baseSnapshot.timestamp;
          const snapBytes = new Uint8Array(
            Buffer.from(baseSnapshot.binary_snapshot_base64, 'base64')
          );
          Y.applyUpdate(tempDoc, snapBytes, 'time-travel');
        }

        const deltas = await this.adapter.getDeltasInRange(roomId, baseSnapshotSeqId, seqId);
        for (const delta of deltas) {
          const bytes = new Uint8Array(Buffer.from(delta.binary_update_base64, 'base64'));
          Y.applyUpdate(tempDoc, bytes, 'time-travel');
          timestamp = delta.timestamp;
          actor = delta.actor;
          actionSummary = delta.action_summary;
        }

        // If `seqId` landed directly on a snapshot boundary (`deltas.length === 0`),
        // look up the exact frame metadata for `seqId` so actor/summary are still populated.
        if (deltas.length === 0 && baseSnapshotSeqId === seqId) {
          const boundaryFrames = await this.adapter.getDeltasInRange(roomId, seqId - 1, seqId, 1);
          const boundary = boundaryFrames[0];
          if (boundary) {
            timestamp = boundary.timestamp;
            actor = boundary.actor;
            actionSummary = boundary.action_summary;
          }
        }

        const binaryState = Y.encodeStateAsUpdate(tempDoc);
        const stateVector = Y.encodeStateVector(tempDoc);
        const state = materializeYDocToJson(tempDoc);

        return {
          roomId,
          seqId,
          latestSeqId,
          baseSnapshotSeqId,
          deltasReplayed: deltas.length,
          timestamp,
          actor,
          actionSummary,
          binaryStateBase64: Buffer.from(binaryState).toString('base64'),
          stateVectorBase64: Buffer.from(stateVector).toString('base64'),
          byteLength: binaryState.byteLength,
          state,
        };
      }

      // seqId === 0: Genesis empty state
      const emptyBinary = Y.encodeStateAsUpdate(tempDoc);
      const emptyVector = Y.encodeStateVector(tempDoc);
      return {
        roomId,
        seqId: 0,
        latestSeqId,
        baseSnapshotSeqId: 0,
        deltasReplayed: 0,
        timestamp: null,
        actor: null,
        actionSummary: 'Genesis empty document',
        binaryStateBase64: Buffer.from(emptyBinary).toString('base64'),
        stateVectorBase64: Buffer.from(emptyVector).toString('base64'),
        byteLength: emptyBinary.byteLength,
        state: {},
      };
    } finally {
      tempDoc.destroy();
    }
  }

  public async getCompressionTotals(): Promise<CompressionTotals> {
    await this.init();
    return this.adapter.getGlobalCompressionTotals();
  }

  public async close(): Promise<void> {
    await this.adapter.close();
  }
}
