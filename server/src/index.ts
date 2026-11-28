/**
 * @module index
 * @description Production HTTP + WebSocket Synchronization Server Entrypoint for ChronoCanvas.
 *
 * Exposes:
 *   - `WS  /ws/:roomId`                         Binary Yjs Sync (Step 1, Step 2, Updates) & Awareness
 *   - `GET /api/rooms/:roomId/history`          Ordered incremental delta frames for Time-Travel scrubbing
 *   - `GET /api/rooms/:roomId/snapshot/:seqId`  Reconstructed `Y.Doc` state at any historical `seq_id`
 *   - `GET /api/metrics`                        Active rooms, peers, msg/s, latency, CRDT compression savings
 */

import * as http from 'node:http';
import * as path from 'node:path';
import { fileURLToPath } from 'node:url';
import express, { type Express, type Request, type Response, type NextFunction } from 'express';
import { WebSocketServer, type WebSocket } from 'ws';

import { createPubSubBus, type CreatePubSubOptions, type PubSubBus } from './pubsub.js';
import { StorageEngine, type StorageEngineOptions } from './storage.js';
import { SyncEngine, type SyncEngineOptions } from './syncEngine.js';
import { generateArchitecturePlan } from './aiArchitect.js';

const ROOM_ID_PATTERN = /^[a-zA-Z0-9._:-]{1,128}$/;
const HEARTBEAT_INTERVAL_MS = 30_000;

interface AliveTrackedWebSocket extends WebSocket {
  isAlive?: boolean;
}

export interface ChronoCanvasServerConfig {
  port?: number;
  host?: string;
  pubsub?: CreatePubSubOptions;
  storage?: StorageEngineOptions;
  sync?: Omit<SyncEngineOptions, 'storage' | 'pubsub'>;
  heartbeatIntervalMs?: number;
}

export interface ChronoCanvasServerInstance {
  readonly app: Express;
  readonly httpServer: http.Server;
  readonly wss: WebSocketServer;
  readonly pubsub: PubSubBus;
  readonly storage: StorageEngine;
  readonly syncEngine: SyncEngine;
  listen(port?: number, host?: string): Promise<number>;
  close(): Promise<void>;
}

function validateRoomId(roomId: string): boolean {
  return ROOM_ID_PATTERN.test(roomId);
}

/**
 * Builds and wires a complete ChronoCanvas HTTP + WebSocket server instance.
 * Exported as a factory so integration tests and multi-node topologies can instantiate
 * isolated nodes cleanly in-process or on ephemeral TCP ports (`port: 0`).
 */
export async function createChronoCanvasServer(
  config: ChronoCanvasServerConfig = {}
): Promise<ChronoCanvasServerInstance> {
  const storage = new StorageEngine(config.storage);
  await storage.init();

  let syncEngineRef: SyncEngine | null = null;
  const pubsub = createPubSubBus({
    ...config.pubsub,
    onLatencySample: (ms) => {
      syncEngineRef?.recordLatencySample(ms);
      config.pubsub?.onLatencySample?.(ms);
    },
  });

  const syncEngine = new SyncEngine({
    storage,
    pubsub,
    ...config.sync,
  });
  syncEngineRef = syncEngine;

  const app = express();
  app.disable('x-powered-by');
  app.use(express.json({ limit: '1mb' }));

  // Permissive CORS headers for browser-based ChronoCanvas architecture studio clients
  app.use((req: Request, res: Response, next: NextFunction) => {
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
    res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization, X-ChronoCanvas-Actor');
    if (req.method === 'OPTIONS') {
      res.status(204).end();
      return;
    }
    next();
  });

  /**
   * Health probe endpoint for Kubernetes / container orchestrators.
   */
  app.get('/healthz', (_req: Request, res: Response) => {
    res.status(200).json({
      status: 'ok',
      nodeId: pubsub.nodeId,
      pubsubMode: pubsub.mode,
      storageBackend: storage.adapter.backend,
    });
  });

  /**
   * GET /api/rooms/:roomId/history
   * Returns the ordered timeline of timestamped incremental delta frames for Time-Travel scrubbing.
   */
  app.get(
    '/api/rooms/:roomId/history',
    async (req: Request, res: Response, next: NextFunction) => {
      try {
        const roomId = String(req.params.roomId ?? '');
        if (!validateRoomId(roomId)) {
          res.status(400).json({ error: 'Invalid roomId format.' });
          return;
        }

        const fromSeqRaw = req.query.fromSeq !== undefined ? Number(req.query.fromSeq) : undefined;
        const toSeqRaw = req.query.toSeq !== undefined ? Number(req.query.toSeq) : undefined;
        const limitRaw = req.query.limit !== undefined ? Number(req.query.limit) : undefined;

        if (
          (fromSeqRaw !== undefined && (!Number.isInteger(fromSeqRaw) || fromSeqRaw < 0)) ||
          (toSeqRaw !== undefined && (!Number.isInteger(toSeqRaw) || toSeqRaw < 0)) ||
          (limitRaw !== undefined && (!Number.isInteger(limitRaw) || limitRaw < 1))
        ) {
          res.status(400).json({
            error: 'Query parameters fromSeq, toSeq, and limit must be valid integers.',
          });
          return;
        }

        // Flush any in-flight persistence writes for read-after-write consistency
        await syncEngine.flushRoom(roomId);

        const history = await storage.getRoomHistory(roomId, {
          fromSeq: fromSeqRaw,
          toSeq: toSeqRaw,
          limit: limitRaw,
        });

        res.status(200).json(history);
      } catch (err) {
        next(err);
      }
    }
  );

  /**
   * GET /api/rooms/:roomId/snapshot/:seqId
   * Reconstructs and returns the exact `Y.Doc` state (both binary CRDT update/vector and
   * materialized JSON) at historical sequence number `:seqId`.
   */
  app.get(
    '/api/rooms/:roomId/snapshot/:seqId',
    async (req: Request, res: Response, next: NextFunction) => {
      try {
        const roomId = String(req.params.roomId ?? '');
        if (!validateRoomId(roomId)) {
          res.status(400).json({ error: 'Invalid roomId format.' });
          return;
        }

        const seqIdStr = String(req.params.seqId ?? '');
        if (!/^\d+$/.test(seqIdStr)) {
          res.status(400).json({ error: 'Parameter seqId must be a non-negative integer.' });
          return;
        }
        const seqId = Number(seqIdStr);

        await syncEngine.flushRoom(roomId);

        const snapshot = await storage.reconstructAtSeq(roomId, seqId);
        if (!snapshot) {
          res.status(404).json({
            error: `Snapshot at seqId ${seqId} not found for room "${roomId}".`,
            roomId,
            requestedSeqId: seqId,
          });
          return;
        }

        res.status(200).json(snapshot);
      } catch (err) {
        next(err);
      }
    }
  );

  /**
   * POST /api/rooms/:roomId/ai-architect
   * Generates structured graph operations (`add_nodes`, `add_edges`, `annotate`) from a
   * natural-language system design prompt + current canvas JSON state (via `GEMINI_API_KEY`
   * or deterministic template fallback) and applies them live into the room's `Y.Doc`
   * as actor `AI-Architect`.
   */
  app.post(
    '/api/rooms/:roomId/ai-architect',
    async (req: Request, res: Response, next: NextFunction) => {
      try {
        const roomId = String(req.params.roomId ?? '');
        if (!validateRoomId(roomId)) {
          res.status(400).json({ error: 'Invalid roomId format.' });
          return;
        }

        const body = (req.body ?? {}) as {
          prompt?: unknown;
          canvasState?: unknown;
          stepDelayMs?: unknown;
        };

        const prompt = typeof body.prompt === 'string' ? body.prompt.trim() : '';
        if (!prompt || prompt.length > 2_000) {
          res.status(400).json({
            error: 'Field "prompt" is required and must be 1..2000 characters.',
          });
          return;
        }

        const currentCanvas =
          body.canvasState ?? syncEngine.getLiveRoomSnapshot(roomId) ?? {};

        const plan = await generateArchitecturePlan({
          prompt,
          canvasState: currentCanvas,
        });

        const stepDelayMs =
          typeof body.stepDelayMs === 'number' && Number.isFinite(body.stepDelayMs)
            ? body.stepDelayMs
            : undefined;

        const execution = await syncEngine.applyAiArchitectPlan(roomId, plan, {
          stepDelayMs,
        });

        res.status(200).json({
          roomId,
          actor: 'AI-Architect',
          source: plan.source,
          summary: plan.summary,
          preSeqId: execution.preSeqId,
          postSeqId: execution.postSeqId,
          stepsApplied: execution.stepsApplied,
          operations: {
            add_nodes: plan.add_nodes,
            add_edges: plan.add_edges,
            annotate: plan.annotate,
          },
        });
      } catch (err) {
        next(err);
      }
    }
  );

  /**
   * GET /api/metrics
   * Returns real-time operational telemetry: active rooms, connected peers, messages/sec,
   * average sync propagation latency (ms), and binary CRDT compression savings.
   */
  app.get('/api/metrics', async (_req: Request, res: Response, next: NextFunction) => {
    try {
      const metrics = await syncEngine.getMetrics();
      res.status(200).json(metrics);
    } catch (err) {
      next(err);
    }
  });

  // Centralized error handler
  app.use((err: unknown, _req: Request, res: Response, _next: NextFunction) => {
    console.error('[HTTP] Unhandled route error:', err);
    res.status(500).json({
      error: 'Internal server error',
      message: err instanceof Error ? err.message : 'Unknown error',
    });
  });

  const httpServer = http.createServer(app);
  const wss = new WebSocketServer({
    noServer: true,
    maxPayload: 16 * 1024 * 1024, // 16 MiB max frame guard
  });

  // WebSocket HTTP Upgrade Router: matches `/ws/:roomId`
  httpServer.on('upgrade', (request, socket, head) => {
    let parsedUrl: URL;
    try {
      parsedUrl = new URL(request.url ?? '/', `http://${request.headers.host ?? 'localhost'}`);
    } catch {
      socket.write('HTTP/1.1 400 Bad Request\r\n\r\n');
      socket.destroy();
      return;
    }

    const match = /^\/ws\/([^/]+)$/.exec(parsedUrl.pathname);
    if (!match) {
      socket.write('HTTP/1.1 404 Not Found\r\n\r\n');
      socket.destroy();
      return;
    }

    let roomId: string;
    try {
      roomId = decodeURIComponent(match[1]!);
    } catch {
      socket.write('HTTP/1.1 400 Bad Request\r\n\r\n');
      socket.destroy();
      return;
    }

    if (!validateRoomId(roomId)) {
      socket.write('HTTP/1.1 400 Bad Request\r\n\r\n');
      socket.destroy();
      return;
    }

    const headerActor = request.headers['x-chronocanvas-actor'];
    const actor =
      parsedUrl.searchParams.get('actor') ??
      (typeof headerActor === 'string' ? headerActor : undefined);

    wss.handleUpgrade(request, socket, head, (ws) => {
      const tracked = ws as AliveTrackedWebSocket;
      tracked.isAlive = true;
      tracked.on('pong', () => {
        tracked.isAlive = true;
      });

      wss.emit('connection', ws, request);
      void syncEngine.handleConnection(ws, roomId, actor).catch((err) => {
        console.error(`[WS] Failed attaching peer to room "${roomId}":`, err);
        ws.close(1011, 'Room initialization failed');
      });
    });
  });

  // Dead-peer TCP keepalive sweep
  const heartbeatMs = config.heartbeatIntervalMs ?? HEARTBEAT_INTERVAL_MS;
  const heartbeatTimer = setInterval(() => {
    for (const client of wss.clients) {
      const tracked = client as AliveTrackedWebSocket;
      if (tracked.isAlive === false) {
        tracked.terminate();
        continue;
      }
      tracked.isAlive = false;
      tracked.ping();
    }
  }, heartbeatMs);
  heartbeatTimer.unref?.();

  let closed = false;

  return {
    app,
    httpServer,
    wss,
    pubsub,
    storage,
    syncEngine,

    async listen(
      port = config.port ?? Number(process.env.PORT ?? 4000),
      host = config.host ?? process.env.HOST ?? '0.0.0.0'
    ): Promise<number> {
      return new Promise<number>((resolve, reject) => {
        const onError = (err: Error): void => {
          httpServer.off('listening', onListening);
          reject(err);
        };
        const onListening = (): void => {
          httpServer.off('error', onError);
          const addr = httpServer.address();
          const boundPort = typeof addr === 'object' && addr ? addr.port : port;
          resolve(boundPort);
        };
        httpServer.once('error', onError);
        httpServer.once('listening', onListening);
        httpServer.listen(port, host);
      });
    },

    async close(): Promise<void> {
      if (closed) return;
      closed = true;

      clearInterval(heartbeatTimer);
      await syncEngine.close();

      await new Promise<void>((resolve) => {
        wss.close(() => resolve());
      });

      if (httpServer.listening) {
        await new Promise<void>((resolve, reject) => {
          httpServer.close((err) => (err ? reject(err) : resolve()));
        });
      }

      await pubsub.close();
      await storage.close();
    },
  };
}

// Auto-start server when executed directly (`node dist/index.js` or `tsx src/index.ts`)
const isMainModule =
  process.argv[1] !== undefined &&
  path.resolve(process.argv[1]) === fileURLToPath(import.meta.url);

if (isMainModule) {
  createChronoCanvasServer()
    .then(async (server) => {
      const boundPort = await server.listen();
      console.log(
        `[ChronoCanvas] Synchronization server listening on http://0.0.0.0:${boundPort} ` +
          `(WS: /ws/:roomId | PubSub: ${server.pubsub.mode} | Storage: ${server.storage.adapter.backend})`
      );

      const shutdown = async (signal: string): Promise<void> => {
        console.log(`[ChronoCanvas] Received ${signal}, draining rooms and shutting down...`);
        await server.close();
        process.exit(0);
      };

      process.once('SIGINT', () => void shutdown('SIGINT'));
      process.once('SIGTERM', () => void shutdown('SIGTERM'));
    })
    .catch((err) => {
      console.error('[ChronoCanvas] Fatal startup error:', err);
      process.exit(1);
    });
}
