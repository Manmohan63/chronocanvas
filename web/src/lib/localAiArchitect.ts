/**
 * @module localAiArchitect
 * @description Browser-side AI System Architect Copilot for Serverless Local-Mesh Mode.
 *
 * Powers `Cmd+K` AI architecture synthesis directly inside the browser when deployed as a
 * zero-backend static bundle (e.g. GitHub Pages) or when `/server` is offline:
 *   1. **BYOK Gemini Mode**: When the user optionally supplies a `GEMINI_API_KEY` in browser
 *      memory, invokes Google Gemini (`gemini-2.5-flash`) with Structured JSON output directly
 *      from the browser (key stays strictly in memory and is never persisted to disk).
 *   2. **Deterministic Architecture Blueprint Synthesizer**: Zero-key fallback covering all
 *      4 one-click presets ("Scalable RAG Pipeline", "Event-Driven Payment System",
 *      "Multi-Region Read Replica", "Zero-Trust API Gateway"), rate-limited webhook + DLQ
 *      ingestion pipelines, and arbitrary custom prompts.
 */

import type { ArchitectureComponentKind, CanvasEdge, CanvasNode } from '@/lib/crdt';

export interface AiAddNodeOp {
  id: string;
  kind: ArchitectureComponentKind;
  label: string;
  specs: string;
  x: number;
  y: number;
}

export interface AiAddEdgeOp {
  id: string;
  source: string;
  target: string;
  label: string;
}

export interface AiAnnotateOp {
  target_node_id?: string;
  badge?: string;
  note: string;
}

export interface BrowserAiArchitectPlan {
  summary: string;
  source: 'gemini-byok' | 'deterministic-fallback';
  add_nodes: AiAddNodeOp[];
  add_edges: AiAddEdgeOp[];
  annotate: AiAnnotateOp[];
}

const VALID_KINDS: readonly ArchitectureComponentKind[] = [
  'API Gateway',
  'Load Balancer',
  'Microservice',
  'Redis Cache',
  'PostgreSQL',
  'Kafka Queue',
  'LLM Worker',
];

function computeBaseOffsetY(canvasState: { nodes: CanvasNode[]; edges: CanvasEdge[] }): number {
  if (!canvasState.nodes || canvasState.nodes.length === 0) return 0;
  const maxY = canvasState.nodes.reduce(
    (max, n) => Math.max(max, Number.isFinite(n.y) ? n.y : 0),
    0
  );
  return maxY + 210;
}

function coerceComponentKind(rawKind: unknown): ArchitectureComponentKind {
  if (typeof rawKind === 'string') {
    const exact = VALID_KINDS.find((k) => k.toLowerCase() === rawKind.trim().toLowerCase());
    if (exact) return exact;

    const lower = rawKind.toLowerCase();
    if (lower.includes('gateway') || lower.includes('waf') || lower.includes('edge')) {
      return 'API Gateway';
    }
    if (lower.includes('load') || lower.includes('balancer') || lower.includes('dns')) {
      return 'Load Balancer';
    }
    if (lower.includes('redis') || lower.includes('cache') || lower.includes('rate')) {
      return 'Redis Cache';
    }
    if (lower.includes('postgres') || lower.includes('sql') || lower.includes('db') || lower.includes('vector')) {
      return 'PostgreSQL';
    }
    if (lower.includes('kafka') || lower.includes('queue') || lower.includes('dlq') || lower.includes('stream')) {
      return 'Kafka Queue';
    }
    if (lower.includes('llm') || lower.includes('ai') || lower.includes('gpu') || lower.includes('embed')) {
      return 'LLM Worker';
    }
  }
  return 'Microservice';
}

function uniqueSuffix(): string {
  return Math.random().toString(36).slice(2, 6);
}

export function buildBrowserDeterministicPlan(
  prompt: string,
  canvasState: { nodes: CanvasNode[]; edges: CanvasEdge[] }
): BrowserAiArchitectPlan {
  const baseOffsetY = computeBaseOffsetY(canvasState);
  const p = prompt.toLowerCase();
  const tag = uniqueSuffix();
  const id = (slug: string): string => `ai-${slug}-${tag}`;
  const y = (val: number): number => Math.round(val + baseOffsetY);

  if (p.includes('rag') || p.includes('retrieval') || p.includes('vector')) {
    const gw = id('rag-gw');
    const lb = id('rag-lb');
    const orchestrator = id('rag-orch');
    const semCache = id('rag-cache');
    const vectorDb = id('rag-pgvector');
    const ingestQueue = id('rag-kafka');
    const embedWorker = id('rag-embed-llm');
    const synthWorker = id('rag-synth-llm');

    return {
      source: 'deterministic-fallback',
      summary:
        'Synthesized low-latency Hybrid RAG topology with semantic Redis caching, pgvector HNSW retrieval, async Kafka document chunking, and split Embedding/Synthesis GPU pools.',
      add_nodes: [
        {
          id: gw,
          kind: 'API Gateway',
          label: 'RAG Query Gateway',
          specs: 'SSE Streaming · JWT Auth · 15k req/s',
          x: 70,
          y: y(210),
        },
        {
          id: lb,
          kind: 'Load Balancer',
          label: 'Envoy L7 Router',
          specs: 'Adaptive Concurrency · Canary 10%',
          x: 350,
          y: y(210),
        },
        {
          id: orchestrator,
          kind: 'Microservice',
          label: 'Hybrid Retriever Svc',
          specs: 'BM25 + Dense Rerank · 8 Replicas',
          x: 640,
          y: y(210),
        },
        {
          id: semCache,
          kind: 'Redis Cache',
          label: 'Semantic Query Cache',
          specs: 'Cosine >= 0.96 Hit · p99 0.6ms',
          x: 640,
          y: y(45),
        },
        {
          id: vectorDb,
          kind: 'PostgreSQL',
          label: 'pgvector Knowledge Store',
          specs: 'HNSW 1536d · 2 Read Replicas',
          x: 940,
          y: y(365),
        },
        {
          id: ingestQueue,
          kind: 'Kafka Queue',
          label: 'Doc Chunking Stream',
          specs: '16 Partitions · Backpressure Guard',
          x: 640,
          y: y(380),
        },
        {
          id: embedWorker,
          kind: 'LLM Worker',
          label: 'Embedding Worker Pool',
          specs: '4x L40S · Batch 256 · INT8',
          x: 940,
          y: y(205),
        },
        {
          id: synthWorker,
          kind: 'LLM Worker',
          label: 'Grounded Synthesis LLM',
          specs: '8x H100 · vLLM PagedAttention',
          x: 1230,
          y: y(205),
        },
      ],
      add_edges: [
        { id: id('e1'), source: gw, target: lb, label: 'HTTPS/SSE' },
        { id: id('e2'), source: lb, target: orchestrator, label: 'gRPC' },
        { id: id('e3'), source: orchestrator, target: semCache, label: 'RESP3' },
        { id: id('e4'), source: orchestrator, target: embedWorker, label: 'gRPC' },
        { id: id('e5'), source: embedWorker, target: vectorDb, label: 'ANN/SQL' },
        { id: id('e6'), source: ingestQueue, target: embedWorker, label: 'Kafka' },
        { id: id('e7'), source: orchestrator, target: synthWorker, label: 'Context Stream' },
      ],
      annotate: [
        {
          target_node_id: semCache,
          badge: '42% Offload',
          note: 'Caches frequent query embeddings to bypass GPU inference on repeat intents.',
        },
        {
          target_node_id: vectorDb,
          badge: 'HNSW Index',
          note: 'Stores partitioned document chunks with metadata ACL pre-filtering.',
        },
        {
          target_node_id: synthWorker,
          badge: 'TTFT < 180ms',
          note: 'Streams citation-grounded tokens via continuous batching.',
        },
      ],
    };
  }

  if (p.includes('payment') || p.includes('ledger') || p.includes('checkout') || p.includes('billing')) {
    const gw = id('pay-gw');
    const idemCache = id('pay-idem');
    const commandSvc = id('pay-cmd');
    const ledgerDb = id('pay-ledger');
    const outboxBus = id('pay-kafka');
    const fraudAi = id('pay-fraud');
    const settlementSvc = id('pay-settle');
    const dlq = id('pay-dlq');

    return {
      source: 'deterministic-fallback',
      summary:
        'Designed PCI-segmented Event-Driven Payment Ledger using Redis idempotency locks, transactional outbox streaming over Kafka, real-time ML fraud scoring, and isolated settlement DLQ.',
      add_nodes: [
        {
          id: gw,
          kind: 'API Gateway',
          label: 'PCI Edge Gateway',
          specs: 'mTLS · Tokenization · WAF',
          x: 70,
          y: y(210),
        },
        {
          id: commandSvc,
          kind: 'Microservice',
          label: 'Payment Authorizer',
          specs: 'Transactional Outbox · Go/gRPC',
          x: 365,
          y: y(210),
        },
        {
          id: idemCache,
          kind: 'Redis Cache',
          label: 'Idempotency Key Lock',
          specs: '24h TTL · Atomic SETNX · 0ms Dupes',
          x: 365,
          y: y(45),
        },
        {
          id: ledgerDb,
          kind: 'PostgreSQL',
          label: 'Double-Entry Ledger DB',
          specs: 'Serializable · Sync Standby WAL',
          x: 365,
          y: y(380),
        },
        {
          id: outboxBus,
          kind: 'Kafka Queue',
          label: 'Payment Domain Events',
          specs: 'Exactly-Once EOS · RF=3',
          x: 675,
          y: y(210),
        },
        {
          id: fraudAi,
          kind: 'LLM Worker',
          label: 'Risk & Anomaly Scorer',
          specs: 'p99 < 12ms · Feature Ensemble',
          x: 975,
          y: y(95),
        },
        {
          id: settlementSvc,
          kind: 'Microservice',
          label: 'PSP Settlement Worker',
          specs: 'Circuit Breaker · Exp Backoff',
          x: 975,
          y: y(265),
        },
        {
          id: dlq,
          kind: 'Kafka Queue',
          label: 'Settlement DLQ',
          specs: '14d Retention · Ops Replay Alert',
          x: 1255,
          y: y(265),
        },
      ],
      add_edges: [
        { id: id('e1'), source: gw, target: commandSvc, label: 'HTTPS/mTLS' },
        { id: id('e2'), source: commandSvc, target: idemCache, label: 'RESP3' },
        { id: id('e3'), source: commandSvc, target: ledgerDb, label: 'SQL/ACID' },
        { id: id('e4'), source: commandSvc, target: outboxBus, label: 'CDC Outbox' },
        { id: id('e5'), source: outboxBus, target: fraudAi, label: 'Kafka' },
        { id: id('e6'), source: outboxBus, target: settlementSvc, label: 'Kafka' },
        { id: id('e7'), source: settlementSvc, target: dlq, label: 'Poison Pill' },
      ],
      annotate: [
        {
          target_node_id: idemCache,
          badge: 'Exactly-Once',
          note: 'Prevents double-charging on client retries via atomic Idempotency-Key locks.',
        },
        {
          target_node_id: ledgerDb,
          badge: 'Immutable',
          note: 'Append-only debit/credit journal entries with cryptographic balance proofs.',
        },
        {
          target_node_id: dlq,
          badge: 'DLQ Guard',
          note: 'Quarantines exhausted PSP settlement failures for audited replay.',
        },
      ],
    };
  }

  if (p.includes('multi-region') || p.includes('replica') || p.includes('failover')) {
    const geoLb = id('mr-geolb');
    const usGw = id('mr-us-gw');
    const euGw = id('mr-eu-gw');
    const usSvc = id('mr-us-svc');
    const euSvc = id('mr-eu-svc');
    const primaryPg = id('mr-pg-pri');
    const walStream = id('mr-wal-bus');
    const euReplicaPg = id('mr-pg-eu');
    const euCache = id('mr-eu-redis');

    return {
      source: 'deterministic-fallback',
      summary:
        'Architected Multi-Region Primary + Low-Latency Read Replica topology with Anycast latency routing, regional read-local Redis caches, and cross-region WAL streaming.',
      add_nodes: [
        {
          id: geoLb,
          kind: 'Load Balancer',
          label: 'Global Anycast GeoDNS',
          specs: 'Latency Routing · Health Failover',
          x: 65,
          y: y(215),
        },
        {
          id: usGw,
          kind: 'API Gateway',
          label: 'us-east-1 Gateway',
          specs: 'Read/Write Region · TLS 1.3',
          x: 350,
          y: y(95),
        },
        {
          id: euGw,
          kind: 'API Gateway',
          label: 'eu-central-1 Gateway',
          specs: 'Local Reads + Write Forward',
          x: 350,
          y: y(335),
        },
        {
          id: usSvc,
          kind: 'Microservice',
          label: 'US Write/Read Cluster',
          specs: '10 Replicas · Session Pinning',
          x: 645,
          y: y(95),
        },
        {
          id: euSvc,
          kind: 'Microservice',
          label: 'EU Read-Local Cluster',
          specs: '10 Replicas · LSN Fence Read',
          x: 645,
          y: y(335),
        },
        {
          id: primaryPg,
          kind: 'PostgreSQL',
          label: 'US-East Primary DB',
          specs: 'NVMe RAID10 · RPO < 1s',
          x: 945,
          y: y(95),
        },
        {
          id: walStream,
          kind: 'Kafka Queue',
          label: 'Cross-Region WAL CDC',
          specs: 'Debezium + Cache Invalidation',
          x: 945,
          y: y(225),
        },
        {
          id: euReplicaPg,
          kind: 'PostgreSQL',
          label: 'EU Read Replica Pool',
          specs: '3 Async Replicas · Lag < 45ms',
          x: 945,
          y: y(365),
        },
        {
          id: euCache,
          kind: 'Redis Cache',
          label: 'EU Edge Read Cache',
          specs: 'CDC-Invalidated · p99 0.5ms',
          x: 1235,
          y: y(335),
        },
      ],
      add_edges: [
        { id: id('e1'), source: geoLb, target: usGw, label: 'Anycast US' },
        { id: id('e2'), source: geoLb, target: euGw, label: 'Anycast EU' },
        { id: id('e3'), source: usGw, target: usSvc, label: 'gRPC' },
        { id: id('e4'), source: euGw, target: euSvc, label: 'gRPC' },
        { id: id('e5'), source: usSvc, target: primaryPg, label: 'R/W SQL' },
        { id: id('e6'), source: primaryPg, target: walStream, label: 'WAL Stream' },
        { id: id('e7'), source: walStream, target: euReplicaPg, label: 'Async Repl' },
        { id: id('e8'), source: euSvc, target: euReplicaPg, label: 'Read SQL' },
        { id: id('e9'), source: euSvc, target: euCache, label: 'RESP3' },
      ],
      annotate: [
        {
          target_node_id: primaryPg,
          badge: 'Single Writer',
          note: 'Authoritative write primary streaming logical WAL segments cross-Atlantic.',
        },
        {
          target_node_id: euSvc,
          badge: 'LSN Causality',
          note: 'Uses causal LSN tokens to guarantee read-your-own-writes consistency.',
        },
      ],
    };
  }

  if (p.includes('zero-trust') || p.includes('zero trust') || p.includes('mtls') || p.includes('spiffe') || p.includes('auth')) {
    const wafLb = id('zt-lb');
    const ztGw = id('zt-gw');
    const tokenRedis = id('zt-redis');
    const opaSvc = id('zt-opa');
    const coreSvc = id('zt-core');
    const vaultPg = id('zt-pg');
    const siemBus = id('zt-kafka');

    return {
      source: 'deterministic-fallback',
      summary:
        'Generated Zero-Trust Edge & Service Mesh architecture enforcing SPIFFE/mTLS workload identities, Redis token-bucket + JTI revocation checks, OPA policy evaluation, and immutable SIEM audit streaming.',
      add_nodes: [
        {
          id: wafLb,
          kind: 'Load Balancer',
          label: 'DDoS & L7 Edge Proxy',
          specs: 'TLS 1.3 Termination · Geo-Fence',
          x: 70,
          y: y(210),
        },
        {
          id: ztGw,
          kind: 'API Gateway',
          label: 'Zero-Trust PEP Gateway',
          specs: 'OIDC + DPoP · mTLS Client Certs',
          x: 355,
          y: y(210),
        },
        {
          id: tokenRedis,
          kind: 'Redis Cache',
          label: 'JTI Revocation & Rate Limit',
          specs: 'Sliding Window · p99 0.3ms',
          x: 355,
          y: y(45),
        },
        {
          id: opaSvc,
          kind: 'Microservice',
          label: 'OPA Policy Decision Svc',
          specs: 'RBAC/ABAC Rego · Sidecar Mesh',
          x: 650,
          y: y(115),
        },
        {
          id: coreSvc,
          kind: 'Microservice',
          label: 'Enclave Protected API',
          specs: 'SPIFFE SVID · Strict mTLS',
          x: 650,
          y: y(300),
        },
        {
          id: vaultPg,
          kind: 'PostgreSQL',
          label: 'Encrypted Tenant Vault',
          specs: 'Row-Level Security · KMS Envelope',
          x: 955,
          y: y(300),
        },
        {
          id: siemBus,
          kind: 'Kafka Queue',
          label: 'Immutable Security Audit',
          specs: 'Tamper-Evident · Real-Time SIEM',
          x: 955,
          y: y(115),
        },
      ],
      add_edges: [
        { id: id('e1'), source: wafLb, target: ztGw, label: 'HTTPS/3' },
        { id: id('e2'), source: ztGw, target: tokenRedis, label: 'RESP3' },
        { id: id('e3'), source: ztGw, target: opaSvc, label: 'gRPC AuthZ' },
        { id: id('e4'), source: ztGw, target: coreSvc, label: 'SPIFFE mTLS' },
        { id: id('e5'), source: coreSvc, target: vaultPg, label: 'RLS SQL' },
        { id: id('e6'), source: opaSvc, target: siemBus, label: 'Audit Protobuf' },
      ],
      annotate: [
        {
          target_node_id: ztGw,
          badge: 'Policy PEP',
          note: 'Rejects unauthenticated traffic at edge before reaching internal VPC compute.',
        },
        {
          target_node_id: vaultPg,
          badge: 'Tenant RLS',
          note: 'Enforces PostgreSQL Row-Level Security keyed to verified JWT tenant claims.',
        },
      ],
    };
  }

  const isWebhookOrDlq =
    p.includes('webhook') || p.includes('dead-letter') || p.includes('dlq') || p.includes('rate');
  const wantsAi = p.includes('ai') || p.includes('llm') || p.includes('agent') || p.includes('classify');

  const ingressGw = id('ing-gw');
  const rateRedis = id('ing-rate-redis');
  const verifierSvc = id('ing-verifier');
  const mainKafka = id('ing-main-kafka');
  const workerSvc = id('ing-worker');
  const dlqKafka = id('ing-dlq');
  const statePg = id('ing-pg');
  const optionalLlm = id('ing-llm');

  const nodes: AiAddNodeOp[] = [
    {
      id: ingressGw,
      kind: 'API Gateway',
      label: isWebhookOrDlq ? 'Webhook Ingress Gateway' : 'Edge API Gateway',
      specs: 'Token-Bucket 20k/s · HMAC Verify',
      x: 70,
      y: y(210),
    },
    {
      id: rateRedis,
      kind: 'Redis Cache',
      label: 'Sliding-Window Rate Limiter',
      specs: 'Lua GCRA · Dedupe Keys · 0.4ms',
      x: 355,
      y: y(45),
    },
    {
      id: verifierSvc,
      kind: 'Microservice',
      label: isWebhookOrDlq ? 'Payload Normalizer Svc' : 'Ingress Command Service',
      specs: 'Schema Validation · Fast 202 ACK',
      x: 355,
      y: y(210),
    },
    {
      id: mainKafka,
      kind: 'Kafka Queue',
      label: isWebhookOrDlq ? 'Primary Ingestion Topic' : 'Async Event Backbone',
      specs: '32 Partitions · RF=3 · Zstd',
      x: 655,
      y: y(210),
    },
    {
      id: workerSvc,
      kind: 'Microservice',
      label: 'Idempotent Consumer Pool',
      specs: 'Exp Backoff (5x) · Auto-Scale',
      x: 955,
      y: y(210),
    },
    {
      id: dlqKafka,
      kind: 'Kafka Queue',
      label: 'Dead-Letter Queue (DLQ)',
      specs: 'Poison-Pill Quarantine · 14d Replay',
      x: 1245,
      y: y(95),
    },
    {
      id: statePg,
      kind: 'PostgreSQL',
      label: 'Delivery State & Audit DB',
      specs: 'Partitioned Events · NVMe Primary',
      x: 1245,
      y: y(305),
    },
  ];

  const edges: AiAddEdgeOp[] = [
    { id: id('e1'), source: ingressGw, target: verifierSvc, label: 'HTTPS/2' },
    { id: id('e2'), source: ingressGw, target: rateRedis, label: 'RESP3' },
    { id: id('e3'), source: verifierSvc, target: mainKafka, label: 'Protobuf' },
    { id: id('e4'), source: mainKafka, target: workerSvc, label: 'Kafka' },
    { id: id('e5'), source: workerSvc, target: dlqKafka, label: 'Retry Exhausted' },
    { id: id('e6'), source: workerSvc, target: statePg, label: 'SQL/TLS' },
  ];

  if (wantsAi) {
    nodes.push({
      id: optionalLlm,
      kind: 'LLM Worker',
      label: 'AI Enrichment Worker',
      specs: '4x H100 · Structured Extraction',
      x: 955,
      y: y(395),
    });
    edges.push({ id: id('e7'), source: mainKafka, target: optionalLlm, label: 'Stream' });
  }

  return {
    source: 'deterministic-fallback',
    summary: `Architected ${
      isWebhookOrDlq
        ? 'rate-limited webhook ingestion pipeline with decoupled Kafka buffering and Dead-Letter Queue isolation'
        : `resilient distributed architecture for "${prompt.slice(0, 72)}"`
    }.`,
    add_nodes: nodes,
    add_edges: edges,
    annotate: [
      {
        target_node_id: rateRedis,
        badge: 'GCRA Limit',
        note: 'Enforces per-tenant burst & sustained quotas using atomic Redis Lua scripts.',
      },
      {
        target_node_id: verifierSvc,
        badge: 'Fast 202 ACK',
        note: 'Decouples caller latency from downstream processing spikes via immediate queue handoff.',
      },
      {
        target_node_id: dlqKafka,
        badge: 'Zero Data Loss',
        note: 'Captures failed payloads after 5 exponential retries with headers for one-click replay.',
      },
    ],
  };
}

function sanitizeGeminiPlan(raw: unknown, baseOffsetY: number): BrowserAiArchitectPlan | null {
  if (!raw || typeof raw !== 'object') return null;
  const obj = raw as Record<string, unknown>;
  if (!Array.isArray(obj.add_nodes) || obj.add_nodes.length === 0) return null;

  const suffix = uniqueSuffix();
  const idRemap = new Map<string, string>();
  const addNodes: AiAddNodeOp[] = [];

  obj.add_nodes.slice(0, 14).forEach((item, index) => {
    if (!item || typeof item !== 'object') return;
    const rec = item as Record<string, unknown>;
    const rawId = String(rec.id ?? `node-${index + 1}`).trim();
    const safeId = `ai-${rawId.replace(/[^a-zA-Z0-9_-]/g, '')}-${suffix}`;
    idRemap.set(rawId, safeId);

    const kind = coerceComponentKind(rec.kind);
    const col = index % 4;
    const row = Math.floor(index / 4);
    const x = Number.isFinite(Number(rec.x)) ? Math.round(Number(rec.x)) : 80 + col * 300;
    const rawY = Number.isFinite(Number(rec.y)) ? Math.round(Number(rec.y)) : 120 + row * 180;

    addNodes.push({
      id: safeId,
      kind,
      label: String(rec.label ?? kind).slice(0, 48),
      specs: String(rec.specs ?? 'Auto-Scaled · Production').slice(0, 64),
      x: Math.max(20, Math.min(2400, x)),
      y: Math.max(20, Math.min(3600, rawY + baseOffsetY)),
    });
  });

  if (addNodes.length === 0) return null;
  const validNodeIds = new Set(addNodes.map((n) => n.id));

  const addEdges: AiAddEdgeOp[] = [];
  if (Array.isArray(obj.add_edges)) {
    obj.add_edges.slice(0, 24).forEach((item, index) => {
      if (!item || typeof item !== 'object') return;
      const rec = item as Record<string, unknown>;
      const sourceId = idRemap.get(String(rec.source ?? '')) ?? String(rec.source ?? '');
      const targetId = idRemap.get(String(rec.target ?? '')) ?? String(rec.target ?? '');
      if (sourceId !== targetId && validNodeIds.has(sourceId) && validNodeIds.has(targetId)) {
        addEdges.push({
          id: `ai-edge-${index + 1}-${suffix}`,
          source: sourceId,
          target: targetId,
          label: String(rec.label ?? 'gRPC').slice(0, 20),
        });
      }
    });
  }

  const annotate: AiAnnotateOp[] = [];
  if (Array.isArray(obj.annotate)) {
    obj.annotate.slice(0, 10).forEach((item) => {
      if (!item || typeof item !== 'object') return;
      const rec = item as Record<string, unknown>;
      const note = String(rec.note ?? '').trim();
      if (!note) return;
      const rawTarget = rec.target_node_id ? String(rec.target_node_id) : undefined;
      const mapped = rawTarget ? (idRemap.get(rawTarget) ?? rawTarget) : undefined;
      annotate.push({
        target_node_id: mapped && validNodeIds.has(mapped) ? mapped : undefined,
        badge: rec.badge ? String(rec.badge).slice(0, 24) : undefined,
        note: note.slice(0, 180),
      });
    });
  }

  return {
    source: 'gemini-byok',
    summary:
      typeof obj.summary === 'string' && obj.summary.trim()
        ? obj.summary.trim().slice(0, 280)
        : 'Synthesized distributed architecture via Gemini BYOK AI-Architect.',
    add_nodes: addNodes,
    add_edges: addEdges,
    annotate,
  };
}

/**
 * Generates an architecture graph plan in-browser using optional BYOK Gemini API key
 * (kept strictly in browser memory) or the built-in deterministic blueprint engine.
 */
export async function generateBrowserArchitecturePlan(params: {
  prompt: string;
  canvasState: { nodes: CanvasNode[]; edges: CanvasEdge[] };
  geminiApiKey?: string;
}): Promise<BrowserAiArchitectPlan> {
  const apiKey = (params.geminiApiKey ?? '').trim();
  const baseOffsetY = computeBaseOffsetY(params.canvasState);

  if (apiKey.length > 0) {
    try {
      const systemPrompt = [
        'You are AI-Architect, a Principal Distributed Systems Architect inside ChronoCanvas.',
        'Return ONLY valid JSON with keys: summary, add_nodes, add_edges, annotate.',
        `Allowed node kind values ONLY: ${VALID_KINDS.map((k) => `"${k}"`).join(', ')}.`,
        'Space nodes cleanly left-to-right across x in [70..1260] (step ~290px) and y in [50..400].',
        `Existing canvas node count: ${params.canvasState.nodes.length}.`,
      ].join('\n');

      const controller = new AbortController();
      const timeout = setTimeout(() => controller.abort(), 12_000);
      try {
        const res = await fetch(
          'https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent',
          {
            method: 'POST',
            headers: {
              'Content-Type': 'application/json',
              'x-goog-api-key': apiKey,
            },
            body: JSON.stringify({
              systemInstruction: { parts: [{ text: systemPrompt }] },
              contents: [{ role: 'user', parts: [{ text: `Design request: ${params.prompt}` }] }],
              generationConfig: {
                temperature: 0.25,
                responseMimeType: 'application/json',
              },
            }),
            signal: controller.signal,
          }
        );

        if (res.ok) {
          const payload = (await res.json()) as {
            candidates?: Array<{ content?: { parts?: Array<{ text?: string }> } }>;
          };
          const rawText = payload.candidates?.[0]?.content?.parts?.[0]?.text;
          if (rawText) {
            const sanitized = sanitizeGeminiPlan(JSON.parse(rawText), baseOffsetY);
            if (sanitized) return sanitized;
          }
        }
      } finally {
        clearTimeout(timeout);
      }
    } catch {
      // Gracefully fall back to deterministic blueprint synthesizer
    }
  }

  return buildBrowserDeterministicPlan(params.prompt, params.canvasState);
}
