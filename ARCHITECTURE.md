# Perspective AI-Flow — Architectural Blueprint

> **Version**: 1.0
> **Date**: 2026-03-16
> **Status**: Technical Design Review
> **Author**: AI Software Architect

---

## Table of Contents

1. [Deliverable 1 — Technical Architecture](#deliverable-1--technical-architecture)
2. [Deliverable 2 — AI Model Selection](#deliverable-2--ai-model-selection)
3. [Deliverable 3 — Phased Development Roadmap](#deliverable-3--phased-development-roadmap)

---

## Deliverable 1 — Technical Architecture

<!-- Reasoning approach: I'll design this architecture from the outside-in — starting at the edge where users interact, tracing data through processing layers, and ending at the persistent stores and AI inference plane. The key architectural tension is between real-time personalization (low-latency inference) and deep analytics (batch processing), which demands a lambda-style dual data path. -->

### 1.1 System Topology

The platform is organized into six architectural layers, each with clear bounded responsibilities and well-defined interfaces.

```
┌─────────────────────────────────────────────────────────────────────┐
│                        EDGE LAYER                                   │
│  CloudFront CDN / Cloudflare  ·  WAF  ·  DDoS Protection           │
│  Global PoPs  ·  TLS Termination  ·  Bot Detection                 │
└──────────────────────────┬──────────────────────────────────────────┘
                           │
┌──────────────────────────▼──────────────────────────────────────────┐
│                    API GATEWAY LAYER                                 │
│  Kong / AWS API Gateway  ·  Rate Limiting  ·  Auth (JWT/OAuth2)     │
│  Request Routing  ·  Schema Validation  ·  Tenant Resolution        │
└──────────────────────────┬──────────────────────────────────────────┘
                           │
┌──────────────────────────▼──────────────────────────────────────────┐
│                   CORE APPLICATION SERVICES                         │
│  ┌─────────────┐ ┌──────────────┐ ┌─────────────┐ ┌─────────────┐ │
│  │ Funnel      │ │ Lead         │ │ Omnichannel │ │ Content     │ │
│  │ Orchestrator│ │ Qualification│ │ Router      │ │ Studio      │ │
│  │ Service     │ │ Service      │ │ Service     │ │ Service     │ │
│  └──────┬──────┘ └──────┬───────┘ └──────┬──────┘ └──────┬──────┘ │
│         │               │                │               │         │
│  ┌──────┴───────────────┴────────────────┴───────────────┴──────┐  │
│  │              Internal Event Bus (Kafka / EventBridge)        │  │
│  └──────────────────────────┬──────────────────────────────────┘   │
└──────────────────────────────┬─────────────────────────────────────┘
                               │
┌──────────────────────────────▼─────────────────────────────────────┐
│                    AI INFERENCE LAYER                                │
│  ┌──────────────┐ ┌───────────────┐ ┌────────────────┐             │
│  │ Real-Time    │ │ Batch ML      │ │ Model Registry │             │
│  │ Inference    │ │ Pipeline      │ │ & Feature      │             │
│  │ (SageMaker   │ │ (SageMaker    │ │ Store          │             │
│  │  Endpoints)  │ │  Pipelines)   │ │ (Feast/        │             │
│  │              │ │               │ │  SageMaker FS) │             │
│  └──────────────┘ └───────────────┘ └────────────────┘             │
└──────────────────────────────┬─────────────────────────────────────┘
                               │
┌──────────────────────────────▼─────────────────────────────────────┐
│                       DATA PLANE                                    │
│  ┌────────────┐ ┌────────────┐ ┌───────────┐ ┌──────────────────┐ │
│  │ PostgreSQL │ │ DynamoDB   │ │ Redis     │ │ S3 Data Lake     │ │
│  │ (Tenant    │ │ (Session & │ │ (Cache &  │ │ (Raw Events,     │ │
│  │  metadata, │ │  Event     │ │  Feature  │ │  Training Data,  │ │
│  │  CRM)      │ │  Store)    │ │  Serving) │ │  Assets)         │ │
│  └────────────┘ └────────────┘ └───────────┘ └──────────────────┘ │
│  ┌────────────┐ ┌────────────┐ ┌──────────────────────────────┐   │
│  │ OpenSearch │ │ TimescaleDB│ │ Pinecone / pgvector          │   │
│  │ (Full-text │ │ (Metrics & │ │ (Embeddings for content      │   │
│  │  Search)   │ │  Time-     │ │  similarity & lead matching) │   │
│  │            │ │  series)   │ │                              │   │
│  └────────────┘ └────────────┘ └──────────────────────────────┘   │
└────────────────────────────────────────────────────────────────────┘
                               │
┌──────────────────────────────▼─────────────────────────────────────┐
│                   OBSERVABILITY & GOVERNANCE                        │
│  Datadog / Grafana  ·  OpenTelemetry  ·  PagerDuty                 │
│  Audit Logging  ·  ETAM Fairness Dashboard  ·  Compliance Engine   │
└────────────────────────────────────────────────────────────────────┘
```

#### Layer Descriptions

| Layer | Responsibility | Key Interfaces |
|-------|---------------|----------------|
| **Edge** | TLS termination, static asset delivery, DDoS mitigation, geographic routing | Inbound HTTPS → API Gateway |
| **API Gateway** | Authentication, rate limiting, tenant resolution, request routing, schema validation | REST/GraphQL → Core Services |
| **Core Services** | Business logic for funnel orchestration, lead management, omnichannel routing, content generation | gRPC inter-service; Kafka for async events |
| **AI Inference** | Real-time model serving, batch training pipelines, feature computation, model versioning | gRPC from Core Services; reads from Feature Store |
| **Data Plane** | Persistent storage across multiple database paradigms optimized per access pattern | Internal only; accessed by Core Services and AI Layer |
| **Observability** | Distributed tracing, metrics, alerting, audit logs, fairness monitoring | Reads from all layers via OpenTelemetry collectors |

#### Service Boundaries and Communication

- **Synchronous path** (user-facing, latency-critical): Edge → API Gateway → Core Service → AI Inference → Response. Target: **p99 < 150ms** for funnel page rendering decisions.
- **Asynchronous path** (analytics, training, nurturing): Core Services emit events to Kafka → consumed by batch ML pipelines, CRM sync workers, and analytics aggregators.
- **Inter-service communication**: gRPC with Protocol Buffers for internal service-to-service calls; REST/GraphQL at the API Gateway boundary for external consumers and the frontend editor.

---

### 1.2 Data Flows

#### User Session Lifecycle — From Ingestion to CRM Sync

```
User visits funnel URL
        │
        ▼
[1] EDGE: CDN serves static shell (React SPA); assigns session_id cookie
        │
        ▼
[2] API GATEWAY: Authenticates request, resolves tenant from subdomain/path,
    applies rate limits, injects tenant_id + session_id into headers
        │
        ▼
[3] FUNNEL ORCHESTRATOR SERVICE:
    ├── Fetches funnel configuration (DynamoDB)
    ├── Retrieves user context (Redis feature cache — geo, device, referrer)
    ├── Calls AI Inference: "Given this user context, which funnel variant
    │   and path should we serve?" (real-time, <30ms)
    ├── Returns personalized funnel step payload (content, layout, CTA)
    └── Emits event: session.step_served → Kafka
        │
        ▼
[4] USER INTERACTS (clicks, form fills, quiz answers, scroll depth):
    ├── Events sent via lightweight JS SDK → API Gateway → Event Ingestion Service
    ├── Events written to: DynamoDB (hot) + S3 via Kinesis Firehose (cold/lake)
    └── Redis updated: real-time session feature vector
        │
        ▼
[5] REAL-TIME PATH OPTIMIZATION:
    ├── On each significant interaction, Funnel Orchestrator queries
    │   AI Inference with updated session features
    ├── Model returns: next optimal step, dynamic content variant,
    │   probability-of-conversion score
    └── Emits: session.path_decision → Kafka (for XAI audit trail)
        │
        ▼
[6] LEAD CAPTURE (form submission / CTA conversion):
    ├── Lead Qualification Service triggered
    ├── AI lead scoring model invoked (features: behavioral sequence,
    │   form data, demographic signals, psychographic inferences)
    ├── Lead record created in PostgreSQL (CRM tables)
    ├── Score + behavioral profile attached
    └── Emits: lead.qualified → Kafka
        │
        ▼
[7] CRM SYNC & NURTURING:
    ├── Kafka consumer: CRM Sync Worker
    │   ├── Bi-directional sync to external CRM (Salesforce, HubSpot)
    │   │   via REST APIs with retry + idempotency
    │   └── Updates internal lead profile with external CRM data
    ├── Kafka consumer: Nurturing Engine
    │   ├── AI generates personalized follow-up sequence
    │   ├── Sequences dispatched via Omnichannel Router (email, SMS, WhatsApp)
    │   └── Response signals feed back into lead scoring model
    └── Kafka consumer: Analytics Aggregator
        ├── Writes to TimescaleDB (time-series metrics)
        ├── Updates OpenSearch (full-text searchable event log)
        └── Feeds batch ML pipeline (S3 data lake → training jobs)
```

#### Data Transformation Points

| Stage | Transformation | Storage |
|-------|---------------|---------|
| Ingestion | Raw HTTP request → canonical event schema (Avro) | Kafka topic |
| Feature computation | Raw events → real-time feature vector | Redis (TTL: session duration) |
| Warm storage | Events → indexed documents | DynamoDB (TTL: 90 days) |
| Cold storage | Events → Parquet columnar format | S3 data lake (indefinite, lifecycle policies) |
| Lead scoring | Feature vector → ML score + explanation | PostgreSQL (CRM) |
| Analytics | Raw events → aggregated time-series metrics | TimescaleDB |
| Training | S3 Parquet → training datasets → model artifacts | S3 + SageMaker Model Registry |

---

### 1.3 Technology Stack

#### Infrastructure & Cloud Platform — AWS (Primary)

| Category | Technology | Justification |
|----------|-----------|---------------|
| **Compute** | EKS (Kubernetes) | Container orchestration for microservices; mature ecosystem, team portability, avoids vendor lock for core logic |
| **Serverless** | Lambda (event processing, CRM sync workers) | Cost-efficient for bursty, event-driven workloads; no idle cost for async consumers |
| **Edge/CDN** | CloudFront + Lambda@Edge | Global static delivery; edge compute for A/B assignment without origin round-trip |
| **API Gateway** | Kong on EKS (or AWS API Gateway for simpler routes) | Kong provides plugin ecosystem for rate limiting, JWT validation, tenant routing; runs on same K8s cluster |
| **Container Registry** | ECR | Native EKS integration, vulnerability scanning |

#### Databases & Storage

| Category | Technology | Justification |
|----------|-----------|---------------|
| **Relational (CRM, tenant config)** | Amazon Aurora PostgreSQL | ACID compliance for lead/CRM data; row-level security for multi-tenancy; strong ecosystem |
| **Document/Session Store** | DynamoDB | Sub-millisecond reads for funnel configs and session events; auto-scaling; pay-per-request model |
| **Cache / Feature Serving** | ElastiCache (Redis) | In-memory feature vector serving for real-time inference; session state; sub-ms latency |
| **Data Lake** | S3 + AWS Glue (catalog) | Durable, cheap storage for event lake; Glue catalog enables Athena/Spark queries |
| **Time-Series** | TimescaleDB on RDS | Native PostgreSQL extension; excellent for metrics, conversion-rate-over-time queries; familiar SQL |
| **Vector Store** | pgvector (in Aurora) + Pinecone (scale) | pgvector for MVP simplicity; Pinecone for production-scale similarity search (content matching, audience similarity) |
| **Search** | OpenSearch | Full-text search over leads, events, funnel content; dashboards for ops |

#### Messaging & Event Streaming

| Category | Technology | Justification |
|----------|-----------|---------------|
| **Event Bus** | Amazon MSK (Managed Kafka) | High-throughput, ordered event streaming; replay capability for reprocessing; ecosystem of connectors |
| **Event Ingestion** | Kinesis Data Firehose | Auto-batching to S3 data lake; no-ops delivery pipeline for cold storage |
| **Task Queue** | SQS (for discrete async tasks) | Simple, reliable task distribution for CRM sync, email sending; built-in DLQ |

#### AI/ML Frameworks

| Category | Technology | Justification |
|----------|-----------|---------------|
| **Training** | SageMaker Training Jobs + PyTorch | SageMaker manages infra; PyTorch for flexibility across model types (RL, transformers, tabular) |
| **Inference (real-time)** | SageMaker Real-Time Endpoints (GPU) | Auto-scaling, multi-model endpoints, shadow deployments for safe rollout |
| **Inference (batch)** | SageMaker Batch Transform | Cost-efficient for periodic lead re-scoring, content pre-generation |
| **Feature Store** | SageMaker Feature Store (or Feast) | Unified feature definitions for training and serving; avoids train-serve skew |
| **LLM Integration** | Claude API (Anthropic) | Best-in-class for copy generation, content reasoning, XAI explanations; managed API reduces ops burden |
| **ML Orchestration** | SageMaker Pipelines + Step Functions | Reproducible training pipelines; Step Functions for complex multi-step workflows |
| **Experiment Tracking** | MLflow (on EKS) | Open-source, framework-agnostic; tracks experiments, model versions, parameters |

#### Frontend Stack

| Category | Technology | Justification |
|----------|-----------|---------------|
| **Funnel Runtime** | Preact + custom renderer | Ultra-lightweight (3KB); critical for funnel load performance; mobile-first |
| **Editor (Dashboard)** | Next.js + React | SSR for dashboard SEO/performance; rich component ecosystem for drag-and-drop editor |
| **State Management** | Zustand | Lightweight, minimal boilerplate; fits funnel editor's complex but localized state |
| **Design System** | Tailwind CSS + Radix UI | Utility-first CSS for rapid iteration; Radix for accessible, unstyled primitives |
| **Real-time Updates** | WebSockets (via API Gateway) | Live preview updates, real-time analytics dashboard |

#### Observability

| Category | Technology | Justification |
|----------|-----------|---------------|
| **Distributed Tracing** | OpenTelemetry + AWS X-Ray | Vendor-neutral instrumentation; X-Ray native integration with AWS services |
| **Metrics & Dashboards** | Datadog (or Grafana + Prometheus) | Datadog for unified APM + infra + logs; Grafana if cost-sensitive |
| **Logging** | Fluent Bit → OpenSearch | Lightweight log shipping; OpenSearch for aggregation and search |
| **Alerting** | PagerDuty + Datadog Monitors | Incident escalation with on-call rotation |
| **Error Tracking** | Sentry | Frontend and backend error tracking with source maps |

---

### 1.4 Scalability and Resilience

#### Handling 10x Traffic Spikes

| Mechanism | Implementation | Effect |
|-----------|---------------|--------|
| **CDN absorption** | CloudFront caches funnel static assets at 400+ PoPs | 80%+ of requests never reach origin during spikes |
| **Auto-scaling (compute)** | EKS Horizontal Pod Autoscaler (CPU/custom metrics) + Karpenter for node provisioning | New pods in <30s; new nodes in <90s |
| **Auto-scaling (inference)** | SageMaker endpoint auto-scaling on `InvocationsPerInstance` | ML inference capacity scales independently of app tier |
| **Auto-scaling (data)** | DynamoDB on-demand capacity; Redis cluster mode with read replicas | Storage layer absorbs read spikes without pre-provisioning |
| **Edge-side A/B assignment** | Lambda@Edge assigns funnel variant at CDN level | Variant assignment requires zero origin calls |
| **Circuit breakers** | Resilience4j in each service; graceful degradation to default funnel variant if AI layer is slow | AI inference timeout (50ms) → fallback to cached best variant |
| **Queue buffering** | Kafka + SQS absorb async processing backpressure | Event processing can lag without affecting user experience |

#### Failure Modes and Mitigations

| Failure Mode | Impact | Mitigation |
|-------------|--------|------------|
| AI inference service down | No personalization | Circuit breaker → serve cached winning variant; degrade gracefully |
| Kafka cluster failure | Event loss for analytics/CRM | MSK multi-AZ; producers buffer locally (1MB); fallback to SQS |
| Database (Aurora) outage | CRM reads/writes fail | Multi-AZ with auto-failover (<30s); read replicas for read traffic |
| Redis failure | Feature cache miss | Cluster mode with replicas; fallback to DynamoDB direct read (higher latency) |
| External CRM API down | Lead sync delays | SQS with DLQ; exponential backoff retry; manual replay capability |
| Single AZ failure | Partial capacity loss | All stateless services run across 3 AZs; stateful services use multi-AZ replication |

#### Resilience Patterns

- **Bulkhead isolation**: Each core service runs in its own EKS namespace with resource quotas; one service's resource exhaustion cannot cascade.
- **Retry with jitter**: All inter-service calls use exponential backoff with full jitter to prevent thundering herd.
- **Idempotency**: All event consumers and API mutations are idempotent (idempotency keys in DynamoDB); safe to retry.
- **Chaos engineering**: Quarterly GameDays using AWS Fault Injection Simulator to validate failure handling.

---

### 1.5 Security and Compliance

#### Multi-Tenant Data Isolation

```
┌─────────────────────────────────────────────────────┐
│                  TENANT ISOLATION MODEL              │
│                                                     │
│  API Gateway Layer:                                 │
│  ├── JWT contains tenant_id (signed, non-forgeable) │
│  ├── Every request tagged with tenant context       │
│  └── Rate limits applied per-tenant                 │
│                                                     │
│  Application Layer:                                 │
│  ├── Middleware injects tenant_id into all queries   │
│  ├── Service-level authorization checks             │
│  └── No cross-tenant data access possible in code   │
│                                                     │
│  Database Layer:                                    │
│  ├── Aurora: Row-Level Security (RLS) policies      │
│  │   enforced at DB level (defense-in-depth)        │
│  ├── DynamoDB: tenant_id is partition key prefix     │
│  │   (physical data separation by partition)        │
│  ├── S3: bucket policy + prefix-based isolation     │
│  │   (/tenant-{id}/...) with IAM boundaries        │
│  └── Redis: key namespace prefixing (tenant:{id}:*) │
│                                                     │
│  Enterprise Tier (optional):                        │
│  └── Dedicated Aurora cluster per tenant             │
└─────────────────────────────────────────────────────┘
```

#### GDPR/CCPA Compliance Mechanisms

| Requirement | Implementation |
|------------|---------------|
| **Consent management** | Consent Service stores granular consent records (purpose, timestamp, version); funnel SDK collects consent before any data processing |
| **Right to erasure (Art. 17)** | Deletion pipeline: API triggers → cascading delete across all stores (Postgres, DynamoDB, S3, Redis, OpenSearch, Kafka tombstones) with completion audit log |
| **Data portability (Art. 20)** | Export API generates machine-readable JSON/CSV of all user data; async job with download link |
| **Purpose limitation** | Data classification tags on every field; processing pipelines validate purpose against consent |
| **Data minimization** | TTL policies on session data (90 days hot, 2 years cold); automatic anonymization of aged data |
| **Privacy-enhancing technologies** | Differential privacy noise injection on aggregate analytics; k-anonymity checks before any cohort-level reporting |
| **Data residency** | Multi-region deployment option; EU data stays in eu-west-1; configurable per tenant |
| **Encryption** | TLS 1.3 in transit; AES-256 at rest (AWS KMS with per-tenant CMKs for enterprise tier); field-level encryption for PII |
| **Audit trail** | Immutable audit log (append-only DynamoDB table) for all data access, AI decisions, and admin actions |
| **DPO tooling** | Admin dashboard for Data Protection Officers: consent status, processing inventory, breach notification workflow |

#### Additional Security Controls

- **IAM**: Service-level IAM roles (no shared credentials); IRSA (IAM Roles for Service Accounts) in EKS
- **Network**: VPC with private subnets for all data and compute; public subnets only for ALB/NAT; security groups restrict inter-service communication
- **Secrets**: AWS Secrets Manager with automatic rotation; no secrets in environment variables or code
- **Supply chain**: ECR image scanning; Snyk in CI/CD; SBOM generation
- **Penetration testing**: Annual third-party pentest; continuous DAST scanning with OWASP ZAP

---

## Deliverable 2 — AI Model Selection

<!-- Reasoning approach: For each module, I'll match the core task to the model class that best fits the data modality, latency constraint, and interpretability requirement. I'll favor proven architectures with clear fine-tuning paths over speculative approaches, while noting where cutting-edge research provides a meaningful advantage. -->

### 2.1 AI-FA: Autonomous AI Funnel Architect

#### Goal-Driven Funnel Generation

| Aspect | Recommendation |
|--------|---------------|
| **Model Type** | Large Language Model (LLM) for structure/copy generation + Diffusion Model for visual asset generation |
| **Specific Models** | Claude (Anthropic) for funnel structure, copy, and logic generation; Stable Diffusion XL (fine-tuned) for visual elements |
| **Why** | LLMs excel at structured output generation (JSON funnel configs, persuasive copy, logic flows). Claude's instruction-following and long-context capabilities handle complex multi-step funnel specs. Diffusion models produce high-quality visuals on demand. |
| **Training Strategy** | **Pre-trained + prompt engineering + RAG**: Use Claude API with carefully engineered system prompts containing funnel best practices; RAG over a vector store of high-performing funnel templates and copy patterns. Fine-tune Stable Diffusion on brand-consistent visual assets. |
| **Key Risk** | LLM-generated funnels may not convert well initially without human validation. **Mitigation**: Always generate 3+ variants; deploy with automatic A/B testing; human-in-the-loop approval for initial funnels per account. |

#### Dynamic A/B/n Testing & Traffic Allocation

| Aspect | Recommendation |
|--------|---------------|
| **Model Type** | Multi-Armed Bandit (MAB) — specifically Thompson Sampling with contextual features |
| **Specific Architecture** | Contextual Thompson Sampling with neural network reward model (Neural Bandit) |
| **Why** | MABs optimally balance exploration/exploitation; Thompson Sampling provides Bayesian uncertainty quantification; contextual variant uses user features to personalize variant assignment. Superior to fixed A/B test schedules because traffic shifts to winners automatically. |
| **Training Strategy** | **Online learning**: Model updates continuously with each conversion signal. Prior distributions initialized from historical funnel data. Neural reward model pre-trained on historical conversion data, then updated online. |
| **Key Risk** | Cold-start problem for new funnels with no historical data. **Mitigation**: Warm-start from similar funnel archetypes using transfer learning; enforce minimum exploration period (500 sessions per variant) before exploitation. |

#### Predictive Path Optimization

| Aspect | Recommendation |
|--------|---------------|
| **Model Type** | Reinforcement Learning (RL) — specifically model-based RL with a learned environment model |
| **Specific Architecture** | MuZero-inspired approach adapted for funnel sequencing: learned dynamics model + Monte Carlo Tree Search (MCTS) for planning optimal step sequences |
| **Why** | Funnel path optimization is a sequential decision problem where each step affects future conversion probability. RL naturally models this temporal dependency. Model-based RL is sample-efficient (critical when conversion events are sparse). |
| **Training Strategy** | **Offline RL pre-training + online fine-tuning**: Pre-train on historical session logs using Conservative Q-Learning (CQL) to learn safe initial policy; deploy with online fine-tuning that constrains policy drift from the offline-learned baseline. |
| **Key Risk** | RL instability and reward sparsity (conversions are rare events). **Mitigation**: Dense reward shaping (intermediate rewards for engagement signals: scroll depth, click-through, time-on-step); conservative policy updates; fallback to bandit-based step selection if RL policy confidence is low. |

---

### 2.2 CLQN: Cognitive Lead Qualification and Nurturing

#### AI Lead Scoring

| Aspect | Recommendation |
|--------|---------------|
| **Model Type** | Gradient Boosted Decision Trees (GBDT) for primary scoring + neural embedding model for feature enrichment |
| **Specific Models** | XGBoost or LightGBM for scoring; a Transformer-based sequence model for behavioral embedding |
| **Why** | GBDT models are the gold standard for tabular prediction tasks (lead scoring is fundamentally tabular). They handle mixed feature types, missing data, and feature interactions naturally. Superior interpretability via SHAP values (critical for ETAM compliance). The behavioral sequence embedding captures temporal patterns that flat feature vectors miss. |
| **Training Strategy** | **Supervised learning with periodic retraining**: Train on labeled conversion data (lead → customer vs. lead → churn). Retrain weekly on rolling 90-day window. Behavioral embedding model pre-trained on session sequences, fine-tuned per tenant with sufficient data (>1000 leads). |
| **Key Risk** | Label delay (lead conversion can take weeks/months, creating training data lag). **Mitigation**: Use proxy labels (qualified-lead stage transitions) for faster feedback; implement a two-stage model (fast proxy scorer + slow true-conversion scorer). |

#### Personalized Content Generation & Nurturing

| Aspect | Recommendation |
|--------|---------------|
| **Model Type** | Large Language Model for content generation + Sentiment Classification model for response analysis |
| **Specific Models** | Claude (Anthropic) for email/message generation; fine-tuned DeBERTa-v3 for sentiment and intent classification |
| **Why** | LLMs generate coherent, personalized marketing copy given lead context. DeBERTa-v3 provides strong sentence-level classification at low latency (<10ms) for real-time sentiment routing. |
| **Training Strategy** | **LLM**: Prompt engineering + few-shot examples from successful nurturing sequences; RAG over the tenant's historical high-performing messages. **Sentiment model**: Fine-tune DeBERTa-v3-base on labeled lead response data (positive/negative/neutral + intent categories). |
| **Key Risk** | Generated content may feel generic or off-brand. **Mitigation**: Brand voice fine-tuning via style examples in prompts; human approval workflow for first N messages per template type; continuous A/B testing of AI-generated vs. human-written sequences. |

---

### 2.3 OOE: Omnichannel Orchestration Engine

#### Cross-Channel Journey Optimization

| Aspect | Recommendation |
|--------|---------------|
| **Model Type** | Graph Neural Network (GNN) for channel interaction modeling + Multi-Touch Attribution (MTA) model |
| **Specific Architecture** | Temporal Graph Network (TGN) for modeling cross-channel user journeys; Shapley-value-based attribution |
| **Why** | User journeys across channels form temporal graphs (nodes = touchpoints, edges = transitions). TGNs capture both structural and temporal patterns. Shapley-value attribution provides theoretically grounded, fair credit assignment across channels. |
| **Training Strategy** | **Supervised + self-supervised**: Pre-train TGN with self-supervised link prediction on journey graphs; fine-tune on conversion prediction. Shapley values computed via efficient sampling approximations (permutation sampling). |
| **Key Risk** | Data fragmentation across channels makes identity resolution hard. **Mitigation**: Probabilistic identity resolution using device fingerprinting + authenticated ID stitching; uncertainty-aware attribution that accounts for identity confidence. |

#### Automated Ad Spend Optimization

| Aspect | Recommendation |
|--------|---------------|
| **Model Type** | Constrained Optimization via Bayesian Optimization + causal inference for incrementality |
| **Specific Architecture** | Bayesian Optimization with Gaussian Processes (BO-GP) for budget allocation; causal forests for incrementality measurement |
| **Why** | BO-GP efficiently explores the high-dimensional budget allocation space with minimal experiments. Causal forests provide heterogeneous treatment effect estimates to measure true incrementality of ad spend (not just correlation). |
| **Training Strategy** | **Online optimization**: BO-GP updates after each spend cycle (daily); causal forest trained on historical spend experiments with holdout groups. |
| **Key Risk** | Causal identification is hard in observational ad data (confounders everywhere). **Mitigation**: Periodic randomized holdout experiments (1-5% traffic) to calibrate causal estimates; conservative spend recommendations when causal confidence is low. |

---

### 2.4 GDCS: Generative Design and Content Studio

#### Visual Asset Generation

| Aspect | Recommendation |
|--------|---------------|
| **Model Type** | Latent Diffusion Model for image generation; Video Diffusion for short-form video |
| **Specific Models** | SDXL (Stable Diffusion XL) fine-tuned on marketing assets; Stable Video Diffusion for video |
| **Why** | Diffusion models produce photorealistic, diverse outputs with strong controllability (ControlNet for layout adherence). SDXL balances quality and inference speed. Self-hosted for data privacy and cost control at scale. |
| **Training Strategy** | **Fine-tuning**: LoRA fine-tuning of SDXL on curated marketing asset dataset (high-converting ad creatives, landing page heroes). Per-tenant DreamBooth fine-tuning for brand-specific style adaptation (5-20 reference images). |
| **Key Risk** | Generated images may contain artifacts, inappropriate content, or brand-inconsistent elements. **Mitigation**: NSFW classifier gate on all outputs; brand consistency checker (CLIP-based similarity to reference brand assets); human review queue for first uses. |

#### Automated Copywriting

| Aspect | Recommendation |
|--------|---------------|
| **Model Type** | Large Language Model with constrained decoding |
| **Specific Models** | Claude (Anthropic) with structured output enforcement |
| **Why** | Claude's instruction-following enables precise copy generation within constraints (character limits, tone requirements, CTA formats). Structured output ensures copy fits UI templates exactly. |
| **Training Strategy** | **Prompt engineering + RAG + evaluation loop**: System prompts encode copywriting best practices and brand guidelines; RAG retrieves high-performing copy examples; automated A/B testing scores output quality and feeds back into prompt refinement. |
| **Key Risk** | Copy quality variance across languages and markets. **Mitigation**: Language-specific prompt templates; native speaker review for new market launches; automated readability and persuasion scoring. |

#### Brand Consistency Enforcement

| Aspect | Recommendation |
|--------|---------------|
| **Model Type** | CLIP-based multimodal classifier + rule-based validation |
| **Specific Models** | Fine-tuned CLIP (ViT-L/14) for visual brand alignment; rule engine for typography, color, and layout constraints |
| **Why** | CLIP provides semantic understanding of visual-brand alignment (e.g., "does this image feel like our brand?"). Rule engine handles deterministic checks (hex color codes, font families, logo placement). Hybrid approach catches both semantic and pixel-level deviations. |
| **Training Strategy** | **Contrastive fine-tuning**: Fine-tune CLIP with positive pairs (approved brand assets) and negative pairs (off-brand assets) per tenant. Rule engine configured during tenant onboarding. |
| **Key Risk** | Brand consistency is subjective and evolves over time. **Mitigation**: Periodic re-calibration with brand team; confidence scoring with human escalation for borderline cases. |

---

### 2.5 ETAM: Ethical AI and Transparency Module

#### Bias Detection and Mitigation

| Aspect | Recommendation |
|--------|---------------|
| **Model Type** | Statistical fairness auditing framework + adversarial debiasing |
| **Specific Tools** | AI Fairness 360 (IBM) for detection; adversarial debiasing networks for mitigation; fairness constraints in model training (equalized odds, demographic parity) |
| **Why** | AIF360 provides a comprehensive suite of fairness metrics across protected attributes. Adversarial debiasing is model-agnostic and can be applied post-hoc. Multiple fairness definitions allow context-appropriate fairness criteria. |
| **Training Strategy** | **Monitoring pipeline**: Continuous evaluation of all AI model outputs against fairness metrics. Adversarial debiasing applied during model fine-tuning cycles. Fairness constraints added as regularization terms to lead scoring and path optimization models. |
| **Key Risk** | Fairness definitions can conflict (e.g., demographic parity vs. equalized odds). **Mitigation**: Make fairness criteria configurable per deployment context; document trade-offs transparently; default to the most conservative criterion. |

#### Explainable AI (XAI)

| Aspect | Recommendation |
|--------|---------------|
| **Model Type** | SHAP (SHapley Additive exPlanations) for tabular models; attention visualization for sequence models; LLM-generated natural language explanations |
| **Specific Tools** | SHAP library for GBDT explanations; BertViz for attention; Claude for natural language rationale generation |
| **Why** | SHAP provides theoretically grounded, consistent feature attributions for lead scoring (tabular). LLM-generated explanations translate technical attributions into business-readable rationales ("This lead scored highly because they visited the pricing page 3 times and downloaded the whitepaper"). |
| **Training Strategy** | **Post-hoc explanation**: SHAP values computed at inference time for each prediction. LLM explanation prompts templated with model outputs + feature importance + business context. |
| **Key Risk** | Explanations may be unfaithful to actual model reasoning (especially LLM-generated ones). **Mitigation**: Ground LLM explanations strictly in SHAP values and model features; automated faithfulness checks comparing explanation claims to actual feature contributions. |

#### Privacy-Preserving ML

| Aspect | Recommendation |
|--------|---------------|
| **Model Type** | Differential Privacy (DP) training + Federated Learning (FL) for cross-tenant insights |
| **Specific Tools** | Opacus (PyTorch DP-SGD) for differentially private training; Flower framework for federated learning |
| **Why** | DP provides mathematical privacy guarantees during training (no individual's data can be reverse-engineered from model weights). FL enables learning from multi-tenant data without centralizing raw data. |
| **Training Strategy** | **DP-SGD for sensitive models**: Apply differential privacy during lead scoring model training (ε ≤ 8 for strong privacy). **FL for cross-tenant models**: Federated averaging across tenants for shared behavioral models; each tenant's data stays on their partition. |
| **Key Risk** | DP significantly degrades model utility at strong privacy budgets (low ε). **Mitigation**: Use DP only for models touching PII; calibrate privacy budget per data sensitivity tier; supplement with synthetic data augmentation to recover utility. |

---

## Deliverable 3 — Phased Development Roadmap

<!-- Reasoning approach: I'll structure each phase around a clear value hypothesis that can be validated, ensuring that each phase is independently valuable (not just a stepping stone). The key principle is to ship the tightest feedback loop first — get AI-generated funnels in front of real users as fast as possible, then layer on sophistication. -->

### Phase 1 — MVP (Months 0–6)

**Value Hypothesis**: AI-assisted funnel generation with basic optimization converts better than manual funnel building alone.

#### Key Features Shipped

| Feature | Module | Description | Priority |
|---------|--------|-------------|----------|
| AI Funnel Generator | AI-FA | User defines goal + audience → AI generates complete funnel (copy, structure, basic design) using Claude API | P0 — Core value prop |
| Template Library + Customization | AI-FA | 50+ AI-generated starter templates; drag-and-drop editor for manual refinement | P0 — Safety net for AI skeptics |
| Basic A/B Testing | AI-FA | Two-variant split testing with Thompson Sampling traffic allocation | P0 — Validates optimization thesis |
| Event Tracking SDK | Platform | Lightweight JS SDK capturing clicks, form fills, scroll depth, page views | P0 — Data foundation |
| Lead Capture + Basic Scoring | CLQN | Form submission → lead stored with rule-based scoring (engagement frequency, form completeness) | P0 — CRM value |
| CRM Integration (HubSpot, Salesforce) | OOE | One-way push of leads + scores to top 2 CRMs via REST API | P1 — Integration table stakes |
| Consent Management | ETAM | Cookie consent banner; consent records stored; basic deletion API | P0 — Legal requirement |
| Dashboard & Analytics | Platform | Conversion rates, traffic, A/B test results; basic funnel analytics | P0 — User visibility |

#### What Is Deferred

- Dynamic real-time path optimization (RL-based) → Phase 2
- Personalized nurturing sequences → Phase 2
- Visual asset generation (Stable Diffusion) → Phase 2
- Cross-channel orchestration → Phase 2
- Bias detection and XAI → Phase 2 (but data collection for fairness metrics starts in Phase 1)
- Federated learning and differential privacy → Phase 3

#### Team Composition

| Role | Headcount | Focus |
|------|-----------|-------|
| Backend Engineers | 3 | Core services (Funnel Orchestrator, Lead Service, Event Ingestion), Kafka, DynamoDB |
| Frontend Engineers | 2 | Funnel editor (Next.js), funnel runtime (Preact), analytics dashboard |
| ML Engineer | 1 | Claude API integration, Thompson Sampling bandit, basic lead scoring |
| DevOps/Platform Engineer | 1 | EKS setup, CI/CD, observability (Datadog), infrastructure-as-code (Terraform) |
| Product Manager | 1 | Roadmap prioritization, user research, funnel domain expertise |
| Designer | 1 | Funnel templates, editor UX, design system foundation |
| **Total** | **9** | |

#### Critical Technical Dependencies

1. **AWS account setup**: EKS cluster, networking (VPC, subnets), IAM roles — Week 1-2
2. **Claude API access**: Production-tier API key with sufficient rate limits for funnel generation — Week 1
3. **Event pipeline**: Kafka cluster + event schema must be operational before any AI features can train on real data — Week 3-4
4. **Funnel runtime**: Preact-based renderer must achieve <1s FCP (First Contentful Paint) on 3G — Week 4-6

#### Success Metrics

| Metric | Target | Measurement |
|--------|--------|-------------|
| AI-generated funnel conversion rate vs. manual | ≥ parity (within 10%) | A/B test: AI-generated vs. manually built funnels |
| Funnel creation time | < 5 minutes (vs. 2+ hours manual) | In-app timing from goal input to published funnel |
| Bandit optimization lift | ≥ 15% conversion lift over uniform traffic split | Before/after analysis on accounts using A/B optimization |
| System availability | ≥ 99.5% uptime | Synthetic monitoring + real-user monitoring |
| Onboarding completion rate | ≥ 60% of signups create a funnel within 24 hours | Product analytics (Mixpanel/Amplitude) |

---

### Phase 2 — V1.0 (Months 6–18)

**Value Hypothesis**: Autonomous funnel optimization with intelligent lead nurturing creates a self-improving growth engine that outperforms human-managed funnels.

#### Key Features Shipped

| Feature | Module | Description |
|---------|--------|-------------|
| **Dynamic Path Optimization** | AI-FA | RL-based real-time path selection; each user gets a personalized funnel step sequence based on behavioral signals |
| **Multivariate Testing** | AI-FA | A/B/n testing across copy, layout, CTA, and images simultaneously with contextual bandit allocation |
| **AI Lead Scoring (ML)** | CLQN | XGBoost model replacing rule-based scoring; SHAP-based score explanations in CRM |
| **Personalized Nurturing** | CLQN | AI-generated email/SMS follow-up sequences personalized per lead segment and behavior |
| **Sentiment Analysis** | CLQN | DeBERTa-based classification of lead responses; adaptive sequence adjustments |
| **Visual Asset Generation** | GDCS | Stable Diffusion integration for on-demand hero images, ad creatives, and background assets |
| **AI Copywriting Studio** | GDCS | Dedicated copy generation UI: headlines, body, CTAs with tone/length controls and A/B variants |
| **Brand Consistency Checker** | GDCS | CLIP-based brand alignment scoring on all generated assets |
| **Multi-Channel Delivery** | OOE | Email + SMS + WhatsApp delivery for nurturing sequences; basic channel preference learning |
| **CRM Bi-Directional Sync** | OOE | Two-way sync with Salesforce, HubSpot; lead updates flow both ways |
| **Fairness Dashboard** | ETAM | Bias metrics across lead scoring and path optimization; alerting on fairness threshold violations |
| **XAI Explanations** | ETAM | SHAP-based feature attributions for lead scores; natural language explanations via Claude |
| **Multi-Touch Attribution** | OOE | Shapley-value attribution across funnel touchpoints and channels |
| **Advanced Analytics** | Platform | Cohort analysis, funnel drop-off visualization, customer journey mapping, conversion time-series |

#### Infrastructure Maturation

| Area | Change |
|------|--------|
| **ML Platform** | SageMaker Endpoints for real-time inference; Feature Store operational; MLflow for experiment tracking |
| **Data Pipeline** | Full lambda architecture: Kafka (real-time) + S3/Glue (batch); Athena for ad-hoc analytics |
| **Multi-region** | EU deployment (eu-west-1) for GDPR data residency |
| **Performance** | Redis feature store serving <5ms; inference p99 <50ms; funnel FCP <800ms |
| **Security** | SOC 2 Type I certification in progress; annual pentest; DAST scanning in CI |

#### Team Composition

| Role | Headcount | Change from Phase 1 |
|------|-----------|---------------------|
| Backend Engineers | 5 | +2 (omnichannel, nurturing engine) |
| Frontend Engineers | 3 | +1 (content studio UI, analytics dashboards) |
| ML Engineers | 3 | +2 (RL path optimization, lead scoring, content generation) |
| Data Engineer | 1 | New (data lake, feature pipelines, attribution) |
| DevOps/Platform Engineer | 2 | +1 (ML infra, multi-region) |
| Product Manager | 1 | Same |
| Designer | 1 | Same |
| QA/Test Engineer | 1 | New (automated testing, chaos engineering) |
| **Total** | **17** | +8 from Phase 1 |

#### Critical Technical Dependencies

1. **RL training infrastructure**: GPU instances for RL policy training; environment simulator for offline training before online deployment
2. **Feature Store maturity**: Online/offline feature parity; <5ms serving latency for real-time inference
3. **Stable Diffusion GPU capacity**: Dedicated inference endpoints (g5.xlarge minimum); image generation target <5s per asset
4. **Multi-region networking**: Cross-region data replication strategy for tenant data residency; latency-optimized routing

#### Success Metrics

| Metric | Target | Measurement |
|--------|--------|-------------|
| RL path optimization conversion lift | ≥ 25% over static best variant | Controlled experiment: RL vs. bandit-only |
| AI lead scoring accuracy | AUC ≥ 0.85 on conversion prediction | Holdout test set evaluation (weekly) |
| Nurturing sequence engagement | ≥ 30% open rate, ≥ 5% click rate | Email/SMS analytics |
| Asset generation acceptance rate | ≥ 70% of generated assets used without edits | In-app tracking of edit-before-publish actions |
| Net Revenue Retention | ≥ 120% | Expansion revenue from existing accounts |
| SOC 2 Type I | Achieved | Audit completion |

---

### Phase 3 — V2.0 (Months 18–36)

**Value Hypothesis**: Fully autonomous, self-improving funnel optimization with cross-tenant intelligence creates a defensible competitive moat via network effects in AI performance.

#### What Full Autonomy Looks Like

```
USER INPUT:     "I want more enterprise leads for my SaaS product"
                         │
                         ▼
    ┌────────────────────────────────────────┐
    │        AUTONOMOUS AI-FLOW ENGINE       │
    │                                        │
    │  1. Analyzes product positioning       │
    │     (website, competitors, market)     │
    │                                        │
    │  2. Generates complete funnel strategy  │
    │     (awareness → consideration →       │
    │      conversion → retention)           │
    │                                        │
    │  3. Creates all assets autonomously    │
    │     (landing pages, ad creatives,      │
    │      email sequences, video)           │
    │                                        │
    │  4. Deploys across channels            │
    │     (paid social, search, email,       │
    │      remarketing, partner sites)       │
    │                                        │
    │  5. Optimizes continuously             │
    │     (budgets, creatives, paths,        │
    │      audiences, timing, channels)      │
    │                                        │
    │  6. Reports and explains               │
    │     ("I shifted budget from Facebook   │
    │      to LinkedIn because enterprise    │
    │      leads from LinkedIn convert at    │
    │      3.2x the rate for $42 lower CAC") │
    └────────────────────────────────────────┘
                         │
                         ▼
    USER ACTION:  Review dashboard, approve/adjust strategy,
                  focus on closing deals the AI surfaces
```

#### Key Features Shipped

| Feature | Module | Description |
|---------|--------|-------------|
| **Autonomous Campaign Manager** | AI-FA + OOE | End-to-end campaign orchestration: goal → strategy → assets → deployment → optimization, with human oversight dashboard |
| **Cross-Tenant Intelligence** | Platform | Federated learning across tenants (privacy-preserving); shared behavioral models improve conversion predictions for all customers via network effects |
| **Predictive Revenue Forecasting** | CLQN | ML models predict revenue per lead with confidence intervals; sales team prioritization recommendations |
| **Voice & Conversational Funnels** | OOE | Voice assistant integration (Alexa, Google); chatbot-driven funnel experiences on WhatsApp/Messenger |
| **Video Generation** | GDCS | AI-generated short-form video ads and funnel hero videos using Stable Video Diffusion |
| **Real-Time Creative Optimization** | GDCS | Dynamic creative optimization: ad visuals and copy adapt per-impression based on audience signals |
| **Full Differential Privacy** | ETAM | DP-SGD training for all PII-touching models; formal privacy guarantees published per model |
| **Regulatory Compliance Automation** | ETAM | Auto-detection of regulatory requirements per jurisdiction; automated compliance adjustments |
| **White-Label Platform** | Platform | Full white-label solution for agencies and resellers; per-tenant branding, custom domains, sub-accounts |
| **Marketplace** | Platform | Third-party funnel template and integration marketplace; developer API for custom blocks |
| **Advanced Causal Analytics** | OOE | Causal inference dashboards showing true incrementality of each channel, campaign, and funnel variant |

#### New Capabilities Emerging from Data Scale

| Capability | Enabler |
|-----------|---------|
| **Industry-Specific Funnel Intelligence** | Sufficient cross-tenant data to build industry-vertical models (SaaS, e-commerce, local services, B2B) |
| **Predictive Audience Building** | Lookalike model trained on cross-tenant conversion data identifies high-value audiences before campaign launch |
| **Autonomous Budget Reallocation** | RL agent manages total marketing budget across channels, campaigns, and time-of-day with formal regret bounds |
| **Competitive Intelligence** | NLP analysis of competitor funnels, ads, and positioning to inform strategy recommendations |

#### Team Composition

| Role | Headcount | Change from Phase 2 |
|------|-----------|---------------------|
| Backend Engineers | 7 | +2 (marketplace, white-label, voice) |
| Frontend Engineers | 4 | +1 (marketplace UI, voice/chat interfaces) |
| ML Engineers | 5 | +2 (federated learning, video gen, causal inference) |
| ML Research Scientist | 1 | New (novel architectures, cross-tenant learning, privacy research) |
| Data Engineers | 2 | +1 (cross-tenant data pipelines, privacy infrastructure) |
| DevOps/Platform Engineers | 3 | +1 (multi-cloud, white-label infrastructure) |
| Product Managers | 2 | +1 (marketplace, enterprise/agency segment) |
| Designer | 2 | +1 (voice UX, marketplace) |
| QA/Test Engineers | 2 | +1 (ML testing, fairness validation) |
| Security Engineer | 1 | New (dedicated security for privacy-preserving ML, compliance automation) |
| Developer Relations | 1 | New (marketplace ecosystem, API documentation) |
| **Total** | **30** | +13 from Phase 2 |

#### Critical Technical Dependencies

1. **Federated learning infrastructure**: Flower framework deployment; secure aggregation servers; tenant opt-in governance
2. **GPU capacity for video generation**: Significant GPU compute (g5.12xlarge+); likely need reserved capacity or on-prem GPU cluster for cost management
3. **Multi-cloud strategy**: Consider GCP Vertex AI or Azure ML as secondary ML platform to reduce single-vendor risk and access TPU capacity
4. **Regulatory partnerships**: Legal review of cross-tenant federated learning; privacy counsel for DP guarantee claims
5. **Marketplace platform**: Developer portal, API gateway for third-party integrations, review/approval workflow, billing integration

#### Success Metrics

| Metric | Target | Measurement |
|--------|--------|-------------|
| Autonomous campaign ROI | ≥ 2x manual campaign management | Controlled study: AI-managed vs. human-managed campaigns |
| Federated model lift | ≥ 10% conversion improvement from cross-tenant learning vs. single-tenant models | A/B test of federated vs. local model per new tenant |
| Platform revenue from marketplace | ≥ 15% of total revenue | Transaction and subscription fees from marketplace |
| Customer time-to-value | < 30 minutes from signup to first live campaign | Onboarding funnel analytics |
| Enterprise NPS | ≥ 50 | Quarterly survey |
| SOC 2 Type II + ISO 27001 | Achieved | Annual audit |
| ARR | $10M+ | Finance |

---

## Appendix: Architecture Decision Records (ADRs)

### ADR-001: AWS as Primary Cloud Provider

**Decision**: AWS over GCP/Azure
**Rationale**: Broadest managed service portfolio (MSK, SageMaker, DynamoDB); largest market share means easier hiring; strongest enterprise compliance certifications. GCP considered for superior ML tooling (TPUs, Vertex AI) but SageMaker has closed the gap. May introduce GCP as secondary ML compute in Phase 3.

### ADR-002: Kafka over EventBridge for Core Event Bus

**Decision**: Amazon MSK (Kafka) over EventBridge
**Rationale**: Kafka provides ordered, replayable event streams essential for RL training data, audit trails, and event sourcing. EventBridge is simpler but lacks replay, ordering guarantees, and high-throughput stream processing capabilities. Kafka's consumer group model better fits our multi-consumer architecture (analytics, ML, CRM sync all consuming the same events).

### ADR-003: PostgreSQL RLS for Multi-Tenancy over Schema-per-Tenant

**Decision**: Shared schema with Row-Level Security
**Rationale**: Schema-per-tenant becomes operationally expensive beyond 100 tenants (migration complexity, connection pooling). RLS provides strong isolation with single-schema simplicity. Enterprise tier can upgrade to dedicated clusters if needed. Defense-in-depth: application-layer tenant filtering + database-layer RLS + audit logging.

### ADR-004: Claude API over Self-Hosted LLM for Content Generation

**Decision**: Claude API (managed) over self-hosted open-source LLM
**Rationale**: Claude provides superior instruction-following and structured output generation critical for funnel copy quality. Managed API eliminates GPU infrastructure ops burden. Cost at MVP scale (~$0.01-0.05 per funnel generation) is negligible vs. self-hosted GPU costs. Reassess at Phase 3 scale if API costs exceed $50K/month, at which point fine-tuned open-source model on dedicated hardware may be cost-efficient.

### ADR-005: Thompson Sampling over Epsilon-Greedy for A/B Testing

**Decision**: Thompson Sampling (Bayesian) over Epsilon-Greedy
**Rationale**: Thompson Sampling naturally balances exploration/exploitation via posterior sampling; converges faster than epsilon-greedy; provides uncertainty quantification for free (useful for knowing when to "call" a test); handles non-stationary rewards better (important as funnels evolve).
