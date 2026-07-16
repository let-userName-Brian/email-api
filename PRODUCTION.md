# From Demo to Production: Recommended Tech Stack

This document maps each shortcut taken in the demo to a production-grade
choice, with rationale and a migration path. The demo was deliberately built so
that every seam below is isolated - swapping a piece means replacing one module,
not rewriting the app.

## At a glance

| Area | Demo today | Production recommendation |
|---|---|---|
| API framework | FastAPI + uvicorn `--reload` | Keep FastAPI; gunicorn w/ uvicorn workers, containerized |
| Database | SQLite file | PostgreSQL 16 + pgvector (managed, or CloudNativePG in-cluster) |
| Migrations | `create_all()` on startup | Alembic (CI-driven migration job) |
| Flow execution | Inline, synchronous, in the request | Redis-backed worker pool (ARQ or Celery); Temporal if flows grow |
| Scheduling | Simulated `schedule` node | DB-backed schedules + leader-locked scheduler Deployment |
| User auth | Mock base64 token | Okta OIDC with PIV card sign-on, email-claim identity, group-based RBAC |
| Graph access | ROPC service account | App-only client credentials + Application Access Policy |
| Mail triggers | Poll folder on dry-run | Graph change notifications (webhooks) + delta queries |
| LLM gateway | Open WebUI + LiteLLM side by side | LiteLLM proxy as the single gateway for all model traffic |
| RAG / vectors | Simulated `embed_rag` node | pgvector in the same Postgres (Qdrant if scale demands) |
| Secrets | `.env` file | Vault-backed K8s secrets (External Secrets Operator or CSI driver) |
| Observability | `logging` to stdout | structlog + OpenTelemetry → Prometheus/Grafana; Langfuse for LLM traces |
| Deployment | `uvicorn` on a laptop | Kubernetes (Helm/Kustomize), existing CI/CD pipeline |

---

## Infrastructure (Kubernetes)

The platform targets a Kubernetes cluster. Everything below deploys from the
**same application image** with different entrypoints, plus two stateful
services. CI/CD already exists; these are the workloads it deploys.

### Workloads

| Workload | Kind | Replicas | Entrypoint / notes |
|---|---|---|---|
| `api` | Deployment + Service + Ingress | 2+ | gunicorn w/ uvicorn workers; stateless, scale on CPU |
| `worker` | Deployment | 1..N | ARQ/Celery worker; scale on queue depth (KEDA `redis` scaler) |
| `scheduler` | Deployment | 1 (leader-locked) | tiny loop: scan due schedules, enqueue runs |
| `litellm` | Deployment + Service | 1–2 | LiteLLM proxy; cluster-internal only |
| `web` | Deployment or static hosting | 2 | SPA behind the same Ingress host as the API (kills the permissive CORS config) |
| `migrate` | Job (pre-deploy hook) | - | `alembic upgrade head`, run by the pipeline before rollout |

### Stateful services

- **PostgreSQL 16 with pgvector** - a managed offering if the environment
  provides one; otherwise **CloudNativePG** operator in-cluster (HA, backups,
  PITR are its job, not a hand-rolled StatefulSet's). One database serves app
  tables, schedules, run history, and vectors.
- **Redis** - single instance (or Sentinel pair) via managed service or the
  Bitnami chart. It carries three things: the **job queue**, **run-progress
  pub/sub**, and the **scheduler leader lock**. No persistence guarantees
  needed beyond the queue; jobs are re-derivable from the `schedules` table.

**No dedicated message broker.** Redis *is* the queue - RabbitMQ/Kafka would
add operational weight for throughput this platform will not see. (At very
small scale, Postgres-as-queue with `FOR UPDATE SKIP LOCKED` is a legitimate
way to drop Redis entirely, at the cost of live-progress pub/sub.)

**Why not Kubernetes CronJobs for schedules?** Schedules are *per-flow user
data* created and edited at runtime in the builder - modeling them as cluster
objects would mean the API writing CronJob manifests on every save. A
`schedules` table plus one scheduler loop keeps schedule state where the rest
of the flow state lives, with normal transactions and auditability.

### Execution model: what runs a flow, and when

The key shift from the demo: today the API executes flows inline in the HTTP
request. In production **the API never executes anything** - it persists and
enqueues; workers are the only processes that run the engine.

Lifecycle of a flow saved with a `schedule` node set to every 15 minutes:

1. **Save/activate** - the API writes the flow document to Postgres (as
   today), scans it for a `schedule` node, and upserts a `schedules` row:
   `flow_id`, cron expression (`*/15 * * * *`), timezone, `next_run_at`,
   `enabled`, pinned flow version. Nothing executes on save. Deactivating the
   flow flips `enabled` off.
2. **Scheduler fires** - every ~30s the scheduler (holding the leader lock)
   runs `SELECT … FROM schedules WHERE next_run_at <= now() AND enabled FOR
   UPDATE SKIP LOCKED`, enqueues `{run_id, flow_id, flow_version}` to Redis
   for each due row, and advances `next_run_at`. It converts "time passed"
   into "job enqueued" - it never runs flows itself.
3. **Worker executes** - a worker pops the job, loads the pinned flow
   document, creates a `Run` row (`running`), and executes the existing
   interpreter (`run_flow_events` moves into the worker unchanged - it is
   already a pure function of `(document, deps)`). Node-by-node progress is
   published to Redis pub/sub channel `run:{run_id}`; the result and final
   status land on the `Run` row. Retries/timeouts live in this layer.
4. **UI observes (optionally)** - the API's SSE endpoint subscribes to
   `run:{run_id}` and forwards events, so live node status works identically
   for manual runs and cron fires. If nobody is watching, results simply land
   in run history.
5. **Manual "run now"** - same path minus the scheduler: the API enqueues
   directly and returns the `run_id`.

### Cluster plumbing

- **Ingress** (nginx/other) terminating TLS for `web` + `api` on one host.
- **NetworkPolicies**: only `api`/`worker`/`scheduler` reach Postgres and
  Redis; only `api`/`worker` reach `litellm`; `litellm` is the only egress to
  model providers.
- **Secrets** via External Secrets Operator or the Secrets Store CSI driver
  backed by the org's vault - no secrets in manifests or images.
- **PodDisruptionBudgets** for `api`; the `scheduler` is safe to restart at
  any time (the lock and `next_run_at` make fires idempotent-ish; the queue
  dedupes on `run_id`).

---

## 1. Database: SQLite → PostgreSQL

**Choice:** PostgreSQL 16 with pgvector (managed offering if available,
otherwise CloudNativePG in-cluster - see Infrastructure above), accessed
through the existing SQLModel/SQLAlchemy layer.

- Flow documents (`Flow.document`) move from a generic `JSON` column to
  **JSONB**, which gets indexing (`GIN`) and in-place querying - useful for
  "find all flows containing a `chat_bot` node" style admin queries.
- Add a `flow_versions` table (flow_id, version, document, author, timestamp)
  so activating a flow pins a version and runs are reproducible/auditable.
- Replace startup `create_all()` with **Alembic** migrations; the demo's
  `db.py` already keys connect args off the URL, so the swap is the
  `DATABASE_URL` plus a migration baseline.
- `Run.result` also becomes JSONB with a retention policy (e.g. prune raw
  results after 90 days, keep the summary row).

## 2. Execution: inline dry-run → queue + workers

**Choice:** Redis + a Python worker pool. **ARQ** is
the lightest fit for an asyncio/FastAPI codebase; **Celery** if the team wants
the batteries (retries, rate limits, flower). Either way:

- `POST /api/runs` enqueues a job and returns a run id; the SSE endpoint is
  replaced by (or backed with) Redis pub/sub so any API replica can stream
  progress for any run.
- The interpreter (`app/engine/interpreter.py`) moves into the worker image
  unchanged - it's already a pure function of `(document, deps)`.
- Per-node timeouts and retries live in the worker, not the engine, so node
  runners stay simple.

**When to reach for Temporal:** if flows gain real write actions, human
approval steps, or long waits (e.g. "wait 2 days, then follow up"), a durable
workflow engine (Temporal, which runs well on K8s via its Helm chart) beats
hand-rolled queue state machines. Don't start there; start with Redis +
workers.

## 3. Scheduling: simulated node → real scheduler

The `schedule` node currently just records intent. In production:

- Persist schedules to a `schedules` table when a flow with a schedule node is
  **activated** (frequency, cron expression, timezone, flow version).
- A single leader-locked scheduler process (Postgres advisory lock or Redis
  lock) scans due schedules and enqueues runs - this avoids duplicate fires
  when running multiple replicas.
- With Celery, this is Celery Beat + `django-celery-beat`-style DB schedules;
  with Temporal, native cron schedules replace the whole component.

## 4. Identity: mock login → Okta OIDC (PIV smart card)

The demo's `auth.py` hands out unsigned base64 tokens. Production: users
authenticate with their **PIV card through Okta**, and the platform keys
everything off the **email claim** in the resulting token.

- **Okta (OIDC)** as the identity provider, with PIV/CAC smart-card auth
  configured as the Okta sign-on method. The SPA uses the **Okta Auth JS /
  React SDK** (auth code + PKCE) and sends Okta-issued access tokens.
- The API validates JWTs against the Okta org's JWKS (`PyJWT` + cached keys,
  or `okta-jwt-verifier`), checking audience, issuer, and expiry.
- The verified **`email` claim becomes the principal identity** - it's already
  the key used for mailbox linking (`user_mailboxes` / linked mailbox emails),
  so authorization logic carries over unchanged: a user sees only
  mailboxes onboarded to their email.
- Roles come from **Okta groups** mapped into a `groups` claim (e.g.
  `platform-admins` → admin), replacing the self-declared `role` field.
  `Principal` and `require_admin` keep their shape; only `_decode_token`
  changes.
- Note the identity split this creates: **Okta authenticates the user**, while
  **Graph access is app-only against Entra** (section 5). The user's Okta
  email is matched to onboarded mailboxes in our DB - the user never holds a
  Graph token, so mailbox email casing/aliasing should be normalized at
  onboarding time.
- Add per-route rate limiting at the Ingress/gateway layer rather than
  in-process.

## 5. Microsoft Graph: ROPC → app-only + access policy

ROPC is deprecated by Microsoft and breaks with MFA/passwordless - it cannot
ship. Replace with:

- **Client credentials flow** (app-only) using a certificate stored in the
  org's vault, via MSAL's confidential client.
- **Application Access Policy** in Exchange Online scoping the app to an
  allow-listed mail-enabled security group - this is what makes "the platform
  can only touch onboarded mailboxes" a hard guarantee instead of a code path.
- Real (non-simulated) `file`/`reply` nodes then use `Mail.ReadWrite` /
  `Mail.Send` application permissions, gated by a per-mailbox `write_enabled`
  flag set during onboarding.
- Replace poll-on-run triggers with **Graph change notifications** (webhook
  subscriptions with lifecycle renewal) plus **delta queries** for catch-up,
  so active flows react to mail in near-real-time instead of on demand.

## 6. LLM layer: consolidate on LiteLLM

The demo grew two LLM paths (Open WebUI for classify/summarize, LiteLLM for
the chat bot). Production should have **one**:

- Run the **LiteLLM proxy** as the single OpenAI-compatible gateway. Point
  `classify`/`summarize` at it too and delete the OWUI client.
- Use LiteLLM's **virtual keys** for per-tenant/per-flow budgets, rate limits,
  and spend tracking; model routing and provider fallbacks come free.
- Prefer **structured outputs / JSON mode** for classify instead of the
  regex-parse in `core/llm/parse.py` - cheaper failure handling.
- Add **Langfuse** (or LiteLLM's built-in logging callbacks) for prompt/trace
  observability: per-node latency, token spend per tenant, drift review.

## 7. RAG: simulated embed → pgvector

- Start with **pgvector** in the same Postgres - one database to operate, and
  mailbox-scale corpora (10³–10⁵ chunks per tenant) are well within its range.
  Move to a dedicated store (Qdrant, Azure AI Search) only if scale or hybrid
  search demands it.
- Embedding jobs run in the same worker pool; the `embed_rag` node enqueues
  and reports progress rather than embedding inline.
- Chunking: token-based (~512 tokens with overlap) via `tiktoken`, keyed by
  message id + folder so re-runs upsert instead of duplicating.
- The chat bot node's `contextSource` gains a `rag` option: embed the prompt,
  similarity-search the collection, and stuff top-k chunks - the seam already
  exists in `RunContext.rag_index`.

## 8. Configuration and secrets

- Replace raw `os.environ` + `.env` with **pydantic-settings** (typed,
  validated at boot, fails fast on missing config).
- Secrets (Graph cert, LiteLLM master key, DB password) live in the org's
  vault and reach pods via **External Secrets Operator** or the **Secrets
  Store CSI driver** - no credentials in manifests or images. Local dev keeps
  `.env` via pydantic-settings' dotenv support.

## 9. Observability

- **structlog** for JSON logs with request/run/node correlation ids, scraped
  by the cluster's log pipeline (Loki/Fluent Bit or whatever is in place).
- **OpenTelemetry** auto-instrumentation for FastAPI, SQLAlchemy, and HTTP
  clients, exported through an **OTel Collector** to the cluster's
  Prometheus/Grafana/Tempo stack.
- **Sentry** for exception tracking on API and workers.
- Metrics worth alarming on from day one: run failure rate, node error rate by
  type, Graph 429s, LLM latency/timeout rate, queue depth, scheduler lag.

## 10. Deployment and CI/CD

CI/CD already exists; the deploy targets are the Kubernetes workloads in the
Infrastructure section (one image, three entrypoints: `api`, `worker`,
`scheduler`, plus the `migrate` Job as a pre-deploy hook).

- Package with **Helm** (or Kustomize overlays) so per-env config is values,
  not manifest copies.
- Pipeline order per release: build/push image → run `migrate` Job → roll
  `api`/`worker`/`scheduler`. Alembic migrations must stay
  backward-compatible one version so old pods can serve during rollout.
- Testing seams that already exist: the engine is pure, and Graph/LLM clients
  are constructor-injected, so unit tests mock at `NodeDeps` and integration
  tests use `respx`-style HTTP mocks. Add `ruff` + `mypy` + `pytest` gates on
  PR if not already present.
- Keep the Entra app registration and Exchange Application Access Policy in
  reviewable IaC/scripts - those two especially should not be portal clicks.

---

## Suggested sequencing

1. **Foundations** - Postgres + Alembic, pydantic-settings, vault-backed
   secrets, structlog/OTel, Helm charts for the K8s workloads. No feature
   change, kills the riskiest demo debt.
2. **Identity & Graph** - Okta OIDC (PIV) on both apps with email-claim
   identity; app-only Graph + access policy. ROPC removal is the single most
   important security item.
3. **Async engine** - Redis + workers, run streaming via pub/sub, DB-backed
   scheduler. The `schedule` node becomes real here.
4. **LLM consolidation** - LiteLLM proxy for everything, virtual keys,
   Langfuse. `chat_bot` is already there; migrate classify/summarize.
5. **Real actions & RAG** - pgvector embedding pipeline, real file/reply
   behind per-mailbox write gates, Graph webhooks for live triggers.
