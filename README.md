# AI Webhook Ingestion Service

> Ingests arbitrary vendor webhook payloads, uses an LLM to classify and normalize them into strict internal schemas, and persists them — correctly handling duplicates, out-of-order delivery, and the sub-second ack requirement.

**Stack:** Django + DRF · Celery · Redis · PostgreSQL (SQLite for development) · OpenAI / Anthropic

---

## Quick start

### 1. Prerequisites

- Python 3.11+
- Redis (`brew install redis` or `docker run -p 6379:6379 redis`)
- PostgreSQL (optional — SQLite used by default in development)

### 2. Install dependencies

```bash
python -m venv env
source env/bin/activate        # Windows: env\Scripts\activate
pip install -r requirements.txt
```

### 3. Configure environment

```bash
cp .env.example .env
```

Edit `.env` and set at minimum one LLM API key:

```dotenv
LLM_PROVIDER=openai
OPENAI_API_KEY=sk-...

# — OR —
# LLM_PROVIDER=anthropic
# ANTHROPIC_API_KEY=sk-ant-...
```

### 4. Run migrations

```bash
python manage.py migrate
```

### 5. Start services

```bash
# Terminal 1 – Django dev server
python manage.py runserver

# Terminal 2 – Celery worker
celery -A glacis worker --loglevel=info
```

### 6. Send a test webhook

Vendors must be registered before they can ingest:

```bash
# Register the vendor
curl -s -X POST http://localhost:8000/v1/vendors/ \
  -H "Content-Type: application/json" \
  -d '{"slug": "maersk", "name": "Maersk Line"}'

# Ingest a webhook
curl -s -X POST http://localhost:8000/v1/webhooks/maersk/ \
  -H "Content-Type: application/json" \
  -d '{
    "carrier_scac": "MAEU",
    "event_msg_id": "MAEU-EVT-2026-04-19-0042",
    "transport_doc": {"type": "MBL", "number": "MAEU240498712"},
    "container": "MSKU7748112",
    "milestone": "Full container received at origin terminal",
    "milestone_at": "2026-04-19T11:15:00+08:00",
    "port": {"code": "CNSHA", "name": "Shanghai"}
  }'
```

Expected response (`202 Accepted`):
```json
{"id": "<uuid>", "status": "accepted"}
```

Interactive API docs (Swagger UI): http://localhost:8000/docs/

---

## API

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/v1/vendors/` | Register a new vendor (required before ingesting) |
| `GET` | `/v1/vendors/` | List all registered vendors |
| `GET` | `/v1/vendors/{slug}/` | Get a single vendor |
| `POST` | `/v1/webhooks/{vendor}/` | Ingest any JSON payload. Returns `202` immediately; `404` if vendor not registered; `400` if body is not valid JSON. |
| `GET` | `/v1/entities/{id}/` | Current state and ordered event timeline for one entity. |
| `GET` | `/v1/events/{id}/` | Raw + normalized data for one webhook event. |

---

## Configuration (`.env`)

| Variable | Default | Description |
|----------|---------|-------------|
| `LLM_PROVIDER` | `openai` | LLM backend: `openai` or `anthropic` |
| `OPENAI_API_KEY` | — | Required when `LLM_PROVIDER=openai` |
| `ANTHROPIC_API_KEY` | — | Required when `LLM_PROVIDER=anthropic` |
| `LLM_MODEL` | `gpt-4o-mini` / `claude-haiku-4-5-20251001` | Model override (defaults per provider) |
| `LLM_CONFIDENCE_THRESHOLD` | `0.6` | Below this, events are forced to `UNCLASSIFIED` |
| `LLM_MAX_RETRIES` | `3` | LLM call attempts per webhook before dead-lettering |
| `CELERY_BROKER_URL` | `redis://localhost:6379/0` | Celery broker |
| `CELERY_RESULT_BACKEND` | `redis://localhost:6379/0` | Celery result backend |

---

## Running tests

```bash
python manage.py test webhooks --verbosity=2
```

The test suite (47 tests) covers:

- **Golden payloads** — all six appendix payloads: correct classification, canonical state, identifiers, amounts, UTC timestamps
- **Layer-1 dedup** — exact retransmissions produce one `RawWebhookEvent`; key-order-independent (SHA-256 of sorted JSON)
- **Layer-2 semantic dedup** — nonce-injected payloads pass Layer-1 but are collapsed by the `(entity, state, event_at)` constraint
- **Out-of-order delivery** — `DELIVERED` arriving before `IN_TRANSIT`; projection uses business time so `current_state` stays `DELIVERED`
- **Invoice branching** — `ISSUED → PAID → REFUNDED` and `ISSUED → VOIDED`; events arriving out of physical order still project correctly
- **LLM failure** — mocked `NormalizationError` dead-letters the raw event; raw payload is preserved intact for replay
- **Vendor registration** — duplicate slug returns 409; unregistered vendor on ingest returns 404; invalid slug format returns 400
- **Idempotency** — re-processing an already-`PROCESSED` event is a no-op

No LLM calls are made in tests — the normalizer is mocked at the task boundary.

---

## Architecture

### The two-plane split

The fundamental tension: vendors expect a sub-second acknowledgment, but LLM normalization takes 1–10 seconds and can fail. Coupling these would mean every vendor ack waits on LLM availability. The solution is two independent planes:

```
Vendors ──POST──▶  Ingestion plane (sync, < 50 ms)
                      │  1. Parse JSON
                      │  2. Layer-1 dedup (SHA-256 of sorted JSON)
                      │  3. Persist RawWebhookEvent
                      │  4. Enqueue Celery task
                      └──202 Accepted ──▶ Vendor

                   Processing plane (async, Celery worker)
                      │  1. Load raw event
                      │  2. Call LLM → classify + normalize → CanonicalEvent
                      │  3. Resolve / create Entity via business identifiers
                      │  4. Persist NormalizedEvent (Layer-2 dedup constraint)
                      │  5. Reproject entity current_state from event log
                      └──▶ PostgreSQL
```

The `RawWebhookEvent` is the durability boundary. The `202 Accepted` is sent as soon as the raw payload is persisted — everything after that can fail and be replayed from the raw log. The ingestion plane contains zero business logic.

---

### Idempotency — two layers

Vendors are notorious for firing the same payload multiple times. A single dedup mechanism is not enough:

**Layer 1 — Transport dedup** (`unique(vendor, idempotency_key)` on `RawWebhookEvent`)

The idempotency key is `SHA-256(json.dumps(payload, sort_keys=True))`. Sorting keys before hashing means the same logical payload deduplicates regardless of field insertion order in the request body. This check runs entirely in the ingestion plane — zero LLM cost for exact retransmissions. A re-POST of a seen payload returns `202` with the original event UUID.

**Layer 2 — Semantic dedup** (`unique(entity, canonical_state, event_at)` on `NormalizedEvent`)

Catches the nonce-injection case: a vendor adds a `received_nonce` or timestamp to an otherwise identical payload on retry. The two payloads have different SHA-256 hashes and both pass Layer-1, but after LLM normalization they produce the same `(entity, canonical_state, event_at)` tuple. The database constraint collapses them to one `NormalizedEvent`.

**Why both layers are needed:** Layer-1 alone is leaky against nonce injection. Layer-2 alone requires an LLM call on every retransmission (cost and latency). Together they are cheap and correct.

---

### Out-of-order delivery via event sourcing

`current_state` on `Entity` is a *projection* — a value derived from the event log, not a mutable field overwritten on each webhook arrival. On every new `NormalizedEvent`, the projection is recomputed by sorting the entity's full event log by `event_at` (business time) and folding it through the state machine.

A late `IN_TRANSIT` arriving physically after `DELIVERED` is stored in the log with the correct business timestamp. When the projection reruns, it sees `IN_TRANSIT` at an earlier `event_at` and `DELIVERED` at a later one, and correctly yields `DELIVERED` as the current state.

---

### State machines

**Shipment** is rank-monotonic: the states have a total order (`PICKED_UP < IN_TRANSIT < OUT_FOR_DELIVERY < DELIVERED`) and the projection picks the highest-ranked state seen in business-time order.

**Invoice** uses an explicit DAG:

```
ISSUED ──▶ PAID ──▶ REFUNDED
       └──▶ VOIDED
```

Transitions not in the DAG (e.g., `VOIDED → PAID`) are stored in the log with `is_anomalous=True` and excluded from the projection. They are data-integrity signals for operations review, not silent corruptions.

---

### Entity resolution

The LLM extracts typed business identifiers from each payload: `BILL_OF_LADING`, `CONTAINER`, `INVOICE_DOC_REF`, `OTHER`. Entity resolution checks whether any of these identifiers has been seen before within the same `event_type`. A match maps the new event to the existing entity; no match creates a new one.

The `EntityIdentifier` table has a `unique(kind, value)` index, making each lookup O(1). `select_for_update()` on the matched entity row serialises the projection read-modify-write, preventing lost updates when two Celery workers process events for the same entity concurrently.

Known limitation: business identifiers can be recycled (e.g., a container number reused for a new shipment years later). This would cause a false merge. Mitigation is in the production roadmap.

---

### LLM reliability

- **Structured output** — both OpenAI (function-calling) and Anthropic (tool-use) are forced to emit a response that matches the exact `CanonicalEvent` JSON schema. No free-text parsing.
- **Self-correcting retry loop** — if the LLM output fails Pydantic validation, the error message is appended to the conversation and the model is asked to correct itself (up to `LLM_MAX_RETRIES`). The same JSON schema definition is shared between both providers.
- **Confidence gate** — if the model's self-reported confidence is below `LLM_CONFIDENCE_THRESHOLD` (default 0.6), the event is forced to `UNCLASSIFIED` rather than committing a low-confidence classification.
- **Dead-lettering** — terminal failure marks the `RawWebhookEvent` as `DEAD_LETTER` and stores the last error. The raw payload is always preserved and can be replayed manually once the underlying issue is resolved.
- **Repeatability** — `temperature=0` across both providers.

---

### Concurrency

Two Celery workers may process events for the same entity simultaneously. The `_persist` function wraps the entity load, `NormalizedEvent` insert, and projection update in `transaction.atomic()` with `select_for_update()` on the entity row, serialising writes per entity.

`acks_late=True` on the Celery task means the message is not acknowledged until the function returns successfully. A worker crash causes safe redelivery — the task is idempotent because the Layer-2 constraint and the projection fold are both idempotent operations.

---

## Data model

```
Vendor                   ← registered webhook source
  slug (unique)          ← used in URL path; ingest returns 404 without registration

RawWebhookEvent          ← immutable raw payload store
  vendor, idempotency_key (unique together)  ← Layer-1 dedup
  idempotency_key = SHA-256(sorted JSON)
  raw_payload (JSON)
  status: RECEIVED | PROCESSING | PROCESSED | DEAD_LETTER

Entity                   ← one logical shipment or invoice lifecycle
  entity_type: SHIPMENT | INVOICE
  current_state          ← projection; recomputed from event log on each new event
  attributes (JSON)      ← denormalized carrier/port/amount fields

EntityIdentifier         ← business identifier index
  kind: BILL_OF_LADING | CONTAINER | INVOICE_DOC_REF | OTHER
  value (unique per kind) ← O(1) entity resolution

NormalizedEvent          ← post-LLM normalized record; append-only log
  entity, canonical_state, event_at (unique together)  ← Layer-2 dedup
  extracted (JSON)       ← full CanonicalEvent for audit/replay
  is_anomalous           ← flagged when transition is illegal in the state machine
```

Note: `RawWebhookEvent.vendor` is a denormalized string (the registered slug), not a foreign key. This means the raw event store is independent of the vendor registry — raw events can be replayed even if vendor records are later renamed or deleted.

---

## Trade-offs

Every item below is a deliberate scoping decision for the time constraint, not an oversight. The architecture was designed so each gap can be filled without structural changes.

| Area | Decision made | What production needs | Why accepted |
|------|---------------|-----------------------|--------------|
| Queue durability | Redis (at-most-once if Redis crashes mid-task) | Kafka/SQS — queue is the durability boundary | Raw payload persisted before enqueue narrows the loss window; Redis is operationally simple |
| Webhook authentication | None — open endpoints | Per-vendor HMAC signature + replay-window check | Implemented as middleware on the ingest view; no structural change needed |
| Ingest authorization | None | API key per vendor | Same — add at middleware layer |
| Rate limiting | None | Per-vendor token bucket | No structural change required |
| Database in dev | SQLite | PostgreSQL | SQLite's WAL locking differs from PG under concurrent writes; not load-tested |
| Distributed tracing | None | OpenTelemetry spans across ingest → worker → LLM | Adds operational visibility; no business logic changes |
| Entity merge tooling | None | Ops queue for false-merge review + split API | Current identifier matching is conservative; false merge risk is low for distinct entity types |
| LLM cost | One classify+normalize call per event | Two-stage: cheap classifier first, normalizer only for classified events | Simplest correct implementation; cost profile acceptable at low volume |
| Infrastructure DLQ | App-level dead-letter only | Broker-level DLQ for infrastructure failures | App-level dead-letter covers all LLM failures; broker failure is rare in managed infra |
| Schema versioning | None | Versioned `CanonicalEvent` with migration path | Event sourcing design means raw payloads can always be replayed against a new normalizer |

---

## Production roadmap

**1. Durable queue (Kafka or SQS)**
Redis can lose messages if it crashes between the `RPUSH` and the worker's `BRPOP`. Kafka makes the queue itself the durability boundary and enables consumer-group replay for backfill and reprocessing. This is the highest-priority pre-production change.

**2. Celery periodic sweep**
A Celery beat task that periodically retries `RECEIVED`-status events catches cases where the broker was temporarily unavailable at enqueue time — a safety net that requires no changes to the task itself.

**3. Webhook signature verification**
Per-vendor HMAC (`X-Webhook-Signature` header) with a configurable replay window prevents spoofed payloads and replay attacks. Implemented as middleware on the ingest view; the vendor registry already provides the per-vendor secret storage point.

**4. API key authentication**
Vendor registration and ingest endpoints must require authentication before any public exposure. Django REST Framework token auth or a lightweight API key middleware layer — no structural changes to the views.

**5. Rate limiting and backpressure**
Per-vendor token-bucket rate limiter at the ingest layer prevents a single noisy vendor from overwhelming the worker pool. Queue-depth monitoring feeds Celery worker autoscaling (KEDA on Kubernetes).

**6. OpenTelemetry tracing**
Without trace context propagated from the ingest request through the Celery task to the LLM call, debugging production latency spikes or dead-letter surges is very difficult. OpenTelemetry instrumentation is additive and does not change business logic.

**7. Entity merge/split tooling**
An ops queue that flags anomalous transitions (already stored as `is_anomalous=True`) plus a merge/split API handles false merges from recycled business identifiers. The event-sourcing model makes this correct: a split replays the event log through the updated identifier mapping.

**8. LLM cost optimisation**
Two-stage pipeline: a cheap, fast model for classification only, then a full normalizer call only for `SHIPMENT` and `INVOICE` events. For high-volume vendors with stable schemas, deterministic parsers replace the LLM entirely (LLM as fallback). Semantic caching avoids re-calling the LLM for identical payloads that slipped through Layer-1 dedup.

**9. CanonicalEvent schema versioning**
As the canonical state machine evolves, the ability to replay the immutable `raw_payload` log against a new normalizer is the payoff of the event-sourcing design. A `schema_version` field on `NormalizedEvent` and a `reprocess` management command are the minimum additions needed.

**10. PostgreSQL + connection pooling**
Development runs on SQLite. Production needs PostgreSQL, and at any meaningful request concurrency, PgBouncer in transaction-pooling mode in front of PG is table stakes.

**11. Kubernetes with independent scaling**
The ingestion plane and processing plane scale independently. Ingestion is I/O-bound (one DB write + one Redis publish); processing is LLM-bound (10–30 requests per second ceiling per API key). KEDA autoscaling on Celery queue depth keeps costs proportional to load.

**12. Observability (Prometheus + Grafana)**
Minimum metric set: ingest request rate and p99 latency, Celery queue depth per vendor priority, worker throughput, LLM p50/p99 latency, LLM error rate, dead-letter rate per vendor, anomalous transition rate. Without these, on-call response to a dead-letter surge is blind.
