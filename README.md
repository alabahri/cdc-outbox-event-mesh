# cdc-outbox-event-mesh

[![CI](https://github.com/alabahri/cdc-outbox-event-mesh/actions/workflows/ci.yml/badge.svg)](https://github.com/alabahri/cdc-outbox-event-mesh/actions/workflows/ci.yml)
![TypeScript 5.8](https://img.shields.io/badge/TypeScript-5.8-3178C6?style=flat-square&logo=typescript&logoColor=white)
![Node.js 24](https://img.shields.io/badge/Node.js-24-339933?style=flat-square&logo=nodedotjs&logoColor=white)
![PostgreSQL 16](https://img.shields.io/badge/PostgreSQL_16-RLS_%2B_SKIP_LOCKED-4169E1?style=flat-square&logo=postgresql&logoColor=white)
![License MIT](https://img.shields.io/badge/license-MIT-blue?style=flat-square)

Schema-validated **Change-Data-Capture (CDC) & Transactional Outbox Event Mesh** written in **TypeScript / Node 24** with a **PostgreSQL 16 `FORCE ROW LEVEL SECURITY` + `FOR UPDATE SKIP LOCKED` relay**, embedded **SQLite WAL** engine (`node:sqlite`), **FNV-1a partition-ordered consumer groups**, **exactly-once idempotent inbox deduplication**, and poison-pill **DLQ + replay CLI/API**.

---

## Architecture

```mermaid
flowchart LR
    P[Producer / Domain Service] -->|POST /v1/events| API[Control-Plane HTTP API]
    API --> SR[Schema Registry: BACKWARD / FORWARD / FULL]
    SR -->|409 Incompatible / 422 Invalid| P
    SR --> PART[FNV-1a 32-bit Partitioner]
    PART --> OB[(Outbox Table: SQLite WAL / Postgres 16 RLS)]
    OB -->|FOR UPDATE SKIP LOCKED| BR[Partition-Ordered Consumer Broker]
    BR -->|Parallel Across Partitions / Sequential Within| INB[(Idempotent Inbox Dedup)]
    INB --> SUB[Downstream Consumer Group]
    BR -->|Exhausted Exponential Backoff| DLQ[(Dead-Letter Queue + Replay CLI/API)]
    API --> MET[Prometheus /metrics & Lag Inspector]
```

## Key Engineering Highlights

- **Schema Compatibility Gates:** `SchemaRegistry` enforces `BACKWARD`, `FORWARD`, and `FULL` compatibility at registration time—blocking removed required fields, primitive type changes, and new required fields without defaults before bad events ever enter the outbox.
- **Zero-Contention PostgreSQL 16 Relay:** Ships with `migrations/001_cdc_mesh.sql` using partial pending indexes (`WHERE status IN ('pending', 'retrying')`), `FOR UPDATE SKIP LOCKED` multi-worker batch claiming, and `ENABLE` + `FORCE ROW LEVEL SECURITY` bound to `current_setting('app.tenant_id', true)`.
- **Strict Ordering + Parallelism:** Distinct FNV-1a partitions dispatch concurrently while events within a single partition key execute strictly sequentially.
- **Effectively-Once Delivery:** Atomic `(consumer_group, event_id)` inbox deduplication converts at-least-once relay retries into exactly-once handler side effects.
- **Poison-Pill Isolation & Replay:** Failing events back off exponentially, isolate only their partition (healthy partitions keep draining), promote to `cdc_dlq` after `maxAttempts`, and replay cleanly via `POST /v1/dlq/:id/replay` or `src/cli/replay-dlq.ts`.

---

## Verified Benchmarks

Captured on Node.js `v24.11.1` (`2,000` schema-validated events across `16` partitions: validate + persist + partition-ordered idempotent dispatch):

```text
events=2000 publish_rate=16750.0/sec dispatch_rate=12709.2/sec e2e_rate=7226.2/sec total_ms=276.8
```

Verification: `npm run typecheck` clean, `npm run build` clean, `npm test` **6/6 passed** (plus live `postgres:16-alpine` `FORCE RLS` + concurrent `SKIP LOCKED` integration job in GitHub Actions CI).

---

## API & CLI Reference

| Endpoint / Command | Purpose |
|---|---|
| `POST /v1/schemas` | Register a versioned event schema with compatibility mode (`BACKWARD`, `FORWARD`, `FULL`, `NONE`). Returns `409` on breaking changes. |
| `POST /v1/events` | Validate payload against registered schema and enqueue idempotently into outbox (`422` on invalid payload). |
| `GET /v1/groups/:group/lag` | Inspect pending/DLQ counts and per-partition committed offsets. |
| `GET /v1/dlq` | List poison-pill events quarantined in DLQ. |
| `POST /v1/dlq/:id/replay` | Re-enqueue a DLQ event for delivery. |
| `GET /metrics` | Prometheus counters (`cdc_events_published_total`, `cdc_events_delivered_total`, `cdc_events_dedup_skipped_total`, `cdc_events_dlq_total`, `cdc_dlq_replayed_total`). |
| `npx tsx src/cli/replay-dlq.ts <eventId>` | CLI tool to list (`--list`) or replay DLQ entries. |

---

## Quickstart

```bash
npm ci
npm run typecheck
npm run build
npm test
npm run bench
```

## Design Decisions

See [ADR-001: Schema Compatibility Gates & Idempotent Inbox Deduplication](docs/ADR-001-schema-compatibility-and-idempotent-inbox.md).

## License

MIT — Copyright (c) 2026 Ala Bahri.
