# ADR-001: Schema Compatibility Gates & Idempotent Inbox Deduplication

- **Status:** Accepted
- **Date:** 2026-12-19

## Context
Dual-writes (commit to PostgreSQL, then publish to Kafka/HTTP) lose events whenever a process crashes between the two calls. Even with a transactional outbox, relays provide **at-least-once** delivery—meaning downstream consumers will receive duplicates after network timeouts or worker restarts. Meanwhile, breaking payload schema changes crash downstream consumers silently in production.

## Decision
1. **Transactional Outbox + `FOR UPDATE SKIP LOCKED`:** Domain state and outbox events commit in a single ACID transaction. Multiple concurrent relay workers claim disjoint batches with zero blocking contention.
2. **Enforced `FORCE ROW LEVEL SECURITY`:** Tenant isolation lives inside PostgreSQL itself (`current_setting('app.tenant_id', true)`), applying even to table owners.
3. **Versioned Schema Compatibility Gate:** `SchemaRegistry` rejects breaking evolutions (`type` change, removed required field, new required field without default) at registration time before bad events can ever enter the outbox.
4. **Idempotent Inbox Deduplication:** Every consumer group commits `(consumer_group, event_id)` inside the same transaction as its offset update, converting at-least-once transport into **effectively-once** processing.

## Consequences
- **Pros:** Zero lost events, zero duplicate side effects, parallel across partitions while strictly ordered per aggregate key, and poison-pill isolation via exponential backoff + DLQ replay.
- **Cons:** Higher write amplification (extra inbox insert per event) and offset bookkeeping overhead compared to fire-and-forget pub/sub.
