import { SchemaRegistry } from "../registry/schema-registry.js";
import { type OutboxEvent, type PublishInput, SqliteEventMeshStore } from "./sqlite-store.js";

export interface BrokerMetrics {
  publishedTotal: number;
  duplicatePublishTotal: number;
  deliveredTotal: number;
  dedupSkippedTotal: number;
  retriedTotal: number;
  dlqTotal: number;
  replayedTotal: number;
}

export type EventHandler = (event: OutboxEvent) => Promise<void> | void;

export interface DispatchOptions {
  maxAttempts?: number;
  baseBackoffMs?: number;
  batchPerPartition?: number;
  nowMs?: number;
}

/**
 * Partition-ordered consumer-group dispatcher enforcing schema validation on publish,
 * strict per-partition ordering, parallel delivery across distinct partitions,
 * idempotent inbox deduplication, exponential backoff retries, and poison-pill DLQ isolation.
 */
export class EventMeshBroker {
  private readonly metrics: BrokerMetrics = {
    publishedTotal: 0,
    duplicatePublishTotal: 0,
    deliveredTotal: 0,
    dedupSkippedTotal: 0,
    retriedTotal: 0,
    dlqTotal: 0,
    replayedTotal: 0,
  };

  constructor(
    public readonly store: SqliteEventMeshStore,
    public readonly registry: SchemaRegistry,
  ) {}

  publish(input: Omit<PublishInput, "schemaVer"> & { schemaVer?: number }): {
    event: OutboxEvent;
    duplicate: boolean;
  } {
    const schemaVer = input.schemaVer ?? this.registry.getLatest(input.topic)?.version ?? 0;
    this.registry.validate(input.topic, schemaVer, input.payload);

    const res = this.store.enqueue({ ...input, schemaVer });
    if (res.duplicate) {
      this.metrics.duplicatePublishTotal++;
    } else {
      this.metrics.publishedTotal++;
    }
    return res;
  }

  async dispatchAll(
    consumerGroup: string,
    handler: EventHandler,
    opts: DispatchOptions = {},
  ): Promise<{ delivered: number; retried: number; dlq: number; skippedDuplicates: number }> {
    const maxAttempts = opts.maxAttempts ?? 3;
    const baseBackoffMs = opts.baseBackoffMs ?? 100;
    const batchPerPartition = opts.batchPerPartition ?? 50;
    const nowMs = opts.nowMs ?? Date.now();

    let delivered = 0;
    let retried = 0;
    let dlq = 0;
    let skippedDuplicates = 0;

    // Distinct partitions dispatch concurrently; events INSIDE a partition execute strictly sequentially.
    const tasks: Promise<void>[] = [];
    for (let p = 0; p < this.store.partitionCount; p++) {
      const events = this.store.pollPartition(p, batchPerPartition, nowMs);
      if (events.length === 0) continue;

      tasks.push(
        (async () => {
          for (const event of events) {
            if (this.store.hasProcessed(consumerGroup, event.eventId)) {
              this.store.markDelivered(consumerGroup, event, nowMs);
              skippedDuplicates++;
              this.metrics.dedupSkippedTotal++;
              continue;
            }
            try {
              await handler(event);
              const first = this.store.markDelivered(consumerGroup, event, nowMs);
              if (first) {
                delivered++;
                this.metrics.deliveredTotal++;
              } else {
                skippedDuplicates++;
                this.metrics.dedupSkippedTotal++;
              }
            } catch (err) {
              const reason = err instanceof Error ? err.message : String(err);
              const outcome = this.store.markRetryOrDlq(event, reason, maxAttempts, baseBackoffMs, nowMs);
              if (outcome === "dlq") {
                dlq++;
                this.metrics.dlqTotal++;
              } else {
                retried++;
                this.metrics.retriedTotal++;
              }
              // Preserve partition ordering on failure by halting further events in this partition only.
              break;
            }
          }
        })(),
      );
    }

    await Promise.all(tasks);
    return { delivered, retried, dlq, skippedDuplicates };
  }

  replayDlq(eventId: string, nowMs = Date.now()): boolean {
    const ok = this.store.replayDlqEvent(eventId, nowMs);
    if (ok) {
      this.metrics.replayedTotal++;
    }
    return ok;
  }

  getMetrics(): BrokerMetrics {
    return { ...this.metrics };
  }

  renderPrometheus(): string {
    const m = this.metrics;
    return [
      "# HELP cdc_events_published_total Total schema-validated events persisted to outbox.",
      "# TYPE cdc_events_published_total counter",
      `cdc_events_published_total ${m.publishedTotal}`,
      "# HELP cdc_events_delivered_total Total events delivered exactly once.",
      "# TYPE cdc_events_delivered_total counter",
      `cdc_events_delivered_total ${m.deliveredTotal}`,
      "# HELP cdc_events_dedup_skipped_total Duplicate deliveries skipped by inbox table.",
      "# TYPE cdc_events_dedup_skipped_total counter",
      `cdc_events_dedup_skipped_total ${m.dedupSkippedTotal}`,
      "# HELP cdc_events_retried_total Transient failures scheduled with exponential backoff.",
      "# TYPE cdc_events_retried_total counter",
      `cdc_events_retried_total ${m.retriedTotal}`,
      "# HELP cdc_events_dlq_total Poison-pill events quarantined to DLQ.",
      "# TYPE cdc_events_dlq_total counter",
      `cdc_events_dlq_total ${m.dlqTotal}`,
      "# HELP cdc_dlq_replayed_total Events replayed from DLQ.",
      "# TYPE cdc_dlq_replayed_total counter",
      `cdc_dlq_replayed_total ${m.replayedTotal}`,
    ].join("\n") + "\n";
  }
}
