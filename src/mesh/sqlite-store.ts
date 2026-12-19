import { DatabaseSync } from "node:sqlite";
import { partitionForKey } from "./partitioner.js";

export type OutboxStatus = "pending" | "published" | "retrying" | "dlq";

export interface OutboxEvent {
  seqId: number;
  eventId: string;
  tenantId: string;
  topic: string;
  schemaVer: number;
  partitionKey: string;
  partitionId: number;
  payload: Record<string, unknown>;
  status: OutboxStatus;
  attempts: number;
  availableAtMs: number;
  lastError: string | null;
  createdAtMs: number;
}

export interface DlqEntry {
  eventId: string;
  tenantId: string;
  topic: string;
  schemaVer: number;
  partitionKey: string;
  partitionId: number;
  payload: Record<string, unknown>;
  attempts: number;
  errorReason: string;
  replayedCount: number;
  failedAtMs: number;
}

export interface PublishInput {
  eventId: string;
  tenantId: string;
  topic: string;
  schemaVer: number;
  partitionKey: string;
  payload: Record<string, unknown>;
  nowMs?: number;
}

/**
 * Durable Node 24 `node:sqlite` WAL outbox, consumer offset tracker,
 * idempotent inbox deduplicator, and Dead-Letter Queue (DLQ) store.
 */
export class SqliteEventMeshStore {
  private readonly db: DatabaseSync;

  constructor(
    dbPath: string,
    public readonly partitionCount = 8,
  ) {
    this.db = new DatabaseSync(dbPath);
    this.db.exec(`
      PRAGMA journal_mode = WAL;
      PRAGMA synchronous = NORMAL;
      CREATE TABLE IF NOT EXISTS cdc_outbox (
        seq_id        INTEGER PRIMARY KEY AUTOINCREMENT,
        event_id      TEXT NOT NULL UNIQUE,
        tenant_id     TEXT NOT NULL,
        topic         TEXT NOT NULL,
        schema_ver    INTEGER NOT NULL,
        partition_key TEXT NOT NULL,
        partition_id  INTEGER NOT NULL,
        payload_json  TEXT NOT NULL,
        status        TEXT NOT NULL DEFAULT 'pending',
        attempts      INTEGER NOT NULL DEFAULT 0,
        available_at  INTEGER NOT NULL,
        last_error    TEXT,
        created_at    INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_outbox_poll
        ON cdc_outbox (partition_id, seq_id) WHERE status IN ('pending', 'retrying');

      CREATE TABLE IF NOT EXISTS cdc_consumer_offsets (
        consumer_group TEXT NOT NULL,
        partition_id   INTEGER NOT NULL,
        last_seq_id    INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (consumer_group, partition_id)
      );

      CREATE TABLE IF NOT EXISTS cdc_inbox_dedup (
        consumer_group TEXT NOT NULL,
        event_id       TEXT NOT NULL,
        processed_at   INTEGER NOT NULL,
        PRIMARY KEY (consumer_group, event_id)
      );

      CREATE TABLE IF NOT EXISTS cdc_dlq (
        event_id       TEXT PRIMARY KEY,
        tenant_id      TEXT NOT NULL,
        topic          TEXT NOT NULL,
        schema_ver     INTEGER NOT NULL,
        partition_key  TEXT NOT NULL,
        partition_id   INTEGER NOT NULL,
        payload_json   TEXT NOT NULL,
        attempts       INTEGER NOT NULL,
        error_reason   TEXT NOT NULL,
        replayed_count INTEGER NOT NULL DEFAULT 0,
        failed_at      INTEGER NOT NULL
      );
    `);
  }

  enqueue(input: PublishInput): { event: OutboxEvent; duplicate: boolean } {
    const now = input.nowMs ?? Date.now();
    const partitionId = partitionForKey(input.partitionKey, this.partitionCount);
    const existing = this.db
      .prepare("SELECT * FROM cdc_outbox WHERE event_id = ?")
      .get(input.eventId) as Record<string, unknown> | undefined;
    if (existing) {
      return { event: this.mapOutbox(existing), duplicate: true };
    }

    const res = this.db
      .prepare(
        `INSERT INTO cdc_outbox
         (event_id, tenant_id, topic, schema_ver, partition_key, partition_id, payload_json, status, attempts, available_at, created_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, 'pending', 0, ?, ?)`,
      )
      .run(
        input.eventId,
        input.tenantId,
        input.topic,
        input.schemaVer,
        input.partitionKey,
        partitionId,
        JSON.stringify(input.payload),
        now,
        now,
      );

    return {
      duplicate: false,
      event: {
        seqId: Number(res.lastInsertRowid),
        eventId: input.eventId,
        tenantId: input.tenantId,
        topic: input.topic,
        schemaVer: input.schemaVer,
        partitionKey: input.partitionKey,
        partitionId,
        payload: input.payload,
        status: "pending",
        attempts: 0,
        availableAtMs: now,
        lastError: null,
        createdAtMs: now,
      },
    };
  }

  pollPartition(partitionId: number, limit = 50, nowMs = Date.now()): OutboxEvent[] {
    const rows = this.db
      .prepare(
        `SELECT * FROM cdc_outbox
         WHERE partition_id = ? AND status IN ('pending', 'retrying') AND available_at <= ?
         ORDER BY seq_id ASC LIMIT ?`,
      )
      .all(partitionId, nowMs, limit) as Record<string, unknown>[];
    return rows.map((r) => this.mapOutbox(r));
  }

  hasProcessed(consumerGroup: string, eventId: string): boolean {
    const row = this.db
      .prepare("SELECT 1 FROM cdc_inbox_dedup WHERE consumer_group = ? AND event_id = ?")
      .get(consumerGroup, eventId);
    return row !== undefined;
  }

  markDelivered(consumerGroup: string, event: OutboxEvent, nowMs = Date.now()): boolean {
    this.db.exec("BEGIN IMMEDIATE");
    try {
      const exists = this.db
        .prepare("SELECT 1 FROM cdc_inbox_dedup WHERE consumer_group = ? AND event_id = ?")
        .get(consumerGroup, event.eventId);
      let firstTime = false;
      if (!exists) {
        this.db
          .prepare("INSERT INTO cdc_inbox_dedup (consumer_group, event_id, processed_at) VALUES (?, ?, ?)")
          .run(consumerGroup, event.eventId, nowMs);
        firstTime = true;
      }
      this.db.prepare("UPDATE cdc_outbox SET status = 'published', last_error = NULL WHERE seq_id = ?").run(event.seqId);
      this.db
        .prepare(
          `INSERT INTO cdc_consumer_offsets (consumer_group, partition_id, last_seq_id)
           VALUES (?, ?, ?)
           ON CONFLICT(consumer_group, partition_id)
           DO UPDATE SET last_seq_id = MAX(last_seq_id, excluded.last_seq_id)`,
        )
        .run(consumerGroup, event.partitionId, event.seqId);
      this.db.exec("COMMIT");
      return firstTime;
    } catch (err) {
      this.db.exec("ROLLBACK");
      throw err;
    }
  }

  markRetryOrDlq(event: OutboxEvent, errorReason: string, maxAttempts: number, baseBackoffMs: number, nowMs = Date.now()): OutboxStatus {
    const nextAttempts = event.attempts + 1;
    this.db.exec("BEGIN IMMEDIATE");
    try {
      if (nextAttempts >= maxAttempts) {
        this.db
          .prepare("UPDATE cdc_outbox SET status = 'dlq', attempts = ?, last_error = ? WHERE seq_id = ?")
          .run(nextAttempts, errorReason, event.seqId);
        this.db
          .prepare(
            `INSERT INTO cdc_dlq
             (event_id, tenant_id, topic, schema_ver, partition_key, partition_id, payload_json, attempts, error_reason, replayed_count, failed_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?)
             ON CONFLICT(event_id) DO UPDATE SET
               attempts = excluded.attempts,
               error_reason = excluded.error_reason,
               failed_at = excluded.failed_at`,
          )
          .run(
            event.eventId,
            event.tenantId,
            event.topic,
            event.schemaVer,
            event.partitionKey,
            event.partitionId,
            JSON.stringify(event.payload),
            nextAttempts,
            errorReason,
            nowMs,
          );
        this.db.exec("COMMIT");
        return "dlq";
      }

      const delayMs = baseBackoffMs * Math.pow(2, nextAttempts - 1);
      this.db
        .prepare(
          "UPDATE cdc_outbox SET status = 'retrying', attempts = ?, available_at = ?, last_error = ? WHERE seq_id = ?",
        )
        .run(nextAttempts, nowMs + delayMs, errorReason, event.seqId);
      this.db.exec("COMMIT");
      return "retrying";
    } catch (err) {
      this.db.exec("ROLLBACK");
      throw err;
    }
  }

  listDlq(limit = 100): DlqEntry[] {
    const rows = this.db
      .prepare("SELECT * FROM cdc_dlq ORDER BY failed_at DESC LIMIT ?")
      .all(limit) as Record<string, unknown>[];
    return rows.map((r) => ({
      eventId: String(r.event_id),
      tenantId: String(r.tenant_id),
      topic: String(r.topic),
      schemaVer: Number(r.schema_ver),
      partitionKey: String(r.partition_key),
      partitionId: Number(r.partition_id),
      payload: JSON.parse(String(r.payload_json)) as Record<string, unknown>,
      attempts: Number(r.attempts),
      errorReason: String(r.error_reason),
      replayedCount: Number(r.replayed_count),
      failedAtMs: Number(r.failed_at),
    }));
  }

  replayDlqEvent(eventId: string, nowMs = Date.now()): boolean {
    this.db.exec("BEGIN IMMEDIATE");
    try {
      const row = this.db.prepare("SELECT * FROM cdc_dlq WHERE event_id = ?").get(eventId) as
        | Record<string, unknown>
        | undefined;
      if (!row) {
        this.db.exec("ROLLBACK");
        return false;
      }
      this.db
        .prepare(
          "UPDATE cdc_outbox SET status = 'pending', attempts = 0, available_at = ?, last_error = NULL WHERE event_id = ?",
        )
        .run(nowMs, eventId);
      this.db
        .prepare("UPDATE cdc_dlq SET replayed_count = replayed_count + 1 WHERE event_id = ?")
        .run(eventId);
      this.db.exec("COMMIT");
      return true;
    } catch (err) {
      this.db.exec("ROLLBACK");
      throw err;
    }
  }

  getGroupLag(consumerGroup: string): { totalPending: number; dlqCount: number; partitions: Record<number, number> } {
    const pendingRow = this.db
      .prepare("SELECT COUNT(*) as c FROM cdc_outbox WHERE status IN ('pending', 'retrying')")
      .get() as { c: number };
    const dlqRow = this.db
      .prepare("SELECT COUNT(*) as c FROM cdc_outbox WHERE status = 'dlq'")
      .get() as { c: number };
    const offsets = this.db
      .prepare("SELECT partition_id, last_seq_id FROM cdc_consumer_offsets WHERE consumer_group = ?")
      .all(consumerGroup) as { partition_id: number; last_seq_id: number }[];
    const partitions: Record<number, number> = {};
    for (const o of offsets) {
      partitions[o.partition_id] = o.last_seq_id;
    }
    return {
      totalPending: Number(pendingRow.c),
      dlqCount: Number(dlqRow.c),
      partitions,
    };
  }

  close(): void {
    this.db.close();
  }

  private mapOutbox(r: Record<string, unknown>): OutboxEvent {
    return {
      seqId: Number(r.seq_id),
      eventId: String(r.event_id),
      tenantId: String(r.tenant_id),
      topic: String(r.topic),
      schemaVer: Number(r.schema_ver),
      partitionKey: String(r.partition_key),
      partitionId: Number(r.partition_id),
      payload: JSON.parse(String(r.payload_json)) as Record<string, unknown>,
      status: String(r.status) as OutboxStatus,
      attempts: Number(r.attempts),
      availableAtMs: Number(r.available_at),
      lastError: r.last_error === null ? null : String(r.last_error),
      createdAtMs: Number(r.created_at),
    };
  }
}
