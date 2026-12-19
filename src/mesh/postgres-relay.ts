import { readFile } from "node:fs/promises";
import type { Pool, PoolClient } from "pg";
import { partitionForKey } from "./partitioner.js";

export interface PgOutboxRow {
  seq_id: string;
  event_id: string;
  tenant_id: string;
  topic: string;
  schema_ver: number;
  partition_key: string;
  partition_id: number;
  payload: Record<string, unknown>;
  attempts: number;
}

/**
 * Production PostgreSQL 16 CDC outbox relay using `FOR UPDATE SKIP LOCKED`
 * and tenant-scoped `FORCE ROW LEVEL SECURITY`.
 */
export class PostgresOutboxRelay {
  constructor(
    private readonly pool: Pool,
    private readonly partitionCount = 8,
  ) {}

  async applyMigration(sqlFilePath: string): Promise<void> {
    const ddl = await readFile(sqlFilePath, "utf8");
    await this.pool.query(ddl);
  }

  async withTenant<T>(tenantId: string, fn: (client: PoolClient) => Promise<T>): Promise<T> {
    const client = await this.pool.connect();
    try {
      await client.query("BEGIN");
      await client.query("SELECT set_config('app.tenant_id', $1, true)", [tenantId]);
      const result = await fn(client);
      await client.query("COMMIT");
      return result;
    } catch (err) {
      await client.query("ROLLBACK");
      throw err;
    } finally {
      client.release();
    }
  }

  async enqueueForTenant(
    tenantId: string,
    eventId: string,
    topic: string,
    schemaVer: number,
    partitionKey: string,
    payload: Record<string, unknown>,
  ): Promise<void> {
    const partitionId = partitionForKey(partitionKey, this.partitionCount);
    await this.withTenant(tenantId, async (client) => {
      await client.query(
        `INSERT INTO cdc_outbox (event_id, tenant_id, topic, schema_ver, partition_key, partition_id, payload)
         VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb)
         ON CONFLICT (event_id) DO NOTHING`,
        [eventId, tenantId, topic, schemaVer, partitionKey, partitionId, JSON.stringify(payload)],
      );
    });
  }

  /**
   * Atomically claims a disjoint batch of pending events across concurrent relay workers
   * using PostgreSQL `FOR UPDATE SKIP LOCKED`.
   */
  async claimBatch(tenantId: string, limit = 10): Promise<PgOutboxRow[]> {
    return this.withTenant(tenantId, async (client) => {
      const res = await client.query<PgOutboxRow>(
        `WITH next_rows AS (
           SELECT seq_id
           FROM cdc_outbox
           WHERE status IN ('pending', 'retrying') AND available_at <= NOW()
           ORDER BY partition_id ASC, seq_id ASC
           LIMIT $1
           FOR UPDATE SKIP LOCKED
         )
         UPDATE cdc_outbox o
         SET status = 'processing', attempts = o.attempts + 1
         FROM next_rows n
         WHERE o.seq_id = n.seq_id
         RETURNING o.seq_id, o.event_id, o.tenant_id, o.topic, o.schema_ver, o.partition_key, o.partition_id, o.payload, o.attempts`,
        [limit],
      );
      return res.rows;
    });
  }

  /**
   * Commits delivery with exactly-once inbox deduplication. Returns true only on first delivery.
   */
  async commitDelivered(tenantId: string, consumerGroup: string, eventId: string, seqId: string): Promise<boolean> {
    return this.withTenant(tenantId, async (client) => {
      const dedup = await client.query(
        `INSERT INTO cdc_inbox_dedup (consumer_group, event_id, tenant_id)
         VALUES ($1, $2, $3)
         ON CONFLICT (consumer_group, event_id) DO NOTHING
         RETURNING event_id`,
        [consumerGroup, eventId, tenantId],
      );
      await client.query(
        `UPDATE cdc_outbox SET status = 'published', published_at = NOW() WHERE seq_id = $1`,
        [seqId],
      );
      return (dedup.rowCount ?? 0) > 0;
    });
  }
}
