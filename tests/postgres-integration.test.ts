import { join } from "node:path";
import pg from "pg";
import { describe, expect, it } from "vitest";
import { PostgresOutboxRelay } from "../src/mesh/postgres-relay.js";

const dbUrl = process.env.TEST_DATABASE_URL;

describe.skipIf(!dbUrl)("PostgresOutboxRelay live integration (RLS + SKIP LOCKED)", () => {
  it("isolates tenants via FORCE RLS and claims disjoint batches across concurrent workers", async () => {
    const adminPool = new pg.Pool({ connectionString: dbUrl });
    const relayAdmin = new PostgresOutboxRelay(adminPool, 8);
    await relayAdmin.applyMigration(join(process.cwd(), "migrations", "001_cdc_mesh.sql"));

    await adminPool.query(`
      DO $$
      BEGIN
        IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'cdc_app') THEN
          CREATE ROLE cdc_app LOGIN PASSWORD 'cdc_app_pw' NOBYPASSRLS;
        END IF;
      END $$;
      GRANT USAGE ON SCHEMA public TO cdc_app;
      GRANT SELECT, INSERT, UPDATE, DELETE ON cdc_outbox, cdc_inbox_dedup, cdc_dlq, cdc_consumer_offsets TO cdc_app;
      GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO cdc_app;
      TRUNCATE cdc_outbox, cdc_inbox_dedup, cdc_dlq, cdc_consumer_offsets RESTART IDENTITY;
    `);

    const appUrl = new URL(dbUrl!);
    appUrl.username = "cdc_app";
    appUrl.password = "cdc_app_pw";
    const appPool = new pg.Pool({ connectionString: appUrl.toString() });
    const relay = new PostgresOutboxRelay(appPool, 8);

    try {
      for (let i = 1; i <= 10; i++) {
        await relay.enqueueForTenant("tenant-a", `a-${i}`, "orders", 1, `ord-${i}`, { i });
      }
      await relay.enqueueForTenant("tenant-b", "b-1", "orders", 1, "ord-b", { secret: true });

      // Cross-tenant RLS assertion: tenant-b MUST see only its own 1 row, never tenant-a's 10 rows.
      const seenByB = await relay.withTenant("tenant-b", async (c) => {
        const res = await c.query<{ event_id: string }>("SELECT event_id FROM cdc_outbox");
        return res.rows.map((r) => r.event_id);
      });
      expect(seenByB).toEqual(["b-1"]);

      // Concurrent SKIP LOCKED claim: 2 workers claiming 5 each must receive disjoint event IDs.
      const [batch1, batch2] = await Promise.all([
        relay.claimBatch("tenant-a", 5),
        relay.claimBatch("tenant-a", 5),
      ]);
      const ids1 = batch1.map((r) => r.event_id);
      const ids2 = batch2.map((r) => r.event_id);
      expect(ids1.length + ids2.length).toBe(10);
      expect(new Set([...ids1, ...ids2]).size).toBe(10);

      // Idempotent inbox deduplication.
      const firstCommit = await relay.commitDelivered("tenant-a", "sink-1", ids1[0], batch1[0].seq_id);
      const dupCommit = await relay.commitDelivered("tenant-a", "sink-1", ids1[0], batch1[0].seq_id);
      expect(firstCommit).toBe(true);
      expect(dupCommit).toBe(false);
    } finally {
      await appPool.end();
      await adminPool.end();
    }
  });
});
