import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { EventMeshBroker } from "../src/mesh/broker.js";
import { SqliteEventMeshStore } from "../src/mesh/sqlite-store.js";
import { SchemaRegistry } from "../src/registry/schema-registry.js";
import { createControlPlaneServer } from "../src/server.js";

const tempDirs: string[] = [];
afterEach(() => {
  while (tempDirs.length > 0) {
    rmSync(tempDirs.pop()!, { recursive: true, force: true });
  }
});

function setup(dbPath = ":memory:") {
  const store = new SqliteEventMeshStore(dbPath, 8);
  const registry = new SchemaRegistry();
  registry.register({
    topic: "wallet.debited",
    fields: {
      accountId: { type: "string", required: true },
      seq: { type: "number", required: true },
      amount: { type: "number", required: true },
    },
  });
  const broker = new EventMeshBroker(store, registry);
  return { store, registry, broker };
}

describe("EventMeshBroker", () => {
  it("preserves strict per-partition ordering and deduplicates redeliveries exactly once", async () => {
    const { store, broker } = setup();
    try {
      for (let seq = 1; seq <= 10; seq++) {
        broker.publish({
          eventId: `evt-${seq}`,
          tenantId: "acme",
          topic: "wallet.debited",
          partitionKey: "acct-42",
          payload: { accountId: "acct-42", seq, amount: 100 },
        });
      }
      // Duplicate publish is idempotent and ignored.
      const dup = broker.publish({
        eventId: "evt-5",
        tenantId: "acme",
        topic: "wallet.debited",
        partitionKey: "acct-42",
        payload: { accountId: "acct-42", seq: 5, amount: 100 },
      });
      expect(dup.duplicate).toBe(true);

      const seen: number[] = [];
      const res = await broker.dispatchAll("ledger-sink", (ev) => {
        seen.push(Number(ev.payload.seq));
      });
      expect(res.delivered).toBe(10);
      expect(seen).toEqual([1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);

      // Simulate re-enqueued duplicate delivery attempt against same consumer group.
      expect(store.hasProcessed("ledger-sink", "evt-5")).toBe(true);
    } finally {
      store.close();
    }
  });

  it("isolates poison-pill events into DLQ after backoff retries and replays cleanly", async () => {
    const { store, broker } = setup();
    const t0 = 1_000_000;
    try {
      broker.publish({
        eventId: "poison-1",
        tenantId: "acme",
        topic: "wallet.debited",
        partitionKey: "acct-bad",
        payload: { accountId: "acct-bad", seq: 1, amount: -999 },
        nowMs: t0,
      });
      broker.publish({
        eventId: "healthy-1",
        tenantId: "acme",
        topic: "wallet.debited",
        partitionKey: "acct-good-123",
        payload: { accountId: "acct-good-123", seq: 1, amount: 50 },
        nowMs: t0,
      });

      let allowPoison = false;
      const delivered: string[] = [];
      const handler = (ev: { eventId: string }) => {
        if (ev.eventId === "poison-1" && !allowPoison) {
          throw new Error("downstream validation rejected negative amount");
        }
        delivered.push(ev.eventId);
      };

      const r1 = await broker.dispatchAll("cg", handler, { maxAttempts: 2, baseBackoffMs: 100, nowMs: t0 });
      expect(r1.retried).toBe(1);
      expect(store.listDlq()).toHaveLength(0);

      // Second failure after backoff promotes to DLQ.
      const r2 = await broker.dispatchAll("cg", handler, { maxAttempts: 2, baseBackoffMs: 100, nowMs: t0 + 200 });
      expect(r2.dlq).toBe(1);
      expect(store.listDlq()).toHaveLength(1);
      expect(store.listDlq()[0].eventId).toBe("poison-1");

      // Fix bug, replay from DLQ, confirm delivery.
      allowPoison = true;
      expect(broker.replayDlq("poison-1", t0 + 300)).toBe(true);
      const r3 = await broker.dispatchAll("cg", handler, { maxAttempts: 2, nowMs: t0 + 300 });
      expect(r3.delivered).toBe(1);
      expect(delivered).toContain("poison-1");
      expect(delivered).toContain("healthy-1");
    } finally {
      store.close();
    }
  });

  it("persists state durably across SQLite WAL close and reopen", async () => {
    const dir = mkdtempSync(join(tmpdir(), "cdc-wal-"));
    tempDirs.push(dir);
    const dbFile = join(dir, "mesh.sqlite");

    const s1 = setup(dbFile);
    s1.broker.publish({
      eventId: "durable-1",
      tenantId: "t1",
      topic: "wallet.debited",
      partitionKey: "a1",
      payload: { accountId: "a1", seq: 1, amount: 42 },
    });
    s1.store.close();

    const s2 = setup(dbFile);
    const out: string[] = [];
    const r = await s2.broker.dispatchAll("cg", (ev) => {
      out.push(ev.eventId);
    });
    expect(r.delivered).toBe(1);
    expect(out).toEqual(["durable-1"]);
    s2.store.close();
  });

  it("serves control-plane schema, publish, lag, and Prometheus endpoints", async () => {
    const { store, broker } = setup();
    const srv = createControlPlaneServer(broker);
    await new Promise<void>((resolve) => srv.listen(0, "127.0.0.1", resolve));
    const addr = srv.address() as { port: number };
    const base = `http://127.0.0.1:${addr.port}`;
    try {
      const pub = await fetch(`${base}/v1/events`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          eventId: "http-1",
          tenantId: "acme",
          topic: "wallet.debited",
          partitionKey: "acct-1",
          payload: { accountId: "acct-1", seq: 1, amount: 25 },
        }),
      });
      expect(pub.status).toBe(201);

      const lag = await (await fetch(`${base}/v1/groups/cg/lag`)).json();
      expect((lag as { totalPending: number }).totalPending).toBe(1);

      const metrics = await (await fetch(`${base}/metrics`)).text();
      expect(metrics).toContain("cdc_events_published_total 1");
    } finally {
      await new Promise<void>((resolve) => srv.close(() => resolve()));
      store.close();
    }
  });
});
