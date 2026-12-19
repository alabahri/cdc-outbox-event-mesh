import { performance } from "node:perf_hooks";
import { EventMeshBroker } from "../src/mesh/broker.js";
import { SqliteEventMeshStore } from "../src/mesh/sqlite-store.js";
import { SchemaRegistry } from "../src/registry/schema-registry.js";

async function main() {
  const store = new SqliteEventMeshStore(":memory:", 16);
  const registry = new SchemaRegistry();
  registry.register({
    topic: "orders.updated",
    fields: {
      orderId: { type: "string", required: true },
      status: { type: "string", required: true },
      totalCents: { type: "number", required: true },
    },
  });
  const broker = new EventMeshBroker(store, registry);

  const count = 2000;
  const pubStart = performance.now();
  for (let i = 0; i < count; i++) {
    broker.publish({
      eventId: `bench-${i}`,
      tenantId: `tenant-${i % 4}`,
      topic: "orders.updated",
      partitionKey: `order-${i % 32}`,
      payload: { orderId: `order-${i}`, status: "paid", totalCents: 4999 + i },
    });
  }
  const pubMs = performance.now() - pubStart;

  const dispStart = performance.now();
  let remaining = count;
  while (remaining > 0) {
    const res = await broker.dispatchAll("bench-cg", () => {}, { batchPerPartition: 100 });
    if (res.delivered === 0) break;
    remaining -= res.delivered;
  }
  const dispMs = performance.now() - dispStart;
  const totalMs = pubMs + dispMs;

  console.log(
    `events=${count} publish_rate=${((count / pubMs) * 1000).toFixed(1)}/sec dispatch_rate=${((count / dispMs) * 1000).toFixed(1)}/sec e2e_rate=${((count / totalMs) * 1000).toFixed(1)}/sec total_ms=${totalMs.toFixed(1)}`,
  );
  store.close();
}

main();
