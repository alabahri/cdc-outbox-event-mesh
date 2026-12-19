import http from "node:http";
import { z } from "zod";
import { EventMeshBroker } from "./mesh/broker.js";
import { SqliteEventMeshStore } from "./mesh/sqlite-store.js";
import {
  type CompatibilityMode,
  SchemaCompatibilityError,
  SchemaRegistry,
  SchemaValidationError,
} from "./registry/schema-registry.js";

const registerSchemaBody = z.object({
  topic: z.string().min(1),
  compatibility: z.enum(["BACKWARD", "FORWARD", "FULL", "NONE"]).optional(),
  fields: z.record(
    z.object({
      type: z.enum(["string", "number", "boolean", "object", "array"]),
      required: z.boolean().optional(),
      hasDefault: z.boolean().optional(),
    }),
  ),
});

const publishEventBody = z.object({
  eventId: z.string().min(1),
  tenantId: z.string().min(1),
  topic: z.string().min(1),
  schemaVer: z.number().int().positive().optional(),
  partitionKey: z.string().min(1),
  payload: z.record(z.unknown()),
});

export function createControlPlaneServer(broker: EventMeshBroker): http.Server {
  return http.createServer(async (req, res) => {
    const url = new URL(req.url ?? "/", "http://127.0.0.1");
    const sendJson = (status: number, body: unknown) => {
      res.writeHead(status, { "Content-Type": "application/json" });
      res.end(JSON.stringify(body));
    };

    try {
      if (req.method === "GET" && url.pathname === "/healthz") {
        return sendJson(200, { status: "ok" });
      }
      if (req.method === "GET" && url.pathname === "/metrics") {
        res.writeHead(200, { "Content-Type": "text/plain; version=0.0.4; charset=utf-8" });
        res.end(broker.renderPrometheus());
        return;
      }
      if (req.method === "POST" && url.pathname === "/v1/schemas") {
        const raw = await readJson(req);
        const parsed = registerSchemaBody.parse(raw);
        if (parsed.compatibility) {
          broker.registry.setCompatibility(parsed.topic, parsed.compatibility as CompatibilityMode);
        }
        const registered = broker.registry.register({ topic: parsed.topic, fields: parsed.fields });
        return sendJson(201, registered);
      }
      if (req.method === "POST" && url.pathname === "/v1/events") {
        const raw = await readJson(req);
        const parsed = publishEventBody.parse(raw);
        const result = broker.publish(parsed);
        return sendJson(result.duplicate ? 200 : 201, result);
      }
      const lagMatch = url.pathname.match(/^\/v1\/groups\/([^/]+)\/lag$/);
      if (req.method === "GET" && lagMatch) {
        return sendJson(200, broker.store.getGroupLag(decodeURIComponent(lagMatch[1])));
      }
      const replayMatch = url.pathname.match(/^\/v1\/dlq\/([^/]+)\/replay$/);
      if (req.method === "POST" && replayMatch) {
        const ok = broker.replayDlq(decodeURIComponent(replayMatch[1]));
        return sendJson(ok ? 200 : 404, { replayed: ok });
      }
      if (req.method === "GET" && url.pathname === "/v1/dlq") {
        return sendJson(200, { entries: broker.store.listDlq() });
      }
      sendJson(404, { error: "not found" });
    } catch (err) {
      if (err instanceof SchemaCompatibilityError) {
        return sendJson(409, { error: err.message, reasons: err.reasons });
      }
      if (err instanceof SchemaValidationError) {
        return sendJson(422, { error: err.message, errors: err.errors });
      }
      if (err instanceof z.ZodError) {
        return sendJson(400, { error: "invalid request", issues: err.issues });
      }
      sendJson(500, { error: err instanceof Error ? err.message : "internal error" });
    }
  });
}

async function readJson(req: http.IncomingMessage): Promise<unknown> {
  const chunks: Buffer[] = [];
  for await (const chunk of req) {
    chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
  }
  return JSON.parse(Buffer.concat(chunks).toString("utf8") || "{}");
}

export function bootstrapDefaultServer(dbPath = ":memory:"): http.Server {
  const store = new SqliteEventMeshStore(dbPath, 8);
  const registry = new SchemaRegistry();
  const broker = new EventMeshBroker(store, registry);
  return createControlPlaneServer(broker);
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const port = Number(process.env.PORT ?? 8082);
  const srv = bootstrapDefaultServer(process.env.SQLITE_PATH ?? "./cdc-mesh.sqlite");
  srv.listen(port, () => {
    console.log(JSON.stringify({ msg: "cdc-outbox-event-mesh listening", port }));
  });
}
