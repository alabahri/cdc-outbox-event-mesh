import { describe, expect, it } from "vitest";
import {
  SchemaCompatibilityError,
  SchemaRegistry,
  SchemaValidationError,
} from "../src/registry/schema-registry.js";

describe("SchemaRegistry", () => {
  it("allows backward-compatible optional field additions and validates payloads", () => {
    const reg = new SchemaRegistry();
    reg.setCompatibility("orders.created", "BACKWARD");
    const v1 = reg.register({
      topic: "orders.created",
      fields: {
        orderId: { type: "string", required: true },
        amountCents: { type: "number", required: true },
      },
    });
    expect(v1.version).toBe(1);

    const v2 = reg.register({
      topic: "orders.created",
      fields: {
        orderId: { type: "string", required: true },
        amountCents: { type: "number", required: true },
        currency: { type: "string", required: false },
      },
    });
    expect(v2.version).toBe(2);
    expect(() =>
      reg.validate("orders.created", 2, { orderId: "o-1", amountCents: 2500 }),
    ).not.toThrow();
    expect(() =>
      reg.validate("orders.created", 2, { orderId: "o-1", amountCents: "bad" }),
    ).toThrow(SchemaValidationError);
  });

  it("rejects breaking schema evolution (type change, removed required, new required without default)", () => {
    const reg = new SchemaRegistry();
    reg.setCompatibility("billing.invoice", "FULL");
    reg.register({
      topic: "billing.invoice",
      fields: {
        invoiceId: { type: "string", required: true },
        total: { type: "number", required: true },
      },
    });

    expect(() =>
      reg.register({
        topic: "billing.invoice",
        fields: {
          invoiceId: { type: "string", required: true },
          total: { type: "string", required: true },
        },
      }),
    ).toThrow(SchemaCompatibilityError);

    expect(() =>
      reg.register({
        topic: "billing.invoice",
        fields: {
          invoiceId: { type: "string", required: true },
        },
      }),
    ).toThrow(SchemaCompatibilityError);

    expect(() =>
      reg.register({
        topic: "billing.invoice",
        fields: {
          invoiceId: { type: "string", required: true },
          total: { type: "number", required: true },
          taxRegion: { type: "string", required: true },
        },
      }),
    ).toThrow(SchemaCompatibilityError);
  });
});
