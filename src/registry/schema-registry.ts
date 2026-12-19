export type FieldType = "string" | "number" | "boolean" | "object" | "array";

export type CompatibilityMode = "BACKWARD" | "FORWARD" | "FULL" | "NONE";

export interface FieldSpec {
  type: FieldType;
  required?: boolean;
  hasDefault?: boolean;
}

export interface EventSchemaSpec {
  topic: string;
  version: number;
  fields: Record<string, FieldSpec>;
}

export class SchemaCompatibilityError extends Error {
  constructor(
    message: string,
    public readonly reasons: string[],
  ) {
    super(message);
    this.name = "SchemaCompatibilityError";
  }
}

export class SchemaValidationError extends Error {
  constructor(
    message: string,
    public readonly errors: string[],
  ) {
    super(message);
    this.name = "SchemaValidationError";
  }
}

function checkType(value: unknown, expected: FieldType): boolean {
  if (expected === "array") return Array.isArray(value);
  if (expected === "object") return value !== null && typeof value === "object" && !Array.isArray(value);
  return typeof value === expected;
}

/**
 * Checks whether evolving from `prev` to `next` obeys the configured compatibility mode.
 * - BACKWARD: new consumers can read old events (no new required fields without defaults, no type changes).
 * - FORWARD: old consumers can read new events (no removed required fields, no type changes).
 * - FULL: both BACKWARD and FORWARD hold.
 */
export function checkCompatibility(
  prev: EventSchemaSpec,
  next: EventSchemaSpec,
  mode: CompatibilityMode,
): string[] {
  if (mode === "NONE") return [];
  const reasons: string[] = [];

  for (const [name, pSpec] of Object.entries(prev.fields)) {
    const nSpec = next.fields[name];
    if (!nSpec) {
      if ((mode === "FORWARD" || mode === "FULL") && pSpec.required) {
        reasons.push(`Removed required field "${name}" breaks ${mode} compatibility`);
      }
      if ((mode === "BACKWARD" || mode === "FULL") && pSpec.required) {
        reasons.push(`Removed required field "${name}" breaks ${mode} compatibility`);
      }
      continue;
    }
    if (pSpec.type !== nSpec.type) {
      reasons.push(`Field "${name}" type changed from "${pSpec.type}" to "${nSpec.type}"`);
    }
  }

  for (const [name, nSpec] of Object.entries(next.fields)) {
    if (!prev.fields[name] && nSpec.required && !nSpec.hasDefault) {
      if (mode === "BACKWARD" || mode === "FULL") {
        reasons.push(`Added required field "${name}" without default breaks ${mode} compatibility`);
      }
    }
  }

  return Array.from(new Set(reasons));
}

export class SchemaRegistry {
  private readonly schemas = new Map<string, EventSchemaSpec[]>();
  private readonly modes = new Map<string, CompatibilityMode>();

  setCompatibility(topic: string, mode: CompatibilityMode): void {
    this.modes.set(topic, mode);
  }

  register(spec: Omit<EventSchemaSpec, "version"> & { version?: number }): EventSchemaSpec {
    const history = this.schemas.get(spec.topic) ?? [];
    const mode = this.modes.get(spec.topic) ?? "BACKWARD";
    const version = spec.version ?? history.length + 1;
    const candidate: EventSchemaSpec = {
      topic: spec.topic,
      version,
      fields: spec.fields,
    };

    if (history.length > 0) {
      const latest = history[history.length - 1];
      if (version <= latest.version) {
        throw new SchemaCompatibilityError(
          `Version ${version} must exceed latest version ${latest.version} for topic "${spec.topic}"`,
          ["Non-monotonic schema version"],
        );
      }
      const reasons = checkCompatibility(latest, candidate, mode);
      if (reasons.length > 0) {
        throw new SchemaCompatibilityError(
          `Schema evolution rejected for "${spec.topic}" v${version} (${mode})`,
          reasons,
        );
      }
    }

    history.push(candidate);
    this.schemas.set(spec.topic, history);
    return candidate;
  }

  getLatest(topic: string): EventSchemaSpec | undefined {
    const history = this.schemas.get(topic);
    return history ? history[history.length - 1] : undefined;
  }

  getVersion(topic: string, version: number): EventSchemaSpec | undefined {
    return this.schemas.get(topic)?.find((s) => s.version === version);
  }

  validate(topic: string, version: number, payload: Record<string, unknown>): void {
    const schema = this.getVersion(topic, version);
    if (!schema) {
      throw new SchemaValidationError(`Unknown schema ${topic}@v${version}`, [
        `Schema version ${version} is not registered for topic "${topic}"`,
      ]);
    }
    const errors: string[] = [];
    for (const [field, spec] of Object.entries(schema.fields)) {
      const val = payload[field];
      if (val === undefined || val === null) {
        if (spec.required && !spec.hasDefault) {
          errors.push(`Missing required field "${field}"`);
        }
        continue;
      }
      if (!checkType(val, spec.type)) {
        errors.push(`Field "${field}" expected type "${spec.type}"`);
      }
    }
    if (errors.length > 0) {
      throw new SchemaValidationError(`Payload failed validation for ${topic}@v${version}`, errors);
    }
  }
}
