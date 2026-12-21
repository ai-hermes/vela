import assert from "node:assert/strict";
import { test } from "node:test";
import type { Tool } from "@earendil-works/pi-ai";
import { declarationsEqual, toToolDeclaration } from "@earendil-works/pi-ai/utils/transcript";
import { createDeterministicRegistry } from "../src/deterministic.js";
import {
  canonicalizeExtensionToolSchemas,
  canonicalizeJsonSchema,
  canonicalizeToolParameters,
} from "../src/tool-schema.js";
import { createProductionRegistry } from "../src/tools.js";

/** PostgreSQL JSONB's object key order: UTF-8 byte length, then bytewise. */
function compareJsonbKeys(a: string, b: string): number {
  const ab = Buffer.from(a, "utf8");
  const bb = Buffer.from(b, "utf8");
  if (ab.length !== bb.length) return ab.length - bb.length;
  return Buffer.compare(ab, bb);
}

/** Independently simulate a JSONB write/read round-trip, reordering every object's keys. */
function jsonbRoundTrip<T>(value: T): T {
  if (Array.isArray(value)) return value.map((item) => jsonbRoundTrip(item)) as T;
  if (typeof value !== "object" || value === null) return value;
  const out: Record<string, unknown> = {};
  for (const key of Object.keys(value).sort(compareJsonbKeys)) {
    out[key] = jsonbRoundTrip((value as Record<string, unknown>)[key]);
  }
  return out as T;
}

/** Recursively assert that every plain-object key list is in canonical JSONB order. */
function assertCanonicalSchema(value: unknown, path: string): void {
  if (Array.isArray(value)) {
    value.forEach((item, index) => assertCanonicalSchema(item, `${path}[${index}]`));
    return;
  }
  if (typeof value !== "object" || value === null) return;
  const keys = Object.keys(value);
  assert.deepEqual(keys, [...keys].sort(compareJsonbKeys), `${path} keys are not canonical`);
  for (const key of keys) {
    assertCanonicalSchema((value as Record<string, unknown>)[key], `${path}.${key}`);
  }
}

test("canonicalizeJsonSchema sorts nested object keys and preserves arrays, keywords and values", () => {
  const input = {
    type: "object",
    properties: {
      zeta: { type: "string", description: "z" },
      alpha: {
        type: "array",
        items: { anyOf: [{ type: "number", minimum: 1 }, { type: "null" }] },
      },
      mid: {
        type: "object",
        properties: { b: { type: "boolean" }, a: { enum: ["c", "a", "b"] } },
        required: ["b", "a"],
        additionalProperties: false,
      },
    },
    required: ["zeta", "mid", "alpha"],
    oneOf: [
      { type: "object", properties: { second: { type: "string" }, first: { type: "string" } } },
      { type: "object", properties: { other: { type: "boolean" }, any: { type: "string" } } },
    ],
    $defs: { Thing: { type: "object", properties: { value: { type: "string" }, kind: { const: "thing" } } } },
  };
  const before = JSON.stringify(input);

  const canonical = canonicalizeJsonSchema(input);
  const canonicalJsonb = jsonbRoundTrip(canonical);

  assert.equal(JSON.stringify(input), before, "input must not be mutated");
  assertCanonicalSchema(canonical, "$");
  assert.deepEqual(canonical, canonicalJsonb, "canonical order matches JSONB order");
  assert.deepEqual(canonical, canonicalizeJsonSchema(canonical), "canonicalization is idempotent");
  assert.equal(JSON.stringify(canonical), JSON.stringify(canonicalizeJsonSchema(canonical)));

  // Array order (enum, required, oneOf, anyOf) and schema values are preserved exactly.
  assert.deepEqual(canonical.required, ["zeta", "mid", "alpha"]);
  assert.deepEqual(Object.keys(canonical.oneOf[0]!.properties), ["first", "second"]);
  assert.deepEqual(Object.keys(canonical.oneOf[1]!.properties), ["any", "other"]);
  assert.deepEqual(canonical.properties.mid.properties.a.enum, ["c", "a", "b"]);
  assert.deepEqual(canonical.properties.mid.required, ["b", "a"]);
  assert.equal(canonical.properties.mid.additionalProperties, false);
  assert.equal(canonical.$defs.Thing.properties.kind.const, "thing");
  assert.equal(canonical.properties.alpha.items.anyOf[1].type, "null");

  // JSONB orders shorter keys first; this differs from lexicographic order.
  assert.deepEqual(Object.keys(canonical), ["type", "$defs", "oneOf", "required", "properties"]);
});

test("canonicalizeToolParameters and canonicalizeExtensionToolSchemas return copies", () => {
  const tool = {
    name: "demo",
    description: "demo",
    parameters: { type: "object", properties: { b: { type: "string" }, a: { type: "string" } }, required: ["b"] },
  };
  const extension = { name: "demo-ext", tools: [tool], sections: [] };
  const canonicalExtension = canonicalizeExtensionToolSchemas(extension);
  assert.notEqual(canonicalExtension, extension);
  assert.notEqual(canonicalExtension.tools, extension.tools);
  assert.notEqual(canonicalExtension.tools[0], tool);
  assert.notEqual(canonicalExtension.tools[0]!.parameters, tool.parameters);
  assert.deepEqual(Object.keys(tool.parameters), ["type", "properties", "required"], "shared tool is untouched");
  assertCanonicalSchema(canonicalExtension.tools[0]!.parameters, "demo");
  assert.equal(canonicalizeToolParameters(tool).parameters === tool.parameters, false);
});

test("production and deterministic registry snapshot tools have canonical parameters", async () => {
  const registry = await createProductionRegistry();
  const tools = registry.snapshot().tools();
  assert.ok(tools.length > 0);
  for (const { tool } of tools) {
    assertCanonicalSchema(tool.parameters, tool.name);
    assert.deepEqual(
      canonicalizeJsonSchema(tool.parameters),
      tool.parameters,
      `${tool.name} parameters are already canonical`,
    );
  }

  const deterministic = createDeterministicRegistry(undefined, () => {});
  for (const { tool } of deterministic.snapshot().tools()) {
    assertCanonicalSchema(tool.parameters, tool.name);
  }
});

test("canonicalized declarations survive a JSONB round-trip without declaration drift", async () => {
  const registry = await createProductionRegistry();
  for (const { tool } of registry.snapshot().tools()) {
    const stored = jsonbRoundTrip(JSON.parse(JSON.stringify(toToolDeclaration(tool)))) as Tool;
    assert.equal(
      declarationsEqual(stored, tool),
      true,
      `${tool.name} drifted after JSONB round-trip: ${JSON.stringify(toToolDeclaration(stored))} !== ${JSON.stringify(toToolDeclaration(tool))}`,
    );
  }

  // Control: without canonicalization the same JSONB round-trip changes the declaration.
  const raw = {
    name: "demo",
    description: "demo",
    parameters: {
      type: "object",
      properties: { zeta: { type: "string" }, alpha: { type: "number" } },
      required: ["zeta", "alpha"],
      additionalProperties: false,
    },
  };
  const rawStored = jsonbRoundTrip(JSON.parse(JSON.stringify(toToolDeclaration(raw)))) as Tool;
  assert.equal(declarationsEqual(rawStored, raw), false);

  const canonical = canonicalizeToolParameters(raw);
  const canonicalStored = jsonbRoundTrip(JSON.parse(JSON.stringify(toToolDeclaration(canonical)))) as Tool;
  assert.equal(declarationsEqual(canonicalStored, canonical), true);
  assert.equal(
    JSON.stringify(toToolDeclaration(canonicalStored)),
    JSON.stringify(toToolDeclaration(canonical)),
  );
});
