import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdir, mkdtemp, readFile, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { test, type TestContext } from "node:test";
import { loadPricingSnapshot, lookupPrice, validatePricingRef, type PricingRef } from "../src/run-budget-pricing.js";

const rates = '{"inputNanoUsdPerMillion":0,"outputNanoUsdPerMillion":9007199254740991}';
const table = (providers: string) => `{"providers":{${providers}},"schemaVersion":1}`;
const singleModel = table(`"p":{"m":${rates}}`);
const example = table('"example":{"text-v1":{"cachedInputNanoUsdPerMillion":500000000,"inputNanoUsdPerMillion":2000000000,"outputNanoUsdPerMillion":8000000000}}');
const exampleRef = {
  version: "p-1",
  digest: "sha256:6bd147a8d4851443728113e7675d934a03da88808464365dc397e8b3ac1b5293",
};

function refFor(bytes: string | Buffer): PricingRef {
  return { version: "p-2", digest: `sha256:${createHash("sha256").update(bytes).digest("hex")}` };
}

async function fixture(t: TestContext) {
  const configDir = await mkdtemp(join(tmpdir(), "vela-pricing-"));
  t.after(() => rm(configDir, { recursive: true, force: true }));
  const path = (ref: PricingRef) => join(configDir, "pricing", ref.version, `sha256-${ref.digest.slice(7)}`, "table.json");
  return {
    path,
    async write(bytes: string | Buffer, ref = refFor(bytes)) {
      await mkdir(dirname(path(ref)), { recursive: true });
      await writeFile(path(ref), bytes);
      return ref;
    },
    load: (ref: unknown) => loadPricingSnapshot(ref, { configDir }),
  };
}

test("loads the documented D5 vector with its exact bytes and digest", async (t) => {
  const mount = await fixture(t);
  assert.equal(refFor(example).digest, exampleRef.digest);
  const result = await mount.load(await mount.write(example, exampleRef));
  assert.ok(result.ok, JSON.stringify(result));
  assert.deepEqual(result.bytes, Buffer.from(example));
  assert.equal(result.table.schemaVersion, 1);
  assert.deepEqual(lookupPrice(result.table, "example", "text-v1"), {
    cachedInputNanoUsdPerMillion: 500000000,
    inputNanoUsdPerMillion: 2000000000,
    outputNanoUsdPerMillion: 8000000000,
  });
  assert.equal(lookupPrice(result.table, "Example", "text-v1"), undefined);
  assert.equal(lookupPrice(result.table, "example", "Text-v1"), undefined);
  assert.equal(lookupPrice(result.table, "constructor", "text-v1"), undefined);
  assert.equal(lookupPrice(result.table, "example", "constructor"), undefined);
});

test("uses JCS UTF-16 order for Unicode and numeric IDs and preserves exact lookup", async (t) => {
  const mount = await fixture(t);
  const cachedZero = '{"cachedInputNanoUsdPerMillion":0,"inputNanoUsdPerMillion":2,"outputNanoUsdPerMillion":3}';
  const bytes = table(`"10":{"__proto__":${rates}},"2":{"é":${cachedZero}},"😀":{"m":${rates}},"\uE000":{"m":${rates}}`);
  const result = await mount.load(await mount.write(bytes));
  assert.ok(result.ok, JSON.stringify(result));
  assert.deepEqual(lookupPrice(result.table, "10", "__proto__"), {
    inputNanoUsdPerMillion: 0, outputNanoUsdPerMillion: Number.MAX_SAFE_INTEGER, cachedInputNanoUsdPerMillion: 0,
  });
  assert.equal(lookupPrice(result.table, "2", "é")?.cachedInputNanoUsdPerMillion, 0);
  assert.equal(lookupPrice(result.table, "2", "e\u0301"), undefined);
  assert.equal(lookupPrice(result.table, "😀", "m")?.cachedInputNanoUsdPerMillion, 0);
  const fallback = table(`"p":{"m":${rates.replace('":0', '":42')}}`);
  const withoutCache = await mount.load(await mount.write(fallback));
  assert.ok(withoutCache.ok);
  assert.equal(lookupPrice(withoutCache.table, "p", "m")?.cachedInputNanoUsdPerMillion, 42);
  const empty = await mount.load(await mount.write(table("")));
  assert.ok(empty.ok);
  assert.equal(lookupPrice(empty.table, "p", "m"), undefined);
});

const ids = (count: number, value: string) =>
  Array.from({ length: count }, (_, i) => `"id${String(i).padStart(3, "0")}":${value}`).join(",");

test("accepts a canonical table at exactly 64 KiB", async (t) => {
  const mount = await fixture(t);
  const base = table(`"p":{${ids(256, rates)}}`);
  const padding = 65_536 - Buffer.byteLength(base);
  const bytes = base.replace(/"id(\d{3})":/g, (_, index) =>
    `"id${index}${"x".repeat(Math.floor(padding / 256) + Number(index < padding % 256))}":`);
  assert.equal(Buffer.byteLength(bytes), 65_536);
  assert.ok((await mount.load(await mount.write(bytes))).ok);
});

for (const [name, bytes, reason] of [
  ["invalid UTF-8", Buffer.concat([Buffer.from(singleModel), Buffer.from([0xff])]), /UTF-8/i],
  ["BOM", `\uFEFF${singleModel}`, /BOM/],
  ["trailing newline", `${singleModel}\n`, /JCS/],
  ["reordered fields", '{"schemaVersion":1,"providers":{}}', /JCS/],
  ["escaped equivalent ID", table(`"\\u0070":{"m":${rates}}`), /JCS/],
  ["duplicate key", table(`"p":{"m":${rates},"m":${rates}}`), /duplicate/],
  ["duplicate escaped key", table(`"p":{"m":${rates},"\\u006d":${rates}}`), /duplicate/],
  ["unknown root field", singleModel.replace(',"schemaVersion"', ',"extra":0,"schemaVersion"'), /unknown/],
  ["unknown price field", singleModel.replace('"outputNano', '"extra":0,"outputNano'), /unknown/],
  ["unsupported schema version", singleModel.replace('"schemaVersion":1', '"schemaVersion":2'), /schemaVersion/],
  ["missing schema version", '{"providers":{}}', /missing/],
  ["null price", table('"p":{"m":null}'), /expected/],
  ["missing required price", table('"p":{"m":{"outputNanoUsdPerMillion":1}}'), /missing/],
  ["oversized provider ID in bytes", table(`"${"é".repeat(33)}":{"m":${rates}}`), /provider ID/],
  ["oversized model ID in bytes", table(`"p":{"${"😀".repeat(65)}":${rates}}`), /model ID/],
  ["empty provider ID", table(`"":{"m":${rates}}`), /provider ID/],
  ["empty model ID", table(`"p":{"":${rates}}`), /model ID/],
  ["unpaired surrogate in ID", table(`"p":{"\\ud800":${rates}}`), /surrogate/],
  ["empty provider", table('"p":{}'), /empty pricing provider/],
  ["too many providers", table(ids(65, `{"m":${rates}}`)), /too many pricing providers/],
  ["too many models across providers", table(`"a":{${ids(256, rates)}},"b":{${ids(257, rates)}}`), /too many pricing models/],
  ["file over 64 KiB", `${singleModel}${" ".repeat(65_537 - singleModel.length)}`, /64 KiB/],
  ...["-1", "-0", "0.0", "1e0", '"0"', "01", "null", "9007199254740992"].map((token) => [
    `invalid price ${token}`, singleModel.replace('":0', `":${token}`), /integer/,
  ] as const),
] as const) {
  test(`rejects ${name} even with its own digest`, async (t) => {
    const mount = await fixture(t);
    const result = await mount.load(await mount.write(bytes));
    assert.equal(result.ok, false);
    if (!result.ok) assert.match(result.reason, reason);
  });
}

test("requires an exact version and digest path and verifies the content digest", async (t) => {
  const mount = await fixture(t);
  await mount.write(example, exampleRef);
  const wrongDigest = { ...exampleRef, digest: refFor(singleModel).digest };
  for (const ref of [{ ...exampleRef, version: "p-9" }, wrongDigest]) {
    const result = await mount.load(ref);
    assert.equal(result.ok, false);
    if (!result.ok) assert.match(result.reason, /ENOENT/);
  }
  await mount.write(example, wrongDigest);
  assert.deepEqual(await mount.load(wrongDigest), { ok: false, reason: "pricing table digest mismatch" });
  const directory = { ...exampleRef, version: "p-3" };
  await mkdir(mount.path(directory), { recursive: true });
  assert.deepEqual(await mount.load(directory), { ok: false, reason: "pricing table is not a regular file" });
});

test("follows a symlink to a regular pricing snapshot", async (t) => {
  const mount = await fixture(t);
  const target = await mount.write(example, exampleRef);
  const ref = { ...exampleRef, version: "file-link" };
  const path = mount.path(ref);
  await mkdir(dirname(path), { recursive: true });
  await symlink(mount.path(target), path);

  const result = await mount.load(ref);
  assert.ok(result.ok, JSON.stringify(result));
  assert.deepEqual(result.bytes, Buffer.from(example));
});

test("validates required wire fields before resolving a path", async (t) => {
  assert.equal(validatePricingRef(exampleRef), true);
  assert.equal(validatePricingRef({ ...exampleRef, version: "a".repeat(64) }), true);
  const mount = await fixture(t);
  for (const ref of [null, [], {}, { version: "p-1" }, { ...exampleRef, version: 1 },
    { ...exampleRef, version: "../p-1" }, { ...exampleRef, version: "p..1" },
    { ...exampleRef, version: "a".repeat(65) }, { ...exampleRef, version: "p-1\n" },
    { ...exampleRef, digest: "sha256:" + "A".repeat(64) }, { ...exampleRef, digest: exampleRef.digest + "\n" }]) {
    assert.equal(validatePricingRef(ref), false);
    assert.deepEqual(await mount.load(ref), { ok: false, reason: "invalid pricing reference" });
  }
});

test("verifies the shared Python and TypeScript pricing vectors", async (t) => {
  const vectors = JSON.parse(await readFile(
    new URL("../../tck/fixtures/run-budget-pricing/vectors.json", import.meta.url), "utf8",
  )) as {
    valid: { name: string; jcs: string; digest: string }[];
    invalid: { name: string; bytes: string; encoding?: "base64"; reason: string }[];
  };
  const mount = await fixture(t);
  for (const vector of vectors.valid) {
    await t.test(`accepts ${vector.name}`, async () => {
      const bytes = Buffer.from(vector.jcs);
      assert.equal(refFor(bytes).digest, vector.digest);
      const result = await mount.load(await mount.write(bytes, { version: "shared", digest: vector.digest }));
      assert.ok(result.ok, JSON.stringify(result));
      assert.deepEqual(result.bytes, bytes);
    });
  }
  for (const vector of vectors.invalid) {
    await t.test(`rejects ${vector.name}`, async () => {
      const bytes = Buffer.from(vector.bytes, vector.encoding ?? "utf8");
      const result = await mount.load(await mount.write(bytes));
      assert.equal(result.ok, false);
      if (!result.ok) {
        assert.ok(result.reason.toLowerCase().includes(vector.reason.toLowerCase()), result.reason);
      }
    });
  }
});
