/**
 * Unit tests for the runtime hardening primitives shared by both adapters:
 * the shell environment allow-list, the bash timeout bounds, and the workspace path boundary.
 */

import assert from "node:assert/strict";
import { realpathSync } from "node:fs";
import { mkdir, mkdtemp, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { DEFAULT_BASH_TIMEOUT_SECONDS, MAX_BASH_TIMEOUT_SECONDS, normalizeBashTimeoutSeconds } from "../src/bash-limits.js";
import { SAFE_SHELL_ENV_KEYS, sanitizedShellEnv } from "../src/safe-env.js";
import {
  WorkspaceBoundaryError,
  assertWithinWorkspace,
  isWithinWorkspace,
  resolveRealPath,
} from "../src/workspace-boundary.js";

// ---------------------------------------------------------------------------------------------
// safe-env
// ---------------------------------------------------------------------------------------------

test("sanitizedShellEnv keeps benign system variables and drops credentials", () => {
  const secrets = {
    VELA_API_TOKEN: "token-leak",
    VELA_LLM_API_KEY: "llm-key-leak",
    VELA_DATABASE_URL: "postgres://user:pw@host/db",
    VELA_PG_CA_PEM: "-----BEGIN CERTIFICATE-----",
    VELA_PG_CA_FILE: "/etc/ca.pem",
    AWS_SECRET_ACCESS_KEY: "aws-leak",
  };
  const previous = new Map<string, string | undefined>();
  for (const [key, value] of Object.entries(secrets)) {
    previous.set(key, process.env[key]);
    process.env[key] = value;
  }
  try {
    const env = sanitizedShellEnv();
    for (const key of Object.keys(secrets)) {
      assert.equal(env[key], undefined, `${key} must not reach a child shell`);
    }
    assert.equal(typeof env.PATH, "string");
    assert.ok(env.PATH.length > 0);
    assert.equal(typeof env.HOME, "string");
    assert.deepEqual(Object.keys(env).filter((key) => key.startsWith("VELA_")), []);
  } finally {
    for (const [key, value] of previous) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
  }
});

test("sanitizedShellEnv accepts explicit non-secret extras and ignores undefined", () => {
  const env = sanitizedShellEnv({ VELA_WORKSPACE_ROOT: "/data/workspace", EXPLICIT: undefined });
  assert.equal(env.VELA_WORKSPACE_ROOT, "/data/workspace");
  assert.equal(env.EXPLICIT, undefined);
  assert.equal(env.VELA_API_TOKEN, undefined);
});

test("SAFE_SHELL_ENV_KEYS includes only the documented benign variables", () => {
  assert.deepEqual(
    SAFE_SHELL_ENV_KEYS.filter((key) => key.startsWith("VELA_")),
    [],
    "the base allow-list must not contain any VELA_* variable",
  );
  for (const key of ["PATH", "HOME", "LANG", "TZ", "TERM", "TMPDIR"]) {
    assert.ok((SAFE_SHELL_ENV_KEYS as readonly string[]).includes(key), `missing ${key}`);
  }
});

// ---------------------------------------------------------------------------------------------
// bash-limits
// ---------------------------------------------------------------------------------------------

test("normalizeBashTimeoutSeconds applies the default, clamps the cap and fixes invalid input", () => {
  assert.equal(normalizeBashTimeoutSeconds(undefined), DEFAULT_BASH_TIMEOUT_SECONDS);
  assert.equal(normalizeBashTimeoutSeconds(null), DEFAULT_BASH_TIMEOUT_SECONDS);
  assert.equal(normalizeBashTimeoutSeconds(0), DEFAULT_BASH_TIMEOUT_SECONDS);
  assert.equal(normalizeBashTimeoutSeconds(-1), DEFAULT_BASH_TIMEOUT_SECONDS);
  assert.equal(normalizeBashTimeoutSeconds(Number.NaN), DEFAULT_BASH_TIMEOUT_SECONDS);
  assert.equal(normalizeBashTimeoutSeconds(Number.POSITIVE_INFINITY), DEFAULT_BASH_TIMEOUT_SECONDS);
  assert.equal(normalizeBashTimeoutSeconds("bogus"), DEFAULT_BASH_TIMEOUT_SECONDS);
  assert.equal(normalizeBashTimeoutSeconds(5), 5);
  assert.equal(normalizeBashTimeoutSeconds(MAX_BASH_TIMEOUT_SECONDS + 1000), MAX_BASH_TIMEOUT_SECONDS);
});

// ---------------------------------------------------------------------------------------------
// workspace-boundary
// ---------------------------------------------------------------------------------------------

test("isWithinWorkspace accepts the root and descendants, rejects everything else", () => {
  assert.equal(isWithinWorkspace("/a/b", "/a/b"), true);
  assert.equal(isWithinWorkspace("/a/b", "/a/b/c/d"), true);
  assert.equal(isWithinWorkspace("/a/b", "/a/c"), false);
  assert.equal(isWithinWorkspace("/a/b", "/a"), false);
  assert.equal(isWithinWorkspace("/a/b", "/a/bc"), false, "prefix of a sibling name must not match");
  assert.equal(isWithinWorkspace("/a/b", "/"), false);
});

test("assertWithinWorkspace rejects relative escapes and absolute paths outside", async () => {
  const root = await mkdtemp(join(tmpdir(), "vela-boundary-"));
  const outside = await mkdtemp(join(tmpdir(), "vela-boundary-out-"));
  try {
    await mkdir(join(root, "nested"), { recursive: true });
    await writeFile(join(outside, "secret.txt"), "secret", "utf8");
    await writeFile(join(root, "nested", "inside.txt"), "inside", "utf8");

    assert.equal(
      await assertWithinWorkspace(join(root, "nested"), join(root, "nested", "inside.txt")),
      join(realpathSync(root), "nested", "inside.txt"),
    );
    // A not-yet-created file under the root is allowed (the caller will create it).
    assert.equal(await assertWithinWorkspace(root, join(root, "new", "file.txt")), join(realpathSync(root), "new", "file.txt"));

    await assert.rejects(
      () => assertWithinWorkspace(root, join(root, "..", "escape.txt")),
      (error: unknown) => error instanceof WorkspaceBoundaryError,
    );
    await assert.rejects(
      () => assertWithinWorkspace(join(root, "nested"), join(outside, "secret.txt")),
      (error: unknown) => error instanceof WorkspaceBoundaryError,
    );
  } finally {
    await rm(root, { recursive: true, force: true });
    await rm(outside, { recursive: true, force: true });
  }
});

test("assertWithinWorkspace resolves symlinks, including a dangling one, and rejects escape", async () => {
  const root = await mkdtemp(join(tmpdir(), "vela-boundary-link-"));
  const outside = await mkdtemp(join(tmpdir(), "vela-boundary-link-out-"));
  try {
    await writeFile(join(outside, "target.txt"), "data", "utf8");
    // A link inside the workspace that points outside it.
    await symlink(join(outside, "target.txt"), join(root, "escape-link"));
    // A dangling link whose destination does not exist yet.
    await symlink(join(outside, "not-yet.txt"), join(root, "dangling-link"));
    // A normal link that stays inside.
    await writeFile(join(root, "real.txt"), "ok", "utf8");
    await symlink(join(root, "real.txt"), join(root, "inside-link"));

    await assert.rejects(
      () => assertWithinWorkspace(root, join(root, "escape-link")),
      (error: unknown) => error instanceof WorkspaceBoundaryError,
    );
    await assert.rejects(
      () => assertWithinWorkspace(root, join(root, "dangling-link")),
      (error: unknown) => error instanceof WorkspaceBoundaryError,
    );
    assert.equal(await resolveRealPath(join(root, "inside-link")), join(realpathSync(root), "real.txt"));
  } finally {
    await rm(root, { recursive: true, force: true });
    await rm(outside, { recursive: true, force: true });
  }
});
