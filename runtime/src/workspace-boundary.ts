/**
 * Conversation-workspace path boundary.
 *
 * The OpenAI Agents adapter's `read`/`write`/`edit` tools accepted arbitrary absolute paths, so an
 * agent could leave its `<workspaceRoot>/<conversationId>` directory and touch the host (for
 * example `../../../etc/passwd`, or a symlink planted inside the workspace). This module resolves a
 * requested path *including symlinks* and rejects anything that does not stay under the workspace
 * root. It is the enforcement half of the hardening; `bash` still runs an unconstrained shell and
 * can reach absolute paths, which is documented, not pretended away.
 *
 * Node-only by design: the local adapters run on Node and use the real filesystem.
 */

import { lstat, readlink } from "node:fs/promises";
import { dirname, isAbsolute, parse, relative, resolve, sep } from "node:path";

/** Raised when a tool path resolves outside the conversation workspace. */
export class WorkspaceBoundaryError extends Error {
  constructor(
    readonly target: string,
    readonly root: string,
  ) {
    super(`Path ${JSON.stringify(target)} is outside the conversation workspace`);
    this.name = "WorkspaceBoundaryError";
  }
}

/** True when `target` is `root` itself or a descendant of it. Lexical; no filesystem access. */
export function isWithinWorkspace(root: string, target: string): boolean {
  const rel = relative(resolve(root), resolve(target));
  return rel === "" || (!rel.startsWith(`..${sep}`) && rel !== ".." && !isAbsolute(rel));
}

const MAX_SYMLINK_DEPTH = 64;

/**
 * Resolve `path` the way the filesystem will, following symlinks component by component, including
 * dangling links whose target does not exist yet. Returns an absolute path. An unresolvable
 * component simply means the rest of the path is literal (the file is new), which is still
 * canonical enough for a containment check.
 */
export async function resolveRealPath(path: string, depth = 0): Promise<string> {
  if (depth > MAX_SYMLINK_DEPTH) throw new Error("Too many symbolic links while resolving the path");
  const absolute = resolve(path);
  const root = parse(absolute).root;
  const segments = absolute.slice(root.length).split(sep).filter((segment) => segment !== "");
  let current = root;
  for (let index = 0; index < segments.length; index += 1) {
    const candidate = resolve(current, segments[index]!);
    let info;
    try {
      info = await lstat(candidate);
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === "ENOENT") {
        // Nothing at or below this component exists yet; the remainder is literal.
        return resolve(candidate, ...segments.slice(index + 1));
      }
      throw error;
    }
    if (info.isSymbolicLink()) {
      const link = await readlink(candidate);
      const target = isAbsolute(link) ? link : resolve(dirname(candidate), link);
      return resolveRealPath(resolve(target, ...segments.slice(index + 1)), depth + 1);
    }
    current = candidate;
  }
  return current;
}

/**
 * Resolve `target` and assert it is within `root` after symlink resolution. Throws
 * {@link WorkspaceBoundaryError} otherwise. Returns the canonical absolute path so the caller reads
 * or writes exactly the path that was checked (no time-of-check/time-of-use gap on symlinks that
 * existed at check time).
 */
export async function assertWithinWorkspace(root: string, target: string): Promise<string> {
  const canonicalRoot = await resolveRealPath(root);
  const canonicalTarget = await resolveRealPath(target);
  if (!isWithinWorkspace(canonicalRoot, canonicalTarget)) {
    throw new WorkspaceBoundaryError(target, root);
  }
  return canonicalTarget;
}
