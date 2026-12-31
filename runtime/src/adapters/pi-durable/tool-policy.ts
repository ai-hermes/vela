const MAX_SELECTORS = 64;
const MAX_SELECTOR_BYTES = 128;
const segment = "[A-Za-z0-9][A-Za-z0-9_-]*";
const server = "[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?";
const exactSelector = new RegExp(`^(?:${segment}|mcp:${server}/${segment})$`);
const wildcardSelector = new RegExp(`^mcp:${server}/\\*$`);

export type ToolPolicySnapshot = {
  invalid: true;
} | {
  allow?: string[];
  deny: string[];
  approvals: string[];
  environmentApprovals: string[];
};

export interface ToolPolicyIdentity {
  /** The registered name Pi sends to the provider. */
  name: string;
  mcp?: { server: string; segment: string };
}

function object(value: unknown): Record<string, unknown> {
  if (value === undefined) return {};
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    throw new Error("Expected a tool policy object");
  }
  return value as Record<string, unknown>;
}

function selectors(value: unknown, wildcard: boolean): string[] | undefined {
  if (value === undefined) return undefined;
  if (!Array.isArray(value) || value.length > MAX_SELECTORS) {
    throw new Error("Invalid tool policy list");
  }
  const names = new Set<string>();
  for (const name of value) {
    if (typeof name !== "string" || Buffer.byteLength(name) > MAX_SELECTOR_BYTES ||
        !(exactSelector.test(name) || (wildcard && wildcardSelector.test(name))) || names.has(name)) {
      throw new Error("Invalid tool policy selector");
    }
    names.add(name);
  }
  return [...names];
}

export function snapshotToolPolicy(
  config: Record<string, unknown>,
  environmentApprovals: readonly string[],
): ToolPolicySnapshot {
  try {
    const tools = object(config.toolConfig);
    const allow = selectors(tools.allow, true);
    const deny = selectors(tools.deny, true);
    const approvals = selectors(object(config.approvalConfig).tools, false);
    if (deny?.some((name) => allow?.includes(name)) ||
        Buffer.byteLength(JSON.stringify({ allow, deny })) > 16 * 1024 ||
        Buffer.byteLength(JSON.stringify({ tools: approvals })) > 8 * 1024) {
      return { invalid: true };
    }
    return {
      ...(allow === undefined ? {} : { allow }),
      deny: deny ?? [],
      approvals: approvals ?? [],
      environmentApprovals: [...environmentApprovals],
    };
  } catch {
    return { invalid: true };
  }
}

/** Evaluate a registered tool using its identity as supplied by the registry. */
export function decideToolPolicy(
  policy: ToolPolicySnapshot,
  { name, mcp }: ToolPolicyIdentity,
): "deny" | "approval" | "allow" {
  if ("invalid" in policy) return "deny";
  const canonical = mcp && `mcp:${mcp.server}/${mcp.segment}`;
  const wildcard = mcp && `mcp:${mcp.server}/*`;
  const exact = (rules: readonly string[]) =>
    rules.includes(name) || (canonical !== undefined && rules.includes(canonical));
  const matches = (rules: readonly string[]) =>
    exact(rules) || (wildcard !== undefined && rules.includes(wildcard));
  if (matches(policy.deny) || (policy.allow !== undefined && !matches(policy.allow))) return "deny";
  if (exact(policy.approvals) || policy.environmentApprovals.includes(name)) return "approval";
  return "allow";
}
