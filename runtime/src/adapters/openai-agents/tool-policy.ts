import { isPlainObject } from "./pending.js";

const segment = "[A-Za-z0-9][A-Za-z0-9_-]*";
const server = "[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?";
const exactName = new RegExp(`^(?:${segment}|mcp:${server}/${segment})$`);
const wildcard = new RegExp(`^mcp:${server}/\\*$`);
const providerName = /^[A-Za-z0-9][A-Za-z0-9_]{0,63}$/;

export type ToolPolicySnapshot = { invalid: true } | {
  allow?: string[];
  deny?: string[];
  approval?: string[];
  environmentApproval: string[];
};

export interface ToolIdentity {
  name: string;
  /** The server label and normalized tool segment supplied by the MCP registration. */
  mcp?: { server: string; segment: string };
}

function policyObject(value: unknown, limit: number): Record<string, unknown> {
  if (value === undefined) return {};
  if (!isPlainObject(value) || Buffer.byteLength(JSON.stringify(value)) > limit) throw new Error();
  return value;
}

function selectors(value: unknown, allowWildcard = false): string[] | undefined {
  if (value === undefined) return undefined;
  if (!Array.isArray(value) || value.length > 64 || new Set(value).size !== value.length ||
    value.some((name) => typeof name !== "string" || name.length > 128 ||
      !(exactName.test(name) || (allowWildcard && wildcard.test(name))))) throw new Error();
  return value;
}

export function pinToolPolicy(bytes: string, environmentApproval: readonly string[]): ToolPolicySnapshot {
  try {
    const { toolConfig, approvalConfig } = JSON.parse(Buffer.from(bytes, "base64").toString("utf8"));
    const tools = policyObject(toolConfig, 16 * 1024);
    const allow = selectors(tools.allow, true);
    const deny = selectors(tools.deny, true);
    if (allow?.some((name) => deny?.includes(name))) throw new Error();
    const approval = selectors(policyObject(approvalConfig, 8 * 1024).tools);
    return { allow, deny, approval, environmentApproval: [...environmentApproval] };
  } catch {
    return { invalid: true };
  }
}

export function canonicalName({ name, mcp }: ToolIdentity): string {
  return mcp === undefined ? name : `mcp:${mcp.server}/${mcp.segment}`;
}

export function validToolIdentity(identity: ToolIdentity): boolean {
  const { name } = identity;
  const canonical = canonicalName(identity);
  return providerName.test(name) && canonical.length <= 128 && exactName.test(canonical);
}

export function toolDecision(policy: ToolPolicySnapshot, identity: ToolIdentity): "allow" | "deny" | "approve" {
  if ("invalid" in policy) return "deny";
  const { name, mcp } = identity;
  const canonical = canonicalName(identity);
  const matches = (list?: string[]) => list?.some((selector) =>
    selector === name || selector === canonical || (mcp !== undefined && selector === `mcp:${mcp.server}/*`));
  if (matches(policy.deny) || (policy.allow !== undefined && !matches(policy.allow))) return "deny";
  return matches(policy.approval) || policy.environmentApproval.includes(name) ? "approve" : "allow";
}
