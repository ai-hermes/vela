/**
 * Multi-agent topology and neutral `AgentIdentity` mapping for the OpenAI Agents adapter.
 *
 * The adapter exposes a small, fixed in-submission handoff graph so `features.handoff` and
 * `features.agentIdentity` are measured behaviour rather than roadmap:
 *
 *   vela (primary) ──transfer_to_research──▶ research ──transfer_to_reviewer──▶ reviewer
 *
 * All agents share the conversation's tools; the SDK emits `RunHandoffCallItem` /
 * `RunHandoffOutputItem` for each transfer, which the adapter records as `kind:"handoff"` tool
 * records with `agent` identity and a `parentCallId` chain (`docs/runtime-protocol-v2.md` §5).
 *
 * `instructionsSummary` is a bounded summary (≤512 chars), never the full instructions text.
 */

import type { AgentIdentity } from "../../protocol.js";

export const AGENT_INSTRUCTIONS_SUMMARY_MAX_CHARS = 512;
export const ROOT_AGENT_NAME = "vela";

export const RESEARCH_INSTRUCTIONS =
  "You are the research agent in a multi-agent Vela workspace. Investigate the question assigned " +
  "by the previous agent using the available read, write, edit, and bash tools. Gather concrete " +
  "evidence from files, run focused commands, and keep notes concise. Do not modify unrelated " +
  "files, do not expose secrets, and do not claim work you did not verify. When your investigation " +
  "is complete, either answer the user directly or transfer control to the reviewer agent with " +
  "transfer_to_reviewer for a final check. Always keep the user's original goal in mind and report " +
  "uncertainty explicitly rather than guessing.";
export const RESEARCH_INSTRUCTIONS_SUMMARY =
  "Research specialist: investigates the assigned question with workspace tools and reports verified findings.";

export const REVIEWER_INSTRUCTIONS =
  "You are the reviewer agent in a multi-agent Vela workspace. Review the work produced by the " +
  "research agent against the user's original request. Use the available tools to inspect changed " +
  "files or run verification commands when needed, focusing on correctness, completeness, and " +
  "safety. Do not rewrite unrelated code, do not ignore failed checks, and do not approve work you " +
  "could not verify. When the review is complete, provide a clear final answer that states what " +
  "was checked, what passed, and any remaining risks or follow-up items.";
export const REVIEWER_INSTRUCTIONS_SUMMARY =
  "Review specialist: verifies the research agent's result and reports findings, checks, and residual risks.";

export interface AgentSpec {
  name: string;
  instructions: string;
  /** Curated, bounded display summary (never the full instructions). */
  summary: string;
  /** Target agent names this agent may hand off to. */
  handoffs: string[];
}

export interface AgentTopology {
  rootName: string;
  agents: AgentSpec[];
}

/** Normalize whitespace and bound text to at most `maxChars` Unicode code points. */
export function summarizeInstructions(
  instructions: string,
  maxChars: number = AGENT_INSTRUCTIONS_SUMMARY_MAX_CHARS,
): string {
  const normalized = instructions.replace(/\s+/g, " ").trim();
  if (normalized === "") return "";
  const chars = [...normalized];
  if (chars.length <= maxChars) return normalized;
  if (maxChars <= 1) return chars.slice(0, Math.max(0, maxChars)).join("");
  return `${chars.slice(0, maxChars - 1).join("")}…`;
}

/**
 * Build the agent topology for one run. Default (decision M) is a single root agent using the
 * tenant-configured instructions, with no injected agents/handoffs. The fixed demo graph
 * `vela -> research -> reviewer` is only created when the explicit handoff demo switch is on.
 */
export function agentTopologyFor(rootInstructions: string, handoffDemo = false): AgentTopology {
  const normalizedRoot = rootInstructions.replace(/\s+/g, " ").trim();
  const rootSummaryBase = summarizeInstructions(normalizedRoot);
  // Keep the summary distinct from the full instructions even when the configured text is short.
  const rootSummary = rootSummaryBase === ""
    ? ""
    : summarizeInstructions(`Primary agent: ${normalizedRoot}`);
  const root: AgentSpec = {
    name: ROOT_AGENT_NAME,
    instructions: rootInstructions,
    summary: rootSummary,
    handoffs: handoffDemo ? ["research"] : [],
  };
  if (!handoffDemo) {
    return { rootName: ROOT_AGENT_NAME, agents: [root] };
  }
  return {
    rootName: ROOT_AGENT_NAME,
    agents: [
      root,
      {
        name: "research",
        instructions: RESEARCH_INSTRUCTIONS,
        summary: summarizeInstructions(RESEARCH_INSTRUCTIONS_SUMMARY),
        handoffs: ["reviewer"],
      },
      {
        name: "reviewer",
        instructions: REVIEWER_INSTRUCTIONS,
        summary: summarizeInstructions(REVIEWER_INSTRUCTIONS_SUMMARY),
        handoffs: [],
      },
    ],
  };
}

/** Derive each agent's neutral identity (`id`/`name` = framework agent name, decision E). */
export function agentIdentitiesFor(topology: AgentTopology): Map<string, AgentIdentity> {
  const sources = new Map<string, string>();
  for (const spec of topology.agents) {
    for (const target of spec.handoffs) {
      if (!sources.has(target)) sources.set(target, spec.name);
    }
  }
  const identities = new Map<string, AgentIdentity>();
  for (const spec of topology.agents) {
    const isRoot = spec.name === topology.rootName;
    identities.set(spec.name, {
      id: spec.name,
      name: spec.name,
      handoffFrom: isRoot ? null : sources.get(spec.name) ?? null,
      instructionsSummary: summarizeInstructions(spec.summary),
    });
  }
  return identities;
}
