import { defineDocFamily } from "@earendil-works/pi-durable";
import type { PricingRef } from "../../run-budget-pricing.js";
import type { RunBudgetConfig } from "../../run-budget.js";

export type StoredSubmissionPricing = PricingRef & { bytesBase64: string; runBudget?: RunBudgetConfig };

/** One snapshot per submission in the same session scope as the submission identity. */
export const SubmissionPricingDoc = defineDocFamily<StoredSubmissionPricing, StoredSubmissionPricing>({
  kind: "vela.submission-pricing",
  version: 1,
  scope: "session",
  family: true,
  initial: (snapshot) => snapshot,
  checkpointWhen: () => true,
});
