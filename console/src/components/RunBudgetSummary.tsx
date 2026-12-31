import type { RunBudgetSnapshot } from '../api/types';
import { budgetDimensions, formatBudgetAmount } from '../lib/runBudget';

export function RunBudgetSummary({ budget }: { budget?: RunBudgetSnapshot }) {
  if (!budget) return null;
  return (
    <section aria-label="单次运行预算" className="space-y-2 rounded-md border p-4 text-sm">
      <h3 className="font-medium">单次运行预算</h3>
      <dl className="grid gap-2 sm:grid-cols-2">
        {budgetDimensions.map(({ charge, key, label }) => {
          const used = budget.charged?.[charge];
          const limit = budget.limit?.[key];
          if (used === undefined && limit === undefined) return null;
          return (
            <div key={key}>
              <dt className="text-muted-foreground">{label}</dt>
              <dd>已消耗 {formatBudgetAmount(key, used)} / 上限 {limit === undefined ? '不限' : formatBudgetAmount(key, limit)}</dd>
            </div>
          );
        })}
      </dl>
      {budget.costCoverageIncomplete && (
        <p className="text-amber-900">部分模型缺少报价，成本覆盖不全。</p>
      )}
    </section>
  );
}
