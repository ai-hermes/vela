import assert from 'node:assert/strict';
import { after, before, test } from 'node:test';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { createServer, type ViteDevServer } from 'vite';
import type { PendingInputsPanel as PendingInputsPanelComponent } from '../src/components/PendingInputsPanel';
import type { RequestFailure as RequestFailureComponent } from '../src/components/RequestFailure';
import type { RunBudgetSummary as RunBudgetSummaryComponent } from '../src/components/RunBudgetSummary';
import type { RunBudgetWait } from '../src/api/types.ts';
import { budgetFields, buildBudgetApproveAction } from '../src/lib/runBudget.ts';

let vite: ViteDevServer;
let PendingInputsPanel: typeof PendingInputsPanelComponent;
let RequestFailure: typeof RequestFailureComponent;
let RunBudgetSummary: typeof RunBudgetSummaryComponent;

const budgetWait = {
  id: 'budget-1', kind: 'budget', lastRejection: '额度已变更',
  arguments: {
    dimensions: ['tokens', 'costNanoUsd'],
    limit: { maxTokens: 600, maxCostNanoUsd: 12 },
    ceiling: { maxTokens: 1000, maxCostNanoUsd: 40 },
    minimum: { maxTokens: 650, maxCostNanoUsd: 15 },
  } satisfies RunBudgetWait,
};

before(async () => {
  vite = await createServer({
    configFile: false,
    server: { middlewareMode: true, watch: null, hmr: false },
    optimizeDeps: { noDiscovery: true },
    ssr: { resolve: { externalConditions: ['node', 'module-sync'] } },
  });
  ({ PendingInputsPanel } = await vite.ssrLoadModule('/src/components/PendingInputsPanel.tsx'));
  ({ RequestFailure } = await vite.ssrLoadModule('/src/components/RequestFailure.tsx'));
  ({ RunBudgetSummary } = await vite.ssrLoadModule('/src/components/RunBudgetSummary.tsx'));
});

after(async () => {
  await vite?.close();
});

test('ordinary requests show no budget wait or budget failure copy', () => {
  assert.equal(renderToStaticMarkup(createElement(RunBudgetSummary, {})), '');
  assert.equal(renderToStaticMarkup(createElement(PendingInputsPanel, {
    pendingInputs: [], decisionsEnabled: false, onAction: () => {},
  })), '');
  const failure = renderToStaticMarkup(createElement(RequestFailure, {
    request: { status: 'failed', failure: { kind: 'unanswered', reason: 'cancelled' } },
  }));
  assert.match(failure, /cancelled/);
  assert.doesNotMatch(failure, /预算/);
});

test('terminal budget exhaustion and missing support have distinct explanations', () => {
  const exhausted = renderToStaticMarkup(createElement(RequestFailure, {
    request: { status: 'failed', failure: { kind: 'unanswered', reason: 'budget_exhausted' } },
  }));
  assert.match(exhausted, /本次运行预算已耗尽/);
  assert.match(exhausted, /budget_exhausted/);

  const unsupported = renderToStaticMarkup(createElement(RequestFailure, {
    request: { status: 'failed', failure: { kind: 'actor_failed', reason: 'budget_unsupported' } },
  }));
  assert.match(unsupported, /运行所需的预算能力或计价快照不可用/);
  assert.match(unsupported, /budget_unsupported/);
});

test('summary shows exact token and nanoUSD amounts and incomplete pricing', () => {
  const summary = renderToStaticMarkup(createElement(RunBudgetSummary, {
    budget: {
      limit: { maxTokens: 1200, maxCostNanoUsd: 25_000_010 },
      charged: { tokens: 601, costNanoUsd: 1 },
      costCoverageIncomplete: true,
    },
  }));
  assert.match(summary, /601 tokens \/ 上限 1,200 tokens/);
  assert.match(summary, /\$0\.000000001 \(1 nanoUSD\) \/ 上限 \$0\.02500001 \(25,000,010 nanoUSD\)/);
  assert.match(summary, /成本覆盖不全/);
});

test('budget wait shows lastRejection and disables its controls in flight', () => {
  const props = {
    pendingInputs: [budgetWait],
    budgetCharged: { tokens: 580 },
    decisionsEnabled: false,
    onAction: () => {},
  };
  const readOnly = renderToStaticMarkup(createElement(PendingInputsPanel, {
    ...props, decisionsEnabled: true,
  }));
  assert.match(readOnly, /预算续批/);
  assert.match(readOnly, /已消耗 580 tokens \/ 当前上限 600 tokens/);
  assert.match(readOnly, /固定上界 1,000 tokens/);
  assert.match(readOnly, /最小新上限 650 tokens（至少增加 50 tokens）/);
  assert.match(readOnly, /上次投递被拒绝：额度已变更/);
  assert.doesNotMatch(readOnly, /拒绝续批/);

  const enabled = renderToStaticMarkup(createElement(PendingInputsPanel, {
    ...props, budgetDecisionsEnabled: true,
  }));
  assert.match(enabled, /拒绝续批/);
  assert.match(enabled, /批准新上限/);

  const submitting = renderToStaticMarkup(createElement(PendingInputsPanel, {
    ...props, budgetDecisionsEnabled: true, submittingId: 'budget-1',
  }));
  assert.match(submitting, /正在提交/);
  assert.equal(submitting.match(/<input[^>]*disabled=""/g)?.length, 3);
  assert.equal(submitting.match(/<button[^>]*disabled=""/g)?.length, 2);
});

test('budget approval requires a safe absolute increase within bounds for every required dimension', () => {
  const fields = budgetFields(budgetWait.arguments);
  assert.ok(fields);
  for (const text of ['', '600', '599', '649', '1001', '650.5', '6.5e2', '9007199254740993']) {
    assert.equal(buildBudgetApproveAction(budgetWait, fields, { maxTokens: text, maxCostNanoUsd: '15' }).ok, false, text);
  }
  assert.equal(buildBudgetApproveAction(budgetWait, fields, {}).ok, false);
  assert.equal(buildBudgetApproveAction(budgetWait, fields, { maxTokens: '650' }).ok, false);
  assert.equal(buildBudgetApproveAction(budgetWait, fields, { maxTokens: '1000', maxCostNanoUsd: '40' }).ok, true);
});
