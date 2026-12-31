import assert from 'node:assert/strict';
import { after, before, test } from 'node:test';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { createServer, type ViteDevServer } from 'vite';
import type { PendingInputsPanel as PendingInputsPanelComponent } from '../src/components/PendingInputsPanel';
import type { RequestFailure as RequestFailureComponent } from '../src/components/RequestFailure';

let vite: ViteDevServer;
let PendingInputsPanel: typeof PendingInputsPanelComponent;
let RequestFailure: typeof RequestFailureComponent;

before(async () => {
  vite = await createServer({
    configFile: false,
    server: { middlewareMode: true, watch: null, hmr: false },
    optimizeDeps: { noDiscovery: true },
    ssr: { resolve: { externalConditions: ['node', 'module-sync'] } },
  });
  ({ PendingInputsPanel } = await vite.ssrLoadModule('/src/components/PendingInputsPanel.tsx'));
  ({ RequestFailure } = await vite.ssrLoadModule('/src/components/RequestFailure.tsx'));
});

after(async () => {
  await vite?.close();
});

test('ordinary requests show no budget wait or budget failure copy', () => {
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

test('budget wait shows lastRejection and disables its controls in flight', () => {
  const props = {
    pendingInputs: [{ id: 'budget-1', kind: 'budget', lastRejection: '额度已变更' }],
    decisionsEnabled: false,
    onAction: () => {},
  };
  const readOnly = renderToStaticMarkup(createElement(PendingInputsPanel, {
    ...props, decisionsEnabled: true,
  }));
  assert.match(readOnly, /预算续批/);
  assert.match(readOnly, /上次投递被拒绝：额度已变更/);
  assert.doesNotMatch(readOnly, /拒绝续批/);

  const enabled = renderToStaticMarkup(createElement(PendingInputsPanel, {
    ...props, budgetDecisionsEnabled: true,
  }));
  assert.match(enabled, /拒绝续批/);

  const submitting = renderToStaticMarkup(createElement(PendingInputsPanel, {
    ...props, budgetDecisionsEnabled: true, submittingId: 'budget-1',
  }));
  assert.match(submitting, /正在提交/);
  assert.match(submitting, /<input[^>]*disabled=""/);
  assert.match(submitting, /<button[^>]*disabled=""/);
});
