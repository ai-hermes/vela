import assert from 'node:assert/strict';
import test from 'node:test';
import {
  ApiError,
  createIdempotencyKey,
  getRequestCapabilities,
  setCSRFTokens,
  submitRequestInput,
} from '../src/api/client.ts';
import type {
  PendingInput,
  Request,
  SubmitRequestInputResponse,
} from '../src/api/types.ts';
import { budgetFields, buildBudgetApproveAction } from '../src/lib/runBudget.ts';
import {
  argumentsEditorText,
  boundedJsonText,
  buildClarificationMessageAction,
  buildToolApproveAction,
  buildRejectAction,
  childRequestPath,
  describeInputActionError,
  formatLastRejection,
  isApprovalsDecisionsEnabled,
  isApprovalsEnabled,
  nextIdempotencyKeyState,
  parentRequestPath,
  parseToolArgumentsEditor,
  pendingDeadlineInfo,
  pendingInputAvailableActions,
  pendingInputCardMode,
  pendingInputKindMeta,
  pendingInputActionSignature,
  pendingInputReadOnlyHint,
  shouldShowWaitingIndicator,
  submitPendingInputAction,
  toolApprovalEditorState,
  type PendingInputAction,
} from '../src/lib/pendingInputs.ts';

async function withFetchStub<T>(stub: typeof fetch, fn: () => Promise<T>): Promise<T> {
  const original = globalThis.fetch;
  globalThis.fetch = stub;
  try {
    return await fn();
  } finally {
    globalThis.fetch = original;
  }
}

function makePending(overrides: Partial<PendingInput> = {}): PendingInput {
  return {
    id: 'pi_1',
    kind: 'tool_approval',
    callId: 'call_1',
    name: 'bash',
    arguments: { command: 'ls' },
    summary: 'approval required for bash',
    deadlineAt: '2026-12-22T00:00:00Z',
    ...overrides,
  };
}

test('budget decisions post the existing input envelope to the pending target', async () => {
  const input = { id: 'budget-1', kind: 'budget' };
  const fields = budgetFields({
    dimensions: ['tokens'],
    limit: { maxTokens: 600, maxCostNanoUsd: 12 },
    ceiling: { maxTokens: 1000, maxCostNanoUsd: 12 },
    minimum: { maxTokens: 650 },
  });
  assert.ok(fields);
  const approval = buildBudgetApproveAction(input, fields, { maxTokens: '650' });
  assert.ok(approval.ok);
  const calls: unknown[] = [];
  await withFetchStub(async (url, init) => {
    assert.equal(url, '/api/v1/requests/req-1/input');
    assert.equal(init?.method, 'POST');
    calls.push(JSON.parse(String(init?.body)));
    return Response.json({ accepted: true, delivery: 'queued' }, { status: 202 });
  }, async () => {
    for (const action of [approval.action, buildRejectAction(input, '  达到成本限制  ')]) {
      const outcome = await submitPendingInputAction({
        action, keyState: null, generateKey: () => `budget-${action.kind}`,
        submit: (body) => submitRequestInput('req-1', body),
      });
      assert.equal(outcome.ok, true);
      assert.equal(outcome.queued, true);
    }
  });
  assert.deepEqual(calls, [
    { idempotencyKey: 'budget-approve', target: 'budget-1', kind: 'approve', payload: { arguments: { maxTokens: 650 } } },
    { idempotencyKey: 'budget-reject', target: 'budget-1', kind: 'reject', payload: { reason: '达到成本限制' } },
  ]);
});

test('submitRequestInput posts the strict input body with CSRF and surfaces 202 queued', async () => {
  const payload: SubmitRequestInputResponse = {
    requestId: 'req-1',
    inputId: 'wait-1',
    waitId: 'wait-1',
    accepted: true,
    delivery: 'queued',
  };
  const calls: Array<{ url: string; init: RequestInit | undefined }> = [];
  const fakeFetch: typeof fetch = async (input, init) => {
    calls.push({ url: String(input), init });
    return new Response(JSON.stringify(payload), {
      status: 202,
      headers: { 'Content-Type': 'application/json' },
    });
  };

  setCSRFTokens({ tenant: 'csrf-input' });
  try {
    const result = await withFetchStub(fakeFetch, async () => {
      const first = await submitRequestInput('req/1', {
        idempotencyKey: 'key-1',
        target: 'pi_1',
        kind: 'approve',
        payload: { arguments: { command: 'ls -la' } },
      });
      const second = await submitRequestInput('req/1', {
        idempotencyKey: 'key-2',
        kind: 'message',
        payload: { text: 'hello' },
      });
      return { first, second };
    });

    assert.deepEqual(result.first, payload);
    assert.equal(calls[0].url, '/api/v1/requests/req%2F1/input');
    assert.equal(calls[1].url, '/api/v1/requests/req%2F1/input');
    for (const call of calls) {
      assert.equal(call.init?.method, 'POST');
      assert.equal(call.init?.credentials, 'include');
      const headers = (call.init?.headers ?? {}) as Record<string, string>;
      assert.equal(headers.Authorization, undefined);
      assert.equal(headers['X-CSRF-Token'], 'csrf-input');
      assert.equal(headers.Accept, 'application/json');
      assert.equal(headers['Content-Type'], 'application/json');
    }
    assert.equal(
      calls[0].init?.body,
      JSON.stringify({
        idempotencyKey: 'key-1',
        target: 'pi_1',
        kind: 'approve',
        payload: { arguments: { command: 'ls -la' } },
      }),
    );
    assert.equal(
      calls[1].init?.body,
      JSON.stringify({
        idempotencyKey: 'key-2',
        kind: 'message',
        payload: { text: 'hello' },
      }),
    );
  } finally {
    setCSRFTokens({ tenant: null });
  }
});

test('submitRequestInput maps 400, 403, 404, 409 and 413 to ApiError messages', async () => {
  for (const [status, message] of [
    [400, 'target kind mismatch'],
    [403, 'result and error are internal input kinds'],
    [404, 'request not found'],
    [409, 'input already resolved'],
    [413, 'payload too large'],
  ] as const) {
    const fakeFetch: typeof fetch = async () =>
      new Response(JSON.stringify({ error: message }), {
        status,
        headers: { 'Content-Type': 'application/json' },
      });
    await assert.rejects(
      withFetchStub(fakeFetch, () =>
        submitRequestInput('req-1', {
          idempotencyKey: 'key-1',
          target: 'pi_1',
          kind: 'approve',
          payload: {},
        }),
      ),
      (error: unknown) => {
        assert.ok(error instanceof ApiError);
        assert.equal(error.status, status);
        assert.equal(error.message, message);
        return true;
      },
    );
  }
});

test('createIdempotencyKey generates distinct random keys', () => {
  const first = createIdempotencyKey();
  const second = createIdempotencyKey();
  assert.equal(typeof first, 'string');
  assert.ok(first.length > 0 && first.length <= 200);
  assert.notEqual(first, second);
});

test('only features.approvals === "live+decisions" enables decision actions; live/missing fail closed', async () => {
  for (const capability of [undefined, {}, { features: {} }] as const) {
    assert.equal(isApprovalsDecisionsEnabled(capability), false);
    assert.equal(isApprovalsEnabled(capability), false);
  }
  for (const approvals of [false, true, '', 'false', 'none', '0', 'live', 'LIVE', 'live+decisions '] as const) {
    assert.equal(
      isApprovalsDecisionsEnabled({ features: { approvals } }),
      false,
      `approvals=${String(approvals)} must not enable decisions`,
    );
    assert.equal(isApprovalsEnabled({ features: { approvals } }), false);
  }
  assert.equal(
    isApprovalsDecisionsEnabled({ features: { approvals: 'live+decisions' } }),
    true,
  );
  assert.equal(isApprovalsEnabled({ features: { approvals: 'live+decisions' } }), true);

  const responseFor = async (approvals: string) => {
    const fakeFetch: typeof fetch = async () =>
      new Response(
        JSON.stringify({
          capabilities: {
            protocolVersion: '2',
            harness: 'pi-durable',
            features: { cancel: 'cooperative', approvals },
          },
        }),
        { status: 200, headers: { 'Content-Type': 'application/json' } },
      );
    return withFetchStub(fakeFetch, () => getRequestCapabilities('req-1'));
  };
  assert.equal(isApprovalsDecisionsEnabled((await responseFor('live+decisions')).capabilities), true);
  assert.equal(isApprovalsDecisionsEnabled((await responseFor('live')).capabilities), false);
});

test('pending cards stay rendered read-only unless decisions capability is enabled', () => {
  assert.equal(pendingInputCardMode('tool_approval', true), 'actions');
  assert.equal(pendingInputCardMode('tool_recovery', true), 'actions');
  assert.equal(pendingInputCardMode('clarification', true), 'actions');
  assert.equal(pendingInputCardMode('subagent_call', true), 'read-only');
  assert.equal(pendingInputCardMode('event', true), 'read-only');
  assert.equal(pendingInputCardMode('custom', true), 'read-only');
  assert.equal(pendingInputCardMode('future-kind', true), 'read-only');

  // `live` or missing/failed capabilities: every kind (including actionable ones) is read-only.
  for (const kind of ['tool_approval', 'tool_recovery', 'clarification', 'subagent_call', 'event', 'custom', 'future-kind']) {
    assert.equal(pendingInputCardMode(kind, false), 'read-only', `${kind} must be read-only`);
  }

  const approvalHint = pendingInputReadOnlyHint('tool_approval', false);
  assert.match(approvalHint, /live\+decisions/);
  assert.match(approvalHint, /只读/);
  assert.match(pendingInputReadOnlyHint('tool_recovery', false), /live\+decisions/);
  assert.match(pendingInputReadOnlyHint('clarification', false), /只读/);
  assert.match(pendingInputReadOnlyHint('subagent_call', false), /子 Agent 调用/);
  assert.match(pendingInputReadOnlyHint('event', false), /事件等待/);
  assert.match(pendingInputReadOnlyHint('custom', false), /只读/);
});

test('tool approval submit label reflects valid modified arguments', () => {
  const pending = makePending();
  const originalEditor = argumentsEditorText(pending.arguments);
  const unchanged = toolApprovalEditorState(originalEditor, pending.arguments);
  assert.equal(unchanged.modified, false);
  assert.equal(unchanged.approveLabel, '批准');
  assert.equal(unchanged.modifiedHint, null);

  const reordered = toolApprovalEditorState('{ "command": "ls" }', pending.arguments);
  assert.equal(reordered.modified, false);
  assert.equal(reordered.approveLabel, '批准');

  const modified = toolApprovalEditorState('{"command":"ls -la"}', pending.arguments);
  assert.equal(modified.modified, true);
  assert.equal(modified.approveLabel, '批准并应用修改');
  assert.match(modified.modifiedHint ?? '', /修改后的参数/);

  const invalid = toolApprovalEditorState('{"command":', pending.arguments);
  assert.equal(invalid.modified, false);
  assert.equal(invalid.approveLabel, '批准');
  assert.equal(invalid.parsed.ok, false);
});

test('pendingInputAvailableActions offers actions for tool_approval, tool_recovery and clarification', () => {
  assert.deepEqual(pendingInputAvailableActions('tool_approval'), ['approve', 'reject']);
  assert.deepEqual(pendingInputAvailableActions('tool_recovery'), ['approve', 'reject']);
  assert.deepEqual(pendingInputAvailableActions('clarification'), ['message']);
  assert.deepEqual(pendingInputAvailableActions('subagent_call'), []);
  assert.deepEqual(pendingInputAvailableActions('event'), []);
  assert.deepEqual(pendingInputAvailableActions('custom'), []);
  assert.deepEqual(pendingInputAvailableActions('future-kind'), []);
  assert.deepEqual(pendingInputKindMeta('future-kind'), {
    label: 'future-kind',
    variant: 'outline',
  });
});

test('tool recovery approves with saved arguments and rejects with a reason', () => {
  const pending = makePending({ id: 'tr_call_1', kind: 'tool_recovery' });
  assert.deepEqual(pendingInputKindMeta(pending.kind), { label: '工具恢复', variant: 'warning' });
  assert.deepEqual(buildToolApproveAction(pending, '{"command":"edited"}'), {
    ok: true,
    action: { input: pending, target: 'tr_call_1', kind: 'approve', payload: {} },
  });
  assert.deepEqual(buildRejectAction(pending, '  result unknown  '), {
    input: pending, target: 'tr_call_1', kind: 'reject', payload: { reason: 'result unknown' },
  });
});

test('tool approval editor validates JSON objects and only sends modified arguments', () => {
  const pending = makePending();
  const editor = argumentsEditorText(pending.arguments);
  assert.equal(editor, JSON.stringify({ command: 'ls' }, null, 2));

  const unchanged = buildToolApproveAction(pending, editor);
  assert.ok(unchanged.ok);
  assert.deepEqual(unchanged.action.payload, {});
  assert.equal(unchanged.action.kind, 'approve');
  assert.equal(unchanged.action.target, 'pi_1');

  // Whitespace/key order changes do not count as modified arguments.
  const reordered = buildToolApproveAction(pending, '{ "command": "ls" }');
  assert.ok(reordered.ok);
  assert.deepEqual(reordered.action.payload, {});

  const changed = buildToolApproveAction(pending, '{"command":"ls -la"}');
  assert.ok(changed.ok);
  assert.deepEqual(changed.action.payload, { arguments: { command: 'ls -la' } });

  const invalid = buildToolApproveAction(pending, '{"command":');
  assert.equal(invalid.ok, false);
  if (!invalid.ok) assert.match(invalid.error, /JSON/);

  const array = buildToolApproveAction(pending, '["ls"]');
  assert.equal(array.ok, false);
  if (!array.ok) assert.match(array.error, /JSON 对象/);

  const parsed = parseToolArgumentsEditor('{}', undefined);
  assert.deepEqual(parsed, { ok: true, changed: false });
});

test('reject and clarification action builders trim optional/required fields', () => {
  const pending = makePending();
  const rejectNoReason = buildRejectAction(pending, '   ');
  assert.deepEqual(rejectNoReason.payload, {});
  assert.equal(rejectNoReason.kind, 'reject');

  const rejectReason = buildRejectAction(pending, '  unsafe command  ');
  assert.deepEqual(rejectReason.payload, { reason: 'unsafe command' });

  const clarification = makePending({ id: 'pi_2', kind: 'clarification', summary: 'Which env?' });
  const empty = buildClarificationMessageAction(clarification, '   ');
  assert.equal(empty.ok, false);

  const sent = buildClarificationMessageAction(clarification, '  staging  ');
  assert.ok(sent.ok);
  assert.deepEqual(sent.action, {
    input: clarification,
    target: 'pi_2',
    kind: 'message',
    payload: { text: 'staging' },
  });
});

test('idempotency keys are reused for retries of the same action and rotated when payload changes', () => {
  const pending = makePending();
  const actionA: PendingInputAction = {
    input: pending,
    target: pending.id,
    kind: 'approve',
    payload: { arguments: { command: 'ls' } },
  };
  const actionB: PendingInputAction = {
    input: pending,
    target: pending.id,
    kind: 'reject',
    payload: { reason: 'no' },
  };
  const signatureA = pendingInputActionSignature(actionA);
  let generated = 0;
  const generate = () => `key-${++generated}`;

  const first = nextIdempotencyKeyState(null, signatureA, generate);
  assert.equal(first.key, 'key-1');
  const retry = nextIdempotencyKeyState(first, signatureA, generate);
  assert.equal(retry.key, 'key-1');
  assert.equal(generated, 1);

  const changed = nextIdempotencyKeyState(first, pendingInputActionSignature(actionB), generate);
  assert.equal(changed.key, 'key-2');
});

test('submitPendingInputAction refreshes on success/queued and clears the idempotency key', async () => {
  const pending = makePending();
  const submitted: unknown[] = [];
  let refreshes = 0;
  const outcome = await submitPendingInputAction({
    action: {
      input: pending,
      target: pending.id,
      kind: 'approve',
      payload: {},
    },
    keyState: null,
    generateKey: () => 'queued-key',
    submit: async (body) => {
      submitted.push(body);
      return { requestId: 'req-1', inputId: 'wait-1', accepted: true, delivery: 'queued' };
    },
    refresh: () => {
      refreshes += 1;
    },
  });

  assert.equal(outcome.ok, true);
  assert.equal(outcome.queued, true);
  assert.equal(outcome.shouldRefresh, true);
  assert.equal(outcome.refreshed, true);
  assert.equal(outcome.keyState, null);
  assert.equal(refreshes, 1);
  assert.match(outcome.notice ?? '', /delivery: queued/);
  assert.deepEqual(submitted, [
    {
      idempotencyKey: 'queued-key',
      target: 'pi_1',
      kind: 'approve',
      payload: {},
    },
  ]);
});

test('submitPendingInputAction on 409 surfaces conflict and refreshes the request', async () => {
  const pending = makePending();
  let refreshes = 0;
  const outcome = await submitPendingInputAction({
    action: {
      input: pending,
      target: pending.id,
      kind: 'reject',
      payload: {},
    },
    keyState: { signature: 'same', key: 'old-key' },
    generateKey: () => 'new-key',
    submit: async () => {
      throw new ApiError(409, 'input already resolved');
    },
    refresh: () => {
      refreshes += 1;
    },
  });

  assert.equal(outcome.ok, false);
  assert.equal(outcome.conflict, true);
  assert.equal(outcome.shouldRefresh, true);
  assert.equal(outcome.refreshed, true);
  assert.equal(outcome.keyState, null);
  assert.equal(refreshes, 1);
  assert.match(outcome.error ?? '', /409/);
  assert.match(outcome.error ?? '', /input already resolved/);
  assert.match(outcome.error ?? '', /已刷新/);
});

test('submitPendingInputAction keeps the key on retryable failures and does not refresh on 400', async () => {
  const pending = makePending();
  const keys: string[] = [];
  let refreshes = 0;
  const makeOptions = (keyState: Parameters<typeof submitPendingInputAction>[0]['keyState']) => ({
    action: {
      input: pending,
      target: pending.id,
      kind: 'approve' as const,
      payload: { arguments: { command: 'ls' } },
    },
    keyState,
    generateKey: () => 'retry-key',
    submit: async (body: { idempotencyKey: string }) => {
      keys.push(body.idempotencyKey);
      throw new ApiError(503, 'actor is waking');
    },
    refresh: () => {
      refreshes += 1;
    },
  });

  const first = await submitPendingInputAction(makeOptions(null));
  assert.equal(first.ok, false);
  assert.equal(first.keyState?.key, 'retry-key');
  assert.equal(refreshes, 0);
  assert.match(first.error ?? '', /503/);

  const second = await submitPendingInputAction(makeOptions(first.keyState));
  assert.equal(second.keyState?.key, 'retry-key');
  assert.deepEqual(keys, ['retry-key', 'retry-key']);

  const invalid = await submitPendingInputAction({
    action: {
      input: pending,
      target: pending.id,
      kind: 'approve',
      payload: {},
    },
    keyState: null,
    submit: async () => {
      throw new ApiError(400, 'modified arguments are not supported');
    },
    refresh: () => {
      refreshes += 1;
    },
  });
  assert.equal(invalid.ok, false);
  assert.equal(invalid.shouldRefresh, false);
  assert.equal(refreshes, 0);
  assert.match(invalid.error ?? '', /400/);
});

test('describeInputActionError maps 403, 413, network and unknown errors', () => {
  assert.match(describeInputActionError(new ApiError(403, 'forbidden')), /403/);
  assert.match(describeInputActionError(new ApiError(413, 'too large')), /413/);
  assert.match(describeInputActionError(new ApiError(0, '无法连接控制面')), /网络错误/);
  assert.match(describeInputActionError(new Error('boom')), /boom/);
});

test('pending metadata helpers render lastRejection, deadline countdown, bounded JSON and links', () => {
  assert.equal(formatLastRejection('runtime rejected'), 'runtime rejected');
  assert.equal(
    formatLastRejection({ code: 'unsupported', message: 'argument override' }),
    'unsupported: argument override',
  );
  assert.equal(formatLastRejection({ reason: 'expired' }), 'expired');
  assert.equal(formatLastRejection(null), null);
  assert.equal(formatLastRejection('   '), null);

  const deadline = pendingDeadlineInfo(
    { deadlineAt: '2026-12-22T01:00:00Z', expiresAt: null },
    Date.parse('2026-12-22T00:00:00Z'),
  );
  assert.ok(deadline);
  assert.equal(deadline.iso, '2026-12-22T01:00:00.000Z');
  assert.equal(deadline.countdown, '剩余 1 小时');
  assert.equal(deadline.expired, false);

  const expired = pendingDeadlineInfo(
    { deadlineAt: null, expiresAt: 1_700_000_000_000 },
    1_700_000_001_000,
  );
  assert.ok(expired);
  assert.equal(expired.expired, true);
  assert.equal(expired.countdown, '已过期');
  assert.equal(pendingDeadlineInfo({ deadlineAt: null, expiresAt: null }), null);

  const bounded = boundedJsonText({ text: 'x'.repeat(100) }, 20);
  assert.equal(bounded.truncated, true);
  assert.ok(bounded.text.endsWith('…'));
  assert.equal(boundedJsonText({ a: 1 }, 100).truncated, false);

  assert.equal(childRequestPath('child/1'), '/requests/child%2F1');
  assert.equal(childRequestPath(null), null);
  assert.equal(parentRequestPath('parent-1'), '/requests/parent-1');

  const listItem: Pick<Request, 'waiting' | 'pendingInputs'> = { waiting: true };
  assert.equal(shouldShowWaitingIndicator(listItem), true);
  assert.equal(shouldShowWaitingIndicator({ waiting: false }), false);
  assert.equal(shouldShowWaitingIndicator({ waiting: false, pendingInputs: [makePending()] }), true);
  assert.equal(shouldShowWaitingIndicator({ waiting: false, pendingInputs: [] }), false);
});
