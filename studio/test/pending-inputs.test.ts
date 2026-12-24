import assert from 'node:assert/strict';
import { test } from 'node:test';
import { ApiError } from '../src/api/client.ts';
import type { PendingInput, SubmitRequestInputBody, SubmitRequestInputResponse, VelaRequest } from '../src/api/types.ts';
import {
  buildClarificationMessageAction,
  buildToolApproveAction,
  buildToolRejectAction,
  createCapabilityLoadGuard,
  formatLastRejection,
  isActionablePendingKind,
  isApprovalsDecisionsEnabled,
  nextIdempotencyKeyState,
  pendingInputActionSignature,
  pendingInputAvailableActions,
  pendingInputCardMode,
  pendingInputKindMeta,
  pendingInputReadOnlyHint,
  pendingInputsCapabilityIdentity,
  submitPendingInputAction,
  toolApprovalEditorState,
} from '../src/data/pending-inputs.ts';
import { pendingBlocks, pendingInputBlocks, requestSnapshotBlocks, terminalBlocks } from '../src/data/vela.ts';

const toolInput = (over: Partial<PendingInput> = {}): PendingInput => ({
  id: 'wait-1',
  kind: 'tool_approval',
  name: 'bash',
  arguments: { command: 'ls', cwd: '/tmp' },
  summary: 'approve bash',
  ...over,
});

const baseRequest = (over: Partial<VelaRequest> = {}): VelaRequest => ({
  id: 'r-1',
  tenantId: 'vela',
  agentId: 'a-1',
  harnessId: 'h',
  requestId: 'req-1',
  aggregateId: 'chat-abc',
  promptHash: 'hash',
  promptPreview: 'prompt',
  promptTruncated: false,
  status: 'admitted',
  createdAt: '2026-01-06T13:03:00.000Z',
  updatedAt: '2026-01-06T13:04:00.000Z',
  ...over,
});

test('pending input kinds expose only supported actions and fail closed on capabilities', () => {
  assert.deepEqual(pendingInputAvailableActions('tool_approval'), ['approve', 'reject']);
  assert.deepEqual(pendingInputAvailableActions('clarification'), ['message']);
  assert.deepEqual(pendingInputAvailableActions('subagent_call'), []);
  assert.deepEqual(pendingInputAvailableActions('custom'), []);
  assert.equal(isActionablePendingKind('tool_approval'), true);
  assert.equal(isActionablePendingKind('custom'), false);
  assert.equal(pendingInputKindMeta('tool_approval').label, '工具审批');
  assert.equal(pendingInputKindMeta('unknown_kind').label, 'unknown_kind');

  assert.equal(isApprovalsDecisionsEnabled({ features: { approvals: 'live+decisions' } }), true);
  assert.equal(isApprovalsDecisionsEnabled({ features: { approvals: 'live' } }), false);
  assert.equal(isApprovalsDecisionsEnabled({ features: { approvals: true } }), false);
  assert.equal(isApprovalsDecisionsEnabled(null), false);
  assert.equal(isApprovalsDecisionsEnabled(undefined), false);

  assert.equal(pendingInputCardMode('tool_approval', true), 'actions');
  assert.equal(pendingInputCardMode('tool_approval', false), 'read-only');
  assert.equal(pendingInputCardMode('clarification', true), 'actions');
  assert.equal(pendingInputCardMode('custom', true), 'read-only');
  assert.match(pendingInputReadOnlyHint('tool_approval', false), /live\+decisions/);
  assert.match(pendingInputReadOnlyHint('subagent_call', true), /自动解决/);
});

test('tool approval actions produce strict approve/reject payloads', () => {
  const input = toolInput();

  const unchanged = buildToolApproveAction(input, JSON.stringify({ cwd: '/tmp', command: 'ls' }));
  assert.ok(unchanged.ok);
  if (unchanged.ok) {
    assert.equal(unchanged.action.target, 'wait-1');
    assert.equal(unchanged.action.kind, 'approve');
    assert.deepEqual(unchanged.action.payload, {});
  }

  const modified = buildToolApproveAction(input, JSON.stringify({ command: 'ls -la' }));
  assert.ok(modified.ok);
  if (modified.ok) {
    assert.deepEqual(modified.action.payload, { arguments: { command: 'ls -la' } });
  }

  const invalid = buildToolApproveAction(input, '[1,2]');
  assert.equal(invalid.ok, false);
  if (!invalid.ok) assert.match(invalid.error, /JSON 对象/);

  const editor = toolApprovalEditorState(JSON.stringify({ command: 'rm -rf /' }), input.arguments);
  assert.equal(editor.modified, true);
  assert.equal(editor.approveLabel, '批准并应用修改');
  assert.ok(editor.modifiedHint);

  const reject = buildToolRejectAction(input, '  影响生产  ');
  assert.equal(reject.kind, 'reject');
  assert.deepEqual(reject.payload, { reason: '影响生产' });
  assert.deepEqual(buildToolRejectAction(input).payload, {});
});

test('clarification messages require non-empty text and use message kind', () => {
  const input = toolInput({ id: 'wait-2', kind: 'clarification', name: undefined, summary: '哪个渠道？' });

  const empty = buildClarificationMessageAction(input, '   ');
  assert.equal(empty.ok, false);
  if (!empty.ok) assert.match(empty.error, /不能为空/);

  const built = buildClarificationMessageAction(input, '  抖音渠道  ');
  assert.ok(built.ok);
  if (built.ok) {
    assert.equal(built.action.kind, 'message');
    assert.equal(built.action.target, 'wait-2');
    assert.deepEqual(built.action.payload, { text: '抖音渠道' });
  }
});

test('last rejection renders string and structured values defensively', () => {
  assert.equal(formatLastRejection(null), null);
  assert.equal(formatLastRejection('  rejected  '), 'rejected');
  assert.equal(formatLastRejection({ code: 'bad_args', message: 'invalid arguments' }), 'bad_args: invalid arguments');
  assert.equal(formatLastRejection({ reason: 'override unsupported' }), 'override unsupported');
  assert.equal(formatLastRejection({}), null);
});

test('idempotency key is reused only for the identical action signature', () => {
  const action = buildToolRejectAction(toolInput(), 'no');
  const signature = pendingInputActionSignature(action);
  let generated = 0;
  const generate = () => `key-${(generated += 1)}`;
  const first = nextIdempotencyKeyState(null, signature, generate);
  const same = nextIdempotencyKeyState(first, signature, generate);
  assert.equal(same.key, 'key-1');
  const other = nextIdempotencyKeyState(first, `${signature}-changed`, generate);
  assert.equal(other.key, 'key-2');
});

test('submitPendingInputAction handles accepted, queued, conflict and retryable errors', async () => {
  const action = buildToolRejectAction(toolInput(), 'no');
  const bodies: SubmitRequestInputBody[] = [];
  const accepted: SubmitRequestInputResponse = {
    requestId: 'r-1',
    inputId: 'wait-1',
    waitId: 'wait-1',
    accepted: true,
  };
  let refreshes = 0;
  const success = await submitPendingInputAction({
    action,
    keyState: null,
    submit: async (body) => {
      bodies.push(body);
      return accepted;
    },
    refresh: () => {
      refreshes += 1;
    },
    generateKey: () => 'fixed-key',
  });
  assert.equal(success.ok, true);
  assert.equal(success.queued, false);
  assert.equal(success.refreshed, true);
  assert.equal(success.keyState, null);
  assert.equal(refreshes, 1);
  assert.equal(bodies[0].idempotencyKey, 'fixed-key');
  assert.equal(bodies[0].kind, 'reject');
  assert.deepEqual(bodies[0].payload, { reason: 'no' });

  const queued = await submitPendingInputAction({
    action,
    keyState: null,
    submit: async () => ({ accepted: false, delivery: 'queued' }),
    generateKey: () => 'q-key',
  });
  assert.equal(queued.ok, true);
  assert.equal(queued.queued, true);
  assert.match(queued.notice ?? '', /delivery: queued/);

  let conflictRefreshes = 0;
  const conflict = await submitPendingInputAction({
    action,
    keyState: { signature: pendingInputActionSignature(action), key: 'old-key' },
    submit: async () => {
      throw new ApiError(409, 'input already resolved');
    },
    refresh: () => {
      conflictRefreshes += 1;
    },
    generateKey: () => 'should-not-be-used',
  });
  assert.equal(conflict.ok, false);
  assert.equal(conflict.conflict, true);
  assert.equal(conflict.refreshed, true);
  assert.equal(conflict.keyState, null);
  assert.equal(conflictRefreshes, 1);
  assert.match(conflict.error ?? '', /409/);

  let retryRefreshes = 0;
  const existingKey = { signature: pendingInputActionSignature(action), key: 'retry-key' };
  const retryable = await submitPendingInputAction({
    action,
    keyState: existingKey,
    submit: async () => {
      throw new ApiError(503, 'policy evaluation failed');
    },
    refresh: () => {
      retryRefreshes += 1;
    },
  });
  assert.equal(retryable.ok, false);
  assert.equal(retryable.shouldRefresh, false);
  assert.equal(retryRefreshes, 0);
  assert.equal(retryable.keyState?.key, 'retry-key');
  assert.match(retryable.error ?? '', /503/);
});

test('request mapping renders pendingInputs/waiting and clears them when resolved', () => {
  const waiting = baseRequest({
    waiting: true,
    pendingInputs: [toolInput()],
  });
  const blocks = pendingBlocks(waiting);
  const pending = blocks.find((block) => block.type === 'pendingInputs');
  assert.ok(pending && pending.type === 'pendingInputs');
  assert.equal(pending.requestId, 'r-1');
  assert.equal(pending.agentId, 'a-1');
  assert.equal(pending.aggregateId, 'chat-abc');
  assert.equal(pending.inputs.length, 1);
  assert.equal(pending.waiting, true);

  const waitingOnly = pendingInputBlocks(baseRequest({ waiting: true }));
  assert.equal(waitingOnly.length, 1);
  assert.equal(waitingOnly[0].type, 'notice');
  assert.ok(waitingOnly[0].type === 'notice' && waitingOnly[0].text.includes('等待输入'));

  const withProgress = [
    { type: 'reasoning' as const, id: 'reasoning', text: '思考', done: false },
    ...blocks,
  ];
  const resolved = requestSnapshotBlocks(baseRequest({ waiting: false, pendingInputs: [] }), withProgress);
  assert.ok(resolved.some((block) => block.type === 'reasoning'));
  assert.equal(resolved.some((block) => block.type === 'pendingInputs'), false);
  assert.equal(resolved.some((block) => block.type === 'notice' && block.id === 'notice-waiting-input'), false);

  const terminal = terminalBlocks(
    baseRequest({
      status: 'completed',
      waiting: false,
      pendingInputs: [],
      answer: { text: 'done' },
    }),
    withProgress,
  );
  assert.equal(terminal.some((block) => block.type === 'pendingInputs'), false);
  assert.ok(terminal.some((block) => block.type === 'answer'));
});

test('pending-input capability identity changes with request/agent/session and guards stale loads', () => {
  const base = { requestId: 'r-1', agentId: 'a-1', aggregateId: 'chat-a' };
  assert.notEqual(
    pendingInputsCapabilityIdentity(base),
    pendingInputsCapabilityIdentity({ ...base, requestId: 'r-2' }),
  );
  assert.notEqual(
    pendingInputsCapabilityIdentity(base),
    pendingInputsCapabilityIdentity({ ...base, agentId: 'a-2' }),
  );
  assert.notEqual(
    pendingInputsCapabilityIdentity(base),
    pendingInputsCapabilityIdentity({ ...base, aggregateId: 'chat-b' }),
  );

  const guard = createCapabilityLoadGuard();
  const first = guard.next('r-1|a-1|chat-a');
  assert.equal(guard.isCurrent(first), true);
  const second = guard.next('r-1|a-2|chat-a');
  assert.equal(guard.isCurrent(first), false, 'stale response must not apply after identity switch');
  assert.equal(guard.isCurrent(second), true);
  guard.invalidate();
  assert.equal(guard.isCurrent(second), false, 'unmount/cleanup must invalidate in-flight response');
});
