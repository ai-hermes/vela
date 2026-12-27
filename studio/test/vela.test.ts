import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  artifactDisplayName,
  artifactStateLabel,
  formatArtifactSize,
  groupSessions,
  hydrateProducedArtifacts,
  isArtifactDownloadable,
  mergeTools,
  pendingBlocks,
  newAggregateId,
  progressBlocks,
  requestToMessages,
  sessionFromRequests,
  sessionStatus,
  terminalBlocks,
} from '../src/data/vela.ts';
import type { ProducedArtifact, ProgressSnapshot, VelaRequest } from '../src/api/types.ts';

const baseRequest = (over: Partial<VelaRequest> = {}): VelaRequest => ({
  id: 'r-1',
  tenantId: 'vela',
  agentId: 'a-1',
  harnessId: 'h',
  requestId: 'req-1',
  aggregateId: 'chat-abc',
  promptHash: 'hash',
  promptPreview: '上月渠道转化怎么样？',
  promptTruncated: false,
  status: 'completed',
  createdAt: '2026-01-06T13:03:00.000Z',
  updatedAt: '2026-01-06T13:04:00.000Z',
  ...over,
});

const progress: ProgressSnapshot = {
  seq: 3,
  submissionId: 139,
  state: 'running',
  thinking: '先确认口径',
  text: '结论如下：',
  tools: [{ callId: 'call-1', name: 'run_sql', status: 'running', output: 'SELECT 1' }],
  updatedAt: '2026-01-06T13:03:30.000Z',
};

const producedArtifact: ProducedArtifact = {
  artifact: { id: 'art-1', tenantId: 'vela', name: 'report.txt', mediaType: 'text/plain', size: 14,
    uri: 'vela-artifact://artifacts/vela/art-1', state: 'uploaded', source: 'agent',
    createdAt: '2026-01-06T13:03:00.000Z', updatedAt: '2026-01-06T13:03:00.000Z' },
  ref: { uri: 'vela-artifact://artifacts/vela/art-1', name: 'report.txt', size: 14 },
};

test('newAggregateId is a DNS-1123 label', () => {
  for (let i = 0; i < 50; i += 1) {
    const id = newAggregateId();
    assert.match(id, /^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$/);
    assert.ok(id.length <= 63);
  }
});

test('progress snapshot maps to reasoning / tools / answer blocks', () => {
  const blocks = progressBlocks(progress);
  assert.deepEqual(
    blocks.map((block) => block.type),
    ['reasoning', 'tools', 'answer'],
  );
  const answer = blocks[2];
  assert.ok(answer.type === 'answer');
  assert.equal(answer.done, false);
});

test('waiting snapshot produces a queue notice only', () => {
  const blocks = progressBlocks({ ...progress, state: 'waiting', thinking: '', text: '', tools: [] });
  assert.equal(blocks.length, 1);
  assert.equal(blocks[0].type, 'notice');
});

test('terminal answer replaces streamed text and keeps process blocks', () => {
  const previous = progressBlocks(progress);
  const blocks = terminalBlocks(
    baseRequest({ answer: { text: '最终答案', provider: 'p', model: 'm' } }),
    previous,
  );
  const types = blocks.map((block) => block.type);
  assert.deepEqual(types, ['reasoning', 'tools', 'answer', 'disclaimer']);
  const answer = blocks[2];
  assert.ok(answer.type === 'answer');
  assert.equal(answer.markdown, '最终答案');
  assert.equal(answer.done, true);
});

test('terminal failure produces a failure block', () => {
  const blocks = terminalBlocks(
    baseRequest({
      status: 'failed',
      failure: { kind: 'unanswered', reason: 'nothing_to_answer' },
      lastError: 'boom',
    }),
    [],
  );
  assert.equal(blocks.length, 1);
  assert.ok(blocks[0].type === 'failure');
  assert.equal(blocks[0].lastError, 'boom');
});

test('terminal request maps producedArtifacts to a downloadable artifacts block', () => {
  const blocks = terminalBlocks(baseRequest({ producedArtifacts: [producedArtifact] }), []);
  const block = blocks.find((item) => item.type === 'artifacts');
  assert.ok(block?.type === 'artifacts');
  assert.equal(block.requestId, 'r-1');
  assert.equal(block.items[0].artifact.id, 'art-1');
  assert.equal(artifactDisplayName(block.items[0]), 'report.txt');
  assert.equal(formatArtifactSize(block.items[0].artifact.size), '14 B');
  assert.equal(isArtifactDownloadable(block.items[0]), true);
  const expired = { ...producedArtifact, artifact: { ...producedArtifact.artifact, expiresAt: '2020-01-01T00:00:00.000Z' } };
  assert.equal(isArtifactDownloadable(expired), false);
  assert.equal(artifactStateLabel(expired), '已过期');
});

test('request history keeps produced artifacts on the assistant turn', () => {
  const session = sessionFromRequests('chat-abc', [baseRequest({ producedArtifacts: [producedArtifact] })]);
  const assistant = session?.messages.find((message) => message.role === 'assistant');
  assert.ok(assistant?.role === 'assistant');
  assert.ok(assistant.blocks.some((block) => block.type === 'artifacts'));
});

test('artifact states use Chinese labels', () => {
  for (const [state, label] of Object.entries({
    pending: '待上传',
    uploaded: '已上传',
    expired: '已过期',
    deleting: '删除中',
    deleted: '已删除',
    unknown: '未知状态',
  })) {
    const item = { ...producedArtifact, artifact: { ...producedArtifact.artifact, state } };
    assert.equal(artifactStateLabel(item), label);
  }
});

test('history hydration fetches missing terminal details with bounded concurrency', async () => {
  let active = 0;
  let maxActive = 0;
  const fetched: string[] = [];
  const items = ['r-1', 'r-2', 'r-3', 'r-4'].map((id) => baseRequest({ id })).concat([
    baseRequest({ id: 'r-5', status: 'admitted' }),
    baseRequest({ id: 'r-6', producedArtifacts: [producedArtifact] }),
    baseRequest({ id: 'r-7', status: 'failed', result: { diagnostics: true } }),
    baseRequest({ id: 'r-8', producedArtifacts: [] }),
  ]);
  const hydrated = await hydrateProducedArtifacts(items, async (id) => {
    fetched.push(id);
    active += 1;
    maxActive = Math.max(maxActive, active);
    await new Promise((resolve) => setTimeout(resolve, 5));
    active -= 1;
    if (id === 'r-2') throw new Error('detail unavailable');
    if (id === 'r-3') return baseRequest({ id });
    return baseRequest({ id, producedArtifacts: [producedArtifact] });
  });
  assert.equal(maxActive, 4);
  assert.deepEqual(fetched.sort(), ['r-1', 'r-2', 'r-3', 'r-4', 'r-7']);
  assert.deepEqual(hydrated, [
    { ...items[0], producedArtifacts: [producedArtifact] },
    items[1],
    { ...items[2], producedArtifacts: [] },
    { ...items[3], producedArtifacts: [producedArtifact] },
    items[4],
    items[5],
    { ...items[6], producedArtifacts: [producedArtifact] },
    items[7],
  ]);
});

test('completed without answer yields an empty-state notice', () => {
  const blocks = terminalBlocks(baseRequest({ answer: undefined }), []);
  assert.equal(blocks.length, 1);
  assert.equal(blocks[0].type, 'notice');
});

test('status maps to session status', () => {
  assert.equal(sessionStatus('queued'), 'running');
  assert.equal(sessionStatus('admitted'), 'running');
  assert.equal(sessionStatus('completed'), 'idle');
  assert.equal(sessionStatus('failed'), 'failed');
});

test('requests group into sessions by aggregateId (newest first input)', () => {
  const items = [
    baseRequest({ id: 'r-3', aggregateId: 'chat-a', promptPreview: '第二问', createdAt: '2026-01-06T13:10:00.000Z' }),
    baseRequest({ id: 'r-2', aggregateId: 'chat-b', promptPreview: '另一个会话', createdAt: '2026-01-06T13:05:00.000Z' }),
    baseRequest({ id: 'r-1', aggregateId: 'chat-a', promptPreview: '第一问', createdAt: '2026-01-06T13:00:00.000Z' }),
  ];
  const sessions = groupSessions(items);
  assert.equal(sessions.length, 2);
  assert.equal(sessions[0].id, 'chat-a');
  // 标题取最早一轮的提问
  assert.equal(sessions[0].title, '第一问');
  assert.equal(sessions[1].id, 'chat-b');
});

test('session turns are ordered oldest first', () => {
  const session = sessionFromRequests('chat-a', [
    baseRequest({ id: 'r-2', promptPreview: '第二问', createdAt: '2026-01-06T13:10:00.000Z' }),
    baseRequest({ id: 'r-1', promptPreview: '第一问', createdAt: '2026-01-06T13:00:00.000Z' }),
  ]);
  assert.ok(session);
  assert.equal(session.messages.length, 4);
  assert.equal(session.messages[0].role, 'user');
  assert.ok(session.messages[0].role === 'user' && session.messages[0].text === '第一问');
  assert.equal(session.messages[2].role, 'user');
});

test('requestToMessages uses full prompt when available', () => {
  const [user] = requestToMessages(baseRequest({ prompt: '完整提示词' }));
  assert.ok(user.role === 'user');
  assert.equal(user.text, '完整提示词');
});

test('queued / admitted requests render a pending notice, not a completion', () => {
  const queued = pendingBlocks(baseRequest({ status: 'queued' }));
  assert.equal(queued.length, 1);
  assert.equal(queued[0].type, 'notice');
  assert.ok(queued[0].type === 'notice' && queued[0].text.includes('排队'));
  assert.equal(queued[0].type === 'notice' ? queued[0].tone : null, 'info');

  const retry = pendingBlocks(baseRequest({ status: 'queued', lastError: 'dispatch deferred' }));
  assert.ok(retry[0].type === 'notice' && retry[0].tone === 'warning');

  const admitted = pendingBlocks(baseRequest({ status: 'admitted' }));
  assert.ok(admitted[0].type === 'notice' && admitted[0].text.includes('执行中'));

  const [, assistant] = requestToMessages(baseRequest({ status: 'queued' }));
  assert.ok(assistant.role === 'assistant');
  assert.equal(assistant.status, 'streaming');
  assert.equal(assistant.blocks[0].type, 'notice');
});

test('mergeTools keeps finished tool calls that later snapshots drop', () => {
  const running = [{ callId: 'c1', name: 'text_length', status: 'running', output: 'partial' }];
  const done = [{ callId: 'c1', name: 'text_length', status: 'done', output: '27', elapsedMs: 812 }];
  const merged = mergeTools(running, done);
  assert.equal(merged.length, 1);
  assert.equal(merged[0].status, 'done');
  assert.equal(merged[0].output, '27');

  const afterDrop = mergeTools(merged, []);
  assert.equal(afterDrop.length, 1);
  assert.equal(afterDrop[0].status, 'done');

  const two = mergeTools(afterDrop, [{ callId: 'c2', name: 'search', status: 'running' }]);
  assert.deepEqual(two.map((tool) => tool.callId), ['c1', 'c2']);

  const blocks = progressBlocks({ ...progress, tools: two });
  assert.ok(blocks.some((block) => block.type === 'tools'));
});
