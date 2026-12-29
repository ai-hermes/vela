import assert from 'node:assert/strict';
import test from 'node:test';
import { ApiError, listRequestTools } from '../src/api/client.ts';
import type { ToolCallPage, ToolCallRecord } from '../src/api/types.ts';
import {
  describeToolCallsError,
  extractDiagnostics,
  extractRejectedSubagentCall,
  extractRejectedSubagentCalls,
  fullOutputPath,
  mergeToolCalls,
  safeJsonPretty,
  summarizeToolOutput,
  toolKindMeta,
  toolStatusMeta,
  truncatedNotice,
} from '../src/lib/toolCalls.ts';

async function withFetchStub<T>(stub: typeof fetch, fn: () => Promise<T>): Promise<T> {
  const original = globalThis.fetch;
  globalThis.fetch = stub;
  try {
    return await fn();
  } finally {
    globalThis.fetch = original;
  }
}

function makeRecord(overrides: Partial<ToolCallRecord> = {}): ToolCallRecord {
  return {
    callId: 'call-1',
    name: 'bash',
    kind: 'model',
    status: 'done',
    ...overrides,
  };
}

function makeCallAgentRecord(overrides: Partial<ToolCallRecord> = {}): ToolCallRecord {
  return makeRecord({
    name: 'call_agent',
    status: 'error',
    isError: true,
    arguments: { agent: 'analyst', prompt: 'work' },
    ...overrides,
  });
}

function wireCallAgent(
  callId: string,
  agent: string,
  code: string,
  message: string,
  wire: 'diagnostics' | 'json' | 'prefix',
  error: string | null = wire === 'prefix' ? `${code}: ${message}` : message,
): ToolCallRecord {
  return makeCallAgentRecord({
    callId,
    arguments: { agent, prompt: 'work' },
    error,
    output: [{
      type: 'text',
      text: wire === 'json' ? JSON.stringify({ error: { code, message } }) : `${code}: ${message}`,
    }],
    diagnostics: wire === 'diagnostics' ? [{ severity: 'error', code, message }] : [],
  });
}

test('toolStatusMeta maps known statuses and degrades unknown ones to outline', () => {
  assert.deepEqual(toolStatusMeta('done'), { label: 'done', variant: 'success' });
  assert.deepEqual(toolStatusMeta('running'), { label: 'running', variant: 'secondary' });
  assert.deepEqual(toolStatusMeta('error'), { label: 'error', variant: 'destructive' });
  assert.deepEqual(toolStatusMeta('blocked'), { label: 'blocked', variant: 'warning' });
  assert.deepEqual(toolStatusMeta('interrupted'), { label: 'interrupted', variant: 'warning' });
  assert.deepEqual(toolStatusMeta('unavailable'), { label: 'unavailable', variant: 'outline' });
  assert.deepEqual(toolStatusMeta('future-status'), { label: 'future-status', variant: 'outline' });
  assert.deepEqual(toolStatusMeta(undefined), { label: 'unknown', variant: 'outline' });
});

test('toolKindMeta distinguishes model, nested and unknown kinds', () => {
  assert.deepEqual(toolKindMeta('model'), { label: 'model', variant: 'secondary' });
  assert.deepEqual(toolKindMeta('nested'), { label: 'nested', variant: 'outline' });
  assert.deepEqual(toolKindMeta('custom'), { label: 'custom', variant: 'outline' });
  assert.deepEqual(toolKindMeta(undefined), { label: 'unknown', variant: 'outline' });
});

test('summarizeToolOutput concatenates text parts and counts image/other parts', () => {
  assert.deepEqual(
    summarizeToolOutput([{ type: 'text', text: 'Linux\n' }, { type: 'text', text: 'x86_64' }]),
    { text: 'Linux\nx86_64', images: 0, otherParts: [] },
  );
  // Parts without trailing/leading newlines are joined with a newline.
  assert.deepEqual(summarizeToolOutput([{ type: 'text', text: 'a' }, { type: 'text', text: 'b' }]), {
    text: 'a\nb',
    images: 0,
    otherParts: [],
  });
  assert.deepEqual(
    summarizeToolOutput([
      { type: 'text', text: 'ok' },
      { type: 'image', mimeType: 'image/png' },
      { type: 'input_image' },
      { type: 'audio' },
    ]),
    { text: 'ok', images: 2, otherParts: ['audio'] },
  );
});

test('summarizeToolOutput handles bare strings, empties and non-object parts', () => {
  assert.deepEqual(summarizeToolOutput('plain output'), {
    text: 'plain output',
    images: 0,
    otherParts: [],
  });
  assert.deepEqual(summarizeToolOutput(undefined), { text: '', images: 0, otherParts: [] });
  assert.deepEqual(summarizeToolOutput(null), { text: '', images: 0, otherParts: [] });
  assert.deepEqual(summarizeToolOutput({ type: 'text', text: 42 }), {
    text: '42',
    images: 0,
    otherParts: [],
  });
});

test('truncatedNotice only appears when truncated and surfaces originalBytes', () => {
  assert.equal(truncatedNotice({}), null);
  assert.equal(truncatedNotice({ truncated: false }), null);
  assert.match(truncatedNotice({ truncated: true }) ?? '', /截断/);
  assert.match(truncatedNotice({ truncated: true, originalBytes: 4096 }) ?? '', /4096 字节/);
});

test('mergeToolCalls appends, de-duplicates by callId, preserves order and merges fields', () => {
  const first = makeRecord({ callId: 'a', status: 'running' });
  const second = makeRecord({ callId: 'b' });
  const page2 = [
    makeRecord({ callId: 'a', status: 'done', durationMs: 12 }),
    makeRecord({ callId: 'c', name: 'read' }),
  ];
  const merged = mergeToolCalls([first, second], page2);
  assert.deepEqual(
    merged.map((record) => record.callId),
    ['a', 'b', 'c'],
  );
  // Re-merged record keeps its position but takes the newer defined fields.
  assert.equal(merged[0].status, 'done');
  assert.equal(merged[0].durationMs, 12);
  assert.equal(merged[0].name, 'bash');
  // A duplicate within the same page does not create a second entry.
  assert.equal(mergeToolCalls([], [makeRecord({ callId: 'x' }), makeRecord({ callId: 'x' })]).length, 1);
});

test('safeJsonPretty pretty-prints JSON and falls back without throwing', () => {
  assert.equal(safeJsonPretty({ a: 1 }), '{\n  "a": 1\n}');
  assert.equal(safeJsonPretty(undefined), '');
  // BigInt is not JSON-serialisable: fall back to String instead of throwing.
  assert.equal(safeJsonPretty(1n), '1');
  const circular: Record<string, unknown> = {};
  circular.self = circular;
  assert.equal(safeJsonPretty(circular), '[object Object]');
});

test('extractDiagnostics keeps severity/message/code and skips empty entries', () => {
  assert.deepEqual(
    extractDiagnostics([
      { severity: 'info', message: 'hello', code: 'E_INFO' },
      { severity: 'warn' },
      'not-an-object',
      {},
    ]),
    [{ severity: 'info', message: 'hello', code: 'E_INFO' }, { severity: 'warn' }],
  );
  assert.deepEqual(extractDiagnostics(undefined), []);
  assert.deepEqual(extractDiagnostics({ severity: 'info' }), []);
});

test('extracts the five pre-dispatch rejection codes from production wire shapes', async (t) => {
  const cases = [
    {
      name: 'forbidden from pi-durable diagnostics',
      record: wireCallAgent('call-forbidden', 'unknown-agent', 'forbidden', 'subagent alias is not allowed', 'diagnostics'),
      expected: { callId: 'call-forbidden', agent: 'unknown-agent', code: 'forbidden', message: 'subagent alias is not allowed' },
    },
    {
      name: 'cycle from OpenAI Agents JSON output',
      record: wireCallAgent('call-cycle', 'root', 'cycle', 'subagent call cycle detected', 'json'),
      expected: { callId: 'call-cycle', agent: 'root', code: 'cycle', message: 'subagent call cycle detected' },
    },
    {
      name: 'depth_exceeded from LangGraph code-message text',
      record: wireCallAgent('call-depth', 'deep-agent', 'depth_exceeded', 'subagent call depth exceeded', 'prefix'),
      expected: { callId: 'call-depth', agent: 'deep-agent', code: 'depth_exceeded', message: 'subagent call depth exceeded' },
    },
    {
      name: 'budget_exceeded from output text when error is absent',
      record: wireCallAgent('call-budget', 'worker', 'budget_exceeded', 'subagent token budget exhausted', 'prefix', null),
      expected: { callId: 'call-budget', agent: 'worker', code: 'budget_exceeded', message: 'subagent token budget exhausted' },
    },
    {
      name: 'quota_exceeded from OpenAI Agents JSON output',
      record: wireCallAgent('call-quota', 'analyst', 'quota_exceeded', 'daily_tokens quota exceeded', 'json'),
      expected: { callId: 'call-quota', agent: 'analyst', code: 'quota_exceeded', message: 'daily_tokens quota exceeded' },
    },
  ];
  for (const item of cases) {
    await t.test(item.name, () => {
      assert.deepEqual(extractRejectedSubagentCall(item.record), item.expected);
    });
  }
});

test('ignores successful call_agent records even when output resembles a rejection', () => {
  const record = makeCallAgentRecord({
    callId: 'call-success',
    status: 'done',
    isError: false,
    error: null,
    output: [{
      type: 'text',
      text: JSON.stringify({ error: { code: 'forbidden', message: 'this is child answer text' } }),
    }],
    diagnostics: [{ severity: 'error', code: 'forbidden', message: 'not a tool error' }],
  });
  assert.equal(extractRejectedSubagentCall(record), null);
});

test('ignores failures from other tools', () => {
  const record = makeRecord({
    callId: 'bash-denied',
    name: 'bash',
    status: 'error',
    isError: true,
    error: 'forbidden: bash denied',
    output: [{ type: 'text', text: 'forbidden: bash denied' }],
    diagnostics: [{ severity: 'error', code: 'forbidden', message: 'bash denied' }],
  });
  assert.equal(extractRejectedSubagentCall(record), null);
});

test('ignores call_agent failures after a child request was created', () => {
  for (const code of ['failed', 'cancelled']) {
    const record = makeCallAgentRecord({
      callId: `call-${code}`,
      error: `${code}: child request failed`,
      output: [{
        type: 'text',
        text: JSON.stringify({ error: { code, message: 'child request failed' } }),
      }],
      diagnostics: [],
    });
    assert.equal(extractRejectedSubagentCall(record), null);
  }
});

test('extractRejectedSubagentCalls preserves order and deduplicates callId', () => {
  const first = makeCallAgentRecord({
    callId: 'call-1',
    error: 'forbidden: first',
    output: [{ type: 'text', text: 'forbidden: first' }],
  });
  const second = makeCallAgentRecord({
    callId: 'call-2',
    error: 'cycle: second',
    output: [{ type: 'text', text: 'cycle: second' }],
  });
  assert.deepEqual(
    extractRejectedSubagentCalls([first, first, second]).map(({ callId, code }) => ({ callId, code })),
    [
      { callId: 'call-1', code: 'forbidden' },
      { callId: 'call-2', code: 'cycle' },
    ],
  );
});

test('fullOutputPath only reads a non-empty details.fullOutputPath string', () => {
  assert.equal(fullOutputPath({ details: { fullOutputPath: '/tmp/out.txt' } }), '/tmp/out.txt');
  assert.equal(fullOutputPath({ details: { fullOutputPath: '' } }), null);
  assert.equal(fullOutputPath({ details: {} }), null);
  assert.equal(fullOutputPath({ details: null }), null);
  assert.equal(fullOutputPath({ details: ['/tmp/out.txt'] }), null);
});

test('describeToolCallsError distinguishes auth, 404, 503 and generic failures', () => {
  assert.match(describeToolCallsError(new ApiError(401, 'unauthorized')), /重新登录/);
  assert.match(describeToolCallsError(new ApiError(403, 'forbidden')), /重新登录/);
  assert.match(describeToolCallsError(new ApiError(404, 'not found')), /请求不存在（404）/);
  assert.match(describeToolCallsError(new ApiError(503, 'unavailable')), /暂不可用（503）/);
  assert.match(describeToolCallsError(new ApiError(500, 'boom')), /HTTP 500/);
  assert.match(describeToolCallsError(new Error('network down')), /network down/);
});

test('listRequestTools builds the tenant tools URL, omits empty cursor and parses the page', async () => {
  const payload: ToolCallPage = {
    tools: [makeRecord({ callId: 'call-1', name: 'bash', status: 'done' })],
    nextCursor: 'cursor-2',
  };
  const calls: Array<{ url: string; init: RequestInit | undefined }> = [];
  const fakeFetch: typeof fetch = async (input, init) => {
    calls.push({ url: String(input), init });
    return new Response(JSON.stringify(payload), {
      status: 200,
      headers: { 'Content-Type': 'application/json' },
    });
  };

  const result = await withFetchStub(fakeFetch, async () => {
    const first = await listRequestTools('req/1');
    const second = await listRequestTools('req/1', { limit: 50, cursor: 'page 2' });
    return { first, second };
  });

  assert.deepEqual(result.first, payload);
  assert.deepEqual(result.second, payload);
  assert.equal(calls[0].url, '/api/v1/requests/req%2F1/tools');
  assert.equal(calls[1].url, '/api/v1/requests/req%2F1/tools?limit=50&cursor=page+2');
  for (const call of calls) {
    assert.equal(call.init?.method, 'GET');
    assert.equal(call.init?.credentials, 'include');
    const headers = (call.init?.headers ?? {}) as Record<string, string>;
    assert.equal(headers.Authorization, undefined);
    assert.equal(headers['X-CSRF-Token'], undefined);
    assert.equal(headers.Accept, 'application/json');
  }
});

test('listRequestTools surfaces 404 and 503 as ApiError with the server message', async () => {
  for (const [status, message] of [
    [404, 'request not found'],
    [503, 'tool history is unavailable'],
  ] as const) {
    const fakeFetch: typeof fetch = async () =>
      new Response(JSON.stringify({ error: message }), {
        status,
        headers: { 'Content-Type': 'application/json' },
      });
    await assert.rejects(
      withFetchStub(fakeFetch, () => listRequestTools('req-1')),
      (error: unknown) => {
        assert.ok(error instanceof ApiError);
        assert.equal(error.status, status);
        assert.equal(error.message, message);
        return true;
      },
    );
  }
});
