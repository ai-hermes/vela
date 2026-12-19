#!/usr/bin/env node
/**
 * 本地联调用的假 Vela 控制面（仅实现 Vela Studio 用到的接口）。
 *
 *   node scripts/fake-vela.mjs            # http://127.0.0.1:8080
 *   PORT=8090 node scripts/fake-vela.mjs
 *
 * 登录：tenant API key 任意非空（默认接受 "dev-key"），admin token 任意非空。
 * 行为：提交请求后依次推送 request(queued) → progress 快照（thinking/tools/text）→ request(completed)。
 * 仅用于前端联调，不做任何持久化。
 */
import { createServer } from 'node:http';
import { randomUUID } from 'node:crypto';

const PORT = Number(process.env.PORT ?? 8080);
const TENANT_ID = 'vela-dev';

const sessions = new Set(); // cookie value set
const csrfTokens = new Set();
const agents = [
  {
    id: '11111111-1111-4111-8111-111111111111',
    tenantId: TENANT_ID,
    name: 'Vela 数据助手',
    enabled: true,
    isDefault: true,
    createdAt: new Date(Date.now() - 86400000).toISOString(),
  },
  {
    id: '22222222-2222-4222-8222-222222222222',
    tenantId: TENANT_ID,
    name: '运营分析助手',
    enabled: true,
    isDefault: false,
    createdAt: new Date(Date.now() - 43200000).toISOString(),
  },
];

/** @type {Map<string, any>} */
const requests = new Map();

const json = (res, status, body, headers = {}) => {
  const payload = body === undefined ? '' : JSON.stringify(body);
  res.writeHead(status, {
    'Content-Type': 'application/json',
    'Content-Length': Buffer.byteLength(payload),
    ...headers,
  });
  res.end(payload);
};

const readBody = (req) =>
  new Promise((resolve) => {
    let raw = '';
    req.on('data', (chunk) => {
      raw += chunk;
    });
    req.on('end', () => {
      try {
        resolve(raw ? JSON.parse(raw) : {});
      } catch {
        resolve({ __invalid: true });
      }
    });
  });

const cookieValue = (req, name) => {
  const header = req.headers.cookie;
  if (!header) return null;
  const match = header.split(';').map((p) => p.trim()).find((p) => p.startsWith(`${name}=`));
  return match ? match.slice(name.length + 1) : null;
};

const isTenantAuthed = (req) => {
  const cookie = cookieValue(req, 'vela_tenant_session');
  if (cookie && sessions.has(cookie)) return true;
  const auth = req.headers.authorization;
  return typeof auth === 'string' && auth.startsWith('Bearer ') && auth.length > 7;
};

const requestView = (request) => {
  const { prompt, ...rest } = request;
  return rest;
};

const answerFor = (prompt) =>
  `基于对「${prompt.slice(0, 20)}」的分析，结论如下：\n\n## 核心结论\n\n整体表现稳定，**头部**贡献最大。\n\n- 头部维度贡献 62%\n- 长尾效率下滑\n\n| 维度 | 本期 | 环比 |\n| --- | --- | --- |\n| 头部 | 62.0% | +3.1pp |\n| 长尾 | 13.5% | -1.4pp |\n\n数据来源：[指标口径字典](#dataset)`;

const startSimulation = (request) => {
  const timeline = [
    { at: 300, status: 'admitted' },
    { at: 500, progress: { state: 'running', thinking: '用户想看渠道 ROI，需要先确认口径与时间窗口。', text: '', tools: [] } },
    {
      at: 1100,
      progress: {
        state: 'running',
        thinking: '用户想看渠道 ROI，需要先确认口径与时间窗口。已确认口径：投放消耗与收入同口径。',
        text: '',
        tools: [{ callId: 'call-1', name: 'search_assets', status: 'running', output: '检索中…' }],
      },
    },
    {
      at: 1900,
      progress: {
        state: 'running',
        thinking: '用户想看渠道 ROI，需要先确认口径与时间窗口。已确认口径：投放消耗与收入同口径。',
        text: '',
        tools: [
          {
            callId: 'call-1',
            name: 'search_assets',
            status: 'done',
            output: '命中数据集 4 个，指标 9 个',
            elapsedMs: 812,
          },
          { callId: 'call-2', name: 'run_sql', status: 'running', output: 'SELECT channel, SUM(cost)...' },
        ],
      },
    },
    {
      at: 2700,
      progress: {
        state: 'running',
        thinking: '用户想看渠道 ROI，需要先确认口径与时间窗口。已确认口径：投放消耗与收入同口径。',
        text: '基于对渠道数据的分析，结论如下：\n\n## 核心结论\n\n整体表现稳定，',
        tools: [
          { callId: 'call-1', name: 'search_assets', status: 'done', output: '命中数据集 4 个，指标 9 个', elapsedMs: 812 },
          { callId: 'call-2', name: 'run_sql', status: 'done', output: '返回 3 行', elapsedMs: 1204 },
        ],
      },
    },
    {
      at: 3500,
      progress: {
        state: 'running',
        thinking: '',
        text: answerFor(request.prompt).slice(0, Math.floor(answerFor(request.prompt).length * 0.7)),
        tools: [
          { callId: 'call-1', name: 'search_assets', status: 'done', output: '命中数据集 4 个，指标 9 个', elapsedMs: 812 },
          { callId: 'call-2', name: 'run_sql', status: 'done', output: '返回 3 行', elapsedMs: 1204 },
        ],
      },
    },
  ];

  let seq = 0;
  for (const step of timeline) {
    setTimeout(() => {
      if (step.status) {
        request.status = step.status;
        request.actorSubmissionId = 1;
      }
      if (step.progress) {
        seq += 1;
        request.progress = { seq, submissionId: 1, updatedAt: new Date().toISOString(), ...step.progress };
      }
      request.updatedAt = new Date().toISOString();
    }, step.at);
  }

  setTimeout(() => {
    request.status = 'completed';
    request.answer = { text: answerFor(request.prompt), provider: 'fake-vela', model: 'fake-model' };
    request.progress = undefined;
    request.updatedAt = new Date().toISOString();
  }, 4300);
};

const server = createServer(async (req, res) => {
  const url = new URL(req.url, `http://${req.headers.host}`);
  const path = url.pathname;

  if (path === '/healthz') return json(res, 200, { ok: true });

  if (path === '/auth/session' && req.method === 'GET') {
    const cookie = cookieValue(req, 'vela_tenant_session');
    const tenant = cookie && sessions.has(cookie)
      ? { tenantId: TENANT_ID, csrfToken: 'dev-csrf', expiresAt: new Date(Date.now() + 43200000).toISOString() }
      : null;
    return json(res, 200, { tenant, admin: null });
  }

  if (path === '/auth/tenant/login' && req.method === 'POST') {
    const body = await readBody(req);
    if (!body.apiKey) return json(res, 401, { error: 'unauthorized' });
    const token = randomUUID();
    sessions.add(token);
    csrfTokens.add('dev-csrf');
    return json(
      res,
      200,
      {
        kind: 'tenant',
        tenantId: TENANT_ID,
        csrfToken: 'dev-csrf',
        expiresAt: new Date(Date.now() + 43200000).toISOString(),
      },
      { 'Set-Cookie': `vela_tenant_session=${token}; Path=/; HttpOnly; SameSite=Lax; Max-Age=43200` },
    );
  }

  if (path === '/auth/admin/login' && req.method === 'POST') {
    const body = await readBody(req);
    if (!body.adminToken) return json(res, 401, { error: 'unauthorized' });
    return json(res, 200, {
      kind: 'admin',
      csrfToken: 'dev-csrf-admin',
      expiresAt: new Date(Date.now() + 43200000).toISOString(),
    });
  }

  if (path === '/auth/logout' && req.method === 'POST') {
    const cookie = cookieValue(req, 'vela_tenant_session');
    if (cookie) sessions.delete(cookie);
    res.writeHead(204, { 'Set-Cookie': 'vela_tenant_session=; Path=/; Max-Age=0' });
    return res.end();
  }

  if (path.startsWith('/v1/') && !isTenantAuthed(req)) {
    return json(res, 401, { error: 'unauthorized' });
  }

  if (path === '/v1/agents' && req.method === 'GET') {
    return json(res, 200, { agents });
  }

  const submitMatch = /^\/v1\/agents\/([^/]+)\/requests$/.exec(path);
  if (submitMatch && req.method === 'POST') {
    const body = await readBody(req);
    if (body.__invalid) return json(res, 400, { error: 'invalid JSON' });
    const agentId = decodeURIComponent(submitMatch[1]);
    if (!agents.some((agent) => agent.id === agentId)) return json(res, 404, { error: 'not found' });
    const aggregateId = body.aggregateId ?? 'default';
    if (!/^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$/.test(aggregateId)) {
      return json(res, 400, { error: 'invalid aggregateId' });
    }
    const now = new Date().toISOString();
    const request = {
      id: randomUUID(),
      tenantId: TENANT_ID,
      agentId,
      harnessId: 'fake-harness',
      requestId: body.requestId ?? randomUUID(),
      aggregateId,
      promptHash: 'sha256-fake',
      promptPreview: String(body.prompt ?? '').slice(0, 200),
      promptTruncated: String(body.prompt ?? '').length > 200,
      prompt: String(body.prompt ?? ''),
      status: 'queued',
      createdAt: now,
      updatedAt: now,
    };
    requests.set(request.id, request);
    startSimulation(request);
    return json(res, 202, { request: requestView(request), created: true });
  }

  const eventsMatch = /^\/v1\/requests\/([^/]+)\/events$/.exec(path);
  if (eventsMatch && req.method === 'GET') {
    const request = requests.get(decodeURIComponent(eventsMatch[1]));
    if (!request) return json(res, 404, { error: 'not found' });

    res.writeHead(200, {
      'Content-Type': 'text/event-stream',
      'Cache-Control': 'no-cache, no-transform',
      Connection: 'keep-alive',
    });

    let lastStatus = '';
    let lastSeq = 0;
    const send = (event, data, id) => {
      res.write(`${id ? `id: ${id}\n` : ''}event: ${event}\ndata: ${JSON.stringify(data)}\n\n`);
    };

    const tick = () => {
      if (request.status !== lastStatus) {
        lastStatus = request.status;
        send('request', requestView(request), `${Date.now()}-${request.status}`);
      }
      if (request.progress && request.progress.seq > lastSeq) {
        lastSeq = request.progress.seq;
        send('progress', request.progress);
      }
      if (request.status === 'completed' || request.status === 'failed') {
        clearInterval(timer);
        res.end();
      }
    };

    const timer = setInterval(tick, 120);
    const keepalive = setInterval(() => res.write(': keepalive\n\n'), 15000);
    req.on('close', () => {
      clearInterval(timer);
      clearInterval(keepalive);
    });
    tick();
    return undefined;
  }

  const detailMatch = /^\/v1\/requests\/([^/]+)$/.exec(path);
  if (detailMatch && req.method === 'GET') {
    const request = requests.get(decodeURIComponent(detailMatch[1]));
    if (!request) return json(res, 404, { error: 'not found' });
    return json(res, 200, { request });
  }

  if (path === '/v1/requests' && req.method === 'GET') {
    const aggregateId = url.searchParams.get('aggregateId');
    const limit = Math.min(Number(url.searchParams.get('limit') ?? 20) || 20, 100);
    const status = url.searchParams.get('status');
    let items = [...requests.values()];
    if (aggregateId) items = items.filter((item) => item.aggregateId === aggregateId);
    if (status) items = items.filter((item) => item.status === status);
    items.sort((a, b) => (a.createdAt < b.createdAt ? 1 : -1));
    return json(res, 200, { items: items.slice(0, limit).map(requestView), nextCursor: null });
  }

  return json(res, 404, { error: 'not found' });
});

server.listen(PORT, '127.0.0.1', () => {
  console.log(`fake vela control-plane listening on http://127.0.0.1:${PORT}`);
});
