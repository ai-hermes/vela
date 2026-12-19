import { useEffect, useRef, useState, type FormEvent } from 'react';
import { Loader2, Play, RotateCcw } from 'lucide-react';
import { submitRequest, getRequest } from '../api/client';
import { streamRequestEvents } from '../api/sse';
import {
  isTerminalStatus,
  isValidAggregateId,
  type ProgressSnapshot,
  type ProgressTool,
  type Request as VelaRequest,
} from '../api/types';
import { useAuthStore } from '../stores/auth';
import { useAgentsStore } from '../stores/agents';
import { usePlaygroundStore } from '../stores/playground';
import { errorMessage, formatTimestamp } from '../lib/utils';
import { TokenRequired } from '../components/TokenRequired';
import { StatusBadge } from '../components/StatusBadge';
import { Button } from '../components/ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '../components/ui/card';
import { Input } from '../components/ui/input';
import { Label } from '../components/ui/label';
import { Select } from '../components/ui/select';
import { Textarea } from '../components/ui/textarea';

function sleep(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    const timer = window.setTimeout(resolve, ms);
    signal.addEventListener(
      'abort',
      () => {
        window.clearTimeout(timer);
        reject(new DOMException('Aborted', 'AbortError'));
      },
      { once: true },
    );
  });
}

function formatElapsed(ms: number): string {
  if (ms < 1000) return `${Math.round(ms)}ms`;
  return `${(ms / 1000).toFixed(1)}s`;
}

function ToolRow({ tool }: { tool: ProgressTool }) {
  const droppedBytes = tool.droppedBytes ?? 0;
  const droppedLines = tool.droppedLines ?? 0;
  const truncated = droppedBytes > 0 || droppedLines > 0;
  return (
    <div className="rounded-md border bg-muted/20 p-2 text-xs">
      <div className="flex flex-wrap items-center gap-2">
        <span className="font-medium">{tool.name || tool.callId}</span>
        <span className="rounded bg-muted px-1.5 py-0.5 text-muted-foreground">{tool.status}</span>
        {typeof tool.elapsedMs === 'number' && (
          <span className="text-muted-foreground">{formatElapsed(tool.elapsedMs)}</span>
        )}
      </div>
      {tool.output && (
        <pre className="mt-1.5 max-h-40 overflow-auto whitespace-pre-wrap break-words rounded bg-background/60 p-2 text-xs">
          {tool.output}
        </pre>
      )}
      {truncated && (
        <div className="mt-1 text-[11px] text-amber-700">
          输出已截断
          {droppedBytes > 0 ? `（丢弃 ${droppedBytes} 字节` : '（'}
          {droppedBytes > 0 && droppedLines > 0 ? '，' : ''}
          {droppedLines > 0 ? `丢弃 ${droppedLines} 行` : ''}
          ）
        </div>
      )}
    </div>
  );
}

function ProgressPanel({ progress }: { progress: ProgressSnapshot }) {
  const { state, thinking, text, tools } = progress;
  const waiting = state === 'waiting';
  const hasThinking = Boolean(thinking);
  const hasText = Boolean(text);
  const hasTools = tools.length > 0;
  if (!waiting && !hasThinking && !hasText && !hasTools) return null;

  return (
    <div className="space-y-3 rounded-md border bg-muted/10 p-3">
      <div className="flex items-center gap-2 text-xs text-muted-foreground">
        <Loader2 className="h-3 w-3 animate-spin" />
        <span>实时进度</span>
        {state && <span className="rounded bg-muted px-1.5 py-0.5">{state}</span>}
      </div>

      {waiting && (
        <div className="rounded-md border border-amber-200 bg-amber-50 p-3 text-sm text-amber-900">
          已排队，等待前一条请求完成
        </div>
      )}

      {hasThinking && (
        <div className="space-y-1">
          <div className="text-xs text-muted-foreground">思考过程</div>
          <pre className="max-h-48 overflow-auto whitespace-pre-wrap break-words rounded-md border bg-background/60 p-3 text-xs">
            {thinking}
          </pre>
        </div>
      )}

      {hasText && (
        <div className="space-y-1">
          <div className="text-xs text-muted-foreground">生成中</div>
          <pre className="max-h-64 overflow-auto whitespace-pre-wrap break-words rounded-md border bg-background/60 p-3 text-sm">
            {text}
          </pre>
        </div>
      )}

      {hasTools && (
        <div className="space-y-1.5">
          <div className="text-xs text-muted-foreground">工具调用</div>
          <div className="space-y-1.5">
            {tools.map((tool, index) => (
              <ToolRow key={tool.callId || `${tool.name}-${index}`} tool={tool} />
            ))}
          </div>
        </div>
      )}
    </div>
  );
}

function AnswerPanel({ request }: { request: VelaRequest }) {
  if (request.status !== 'completed') return null;
  if (!request.answer) {
    return (
      <div className="rounded-md border border-dashed bg-muted/30 p-4 text-sm text-muted-foreground">
        已完成但没有可展示的答案
      </div>
    );
  }
  const { text, provider, model } = request.answer;
  return (
    <div className="space-y-3">
      <div className="flex flex-wrap items-center gap-2 text-xs text-muted-foreground">
        <span>答案</span>
        {provider && <span className="rounded bg-muted px-1.5 py-0.5">provider: {provider}</span>}
        {model && <span className="rounded bg-muted px-1.5 py-0.5">model: {model}</span>}
      </div>
      <pre className="max-h-96 overflow-auto whitespace-pre-wrap break-words rounded-md border bg-muted/40 p-4 text-sm">
        {text || '（没有文本内容）'}
      </pre>
    </div>
  );
}

function FailurePanel({ request }: { request: VelaRequest }) {
  if (request.status !== 'failed') return null;
  return (
    <div className="space-y-2 rounded-md border border-red-200 bg-red-50 p-4 text-sm text-red-900">
      <div className="font-medium">请求失败</div>
      {request.failure ? (
        <div className="space-y-1">
          <div>
            failure.kind：<code className="rounded bg-red-100 px-1">{request.failure.kind}</code>
          </div>
          {request.failure.reason && (
            <div>
              failure.reason：<code className="rounded bg-red-100 px-1">{request.failure.reason}</code>
            </div>
          )}
        </div>
      ) : (
        <div>服务端未返回 failure 详情</div>
      )}
      {request.lastError && (
        <div>
          lastError：<span className="break-words">{request.lastError}</span>
        </div>
      )}
    </div>
  );
}

export function PlaygroundPage() {
  const tenantSession = useAuthStore((s) => s.tenantSession);
  const authLoading = useAuthStore((s) => s.loading);
  const tenantId = tenantSession?.tenantId ?? '';
  const agents = useAgentsStore((s) => s.agents);
  const agentsLoading = useAgentsStore((s) => s.loading);
  const agentsError = useAgentsStore((s) => s.error);
  const loadAgents = useAgentsStore((s) => s.load);
  const resetAgents = useAgentsStore((s) => s.reset);

  const request = usePlaygroundStore((s) => s.request);
  const progress = usePlaygroundStore((s) => s.progress);
  const created = usePlaygroundStore((s) => s.created);
  const submitting = usePlaygroundStore((s) => s.submitting);
  const following = usePlaygroundStore((s) => s.following);
  const error = usePlaygroundStore((s) => s.error);
  const followError = usePlaygroundStore((s) => s.followError);
  const setRequest = usePlaygroundStore((s) => s.setRequest);
  const setProgress = usePlaygroundStore((s) => s.setProgress);
  const setCreated = usePlaygroundStore((s) => s.setCreated);
  const setSubmitting = usePlaygroundStore((s) => s.setSubmitting);
  const setFollowing = usePlaygroundStore((s) => s.setFollowing);
  const setError = usePlaygroundStore((s) => s.setError);
  const setFollowError = usePlaygroundStore((s) => s.setFollowError);
  const reset = usePlaygroundStore((s) => s.reset);

  const [agentId, setAgentId] = useState('');
  const [prompt, setPrompt] = useState('');
  const [aggregateId, setAggregateId] = useState('');
  const abortRef = useRef<AbortController | null>(null);
  const lastSeqRef = useRef(0);
  const [live, setLive] = useState(false);

  useEffect(() => {
    if (tenantId) {
      void loadAgents();
    } else {
      resetAgents();
    }
  }, [tenantId, loadAgents, resetAgents]);

  useEffect(() => {
    return () => {
      abortRef.current?.abort();
    };
  }, []);

  useEffect(() => {
    if (agentId || agents.length === 0) return;
    const preferred = agents.find((a) => a.isDefault && a.enabled) ?? agents.find((a) => a.enabled) ?? agents[0];
    if (preferred) setAgentId(preferred.id);
  }, [agents, agentId]);

  const poll = async (id: string, signal: AbortSignal) => {
    for (;;) {
      if (signal.aborted) return;
      const response = await getRequest(id);
      setRequest(response.request);
      if (isTerminalStatus(response.request.status)) return;
      await sleep(1000, signal);
    }
  };

  const follow = async (id: string) => {
    abortRef.current?.abort();
    const controller = new AbortController();
    abortRef.current = controller;
    setFollowing(true);
    setFollowError('');
    setLive(true);
    let lastEventId: string | undefined;
    let sseError: unknown = null;

    const openStream = (resume?: string) =>
      streamRequestEvents({
        requestId: id,
        lastEventId: resume,
        signal: controller.signal,
        onEvent: (next, eventId) => {
          if (eventId) lastEventId = eventId;
          setRequest(next);
        },
        onProgress: (p) => {
          if (p.seq <= lastSeqRef.current) return;
          lastSeqRef.current = p.seq;
          setProgress(p);
        },
      });

    try {
      await openStream();
      const latest = usePlaygroundStore.getState().request;
      if (
        !controller.signal.aborted &&
        latest &&
        !isTerminalStatus(latest.status) &&
        lastEventId
      ) {
        await openStream(lastEventId);
      }
    } catch (err) {
      sseError = err;
    }

    if (controller.signal.aborted) return;
    const latest = usePlaygroundStore.getState().request;
    if (latest && isTerminalStatus(latest.status)) {
      setLive(false);
      setFollowing(false);
      return;
    }

    setLive(false);
    setFollowError(
      sseError
        ? `SSE 不可用（${errorMessage(sseError)}），切换为轮询`
        : 'SSE 流已结束，切换为轮询',
    );
    try {
      await poll(id, controller.signal);
    } catch (err) {
      if (!controller.signal.aborted) setFollowError(errorMessage(err));
    } finally {
      if (!controller.signal.aborted) {
        setLive(false);
        setFollowing(false);
      }
    }
  };

  const onSubmit = async (event: FormEvent) => {
    event.preventDefault();
    setError('');
    setFollowError('');
    if (!tenantSession) {
      setError('请先登录 tenant');
      return;
    }
    if (!agentId) {
      setError('请选择 Agent');
      return;
    }
    const trimmedPrompt = prompt.trim();
    if (!trimmedPrompt) {
      setError('请输入 prompt');
      return;
    }
    const trimmedAggregate = aggregateId.trim();
    if (trimmedAggregate && !isValidAggregateId(trimmedAggregate)) {
      setError(
        'aggregateId 必须是 DNS-1123 label：1..63 位小写字母、数字或 -，且以字母或数字开头/结尾',
      );
      return;
    }

    setSubmitting(true);
    setCreated(null);
    setProgress(null);
    lastSeqRef.current = 0;
    try {
      const response = await submitRequest(agentId, {
        prompt: trimmedPrompt,
        aggregateId: trimmedAggregate || undefined,
      });
      setRequest(response.request);
      setCreated(response.created);
      void follow(response.request.id);
    } catch (err) {
      setError(errorMessage(err));
    } finally {
      setSubmitting(false);
    }
  };

  const onReset = () => {
    abortRef.current?.abort();
    lastSeqRef.current = 0;
    setLive(false);
    reset();
    setPrompt('');
  };

  if (authLoading) {
    return (
      <Card>
        <CardContent className="py-10 text-center text-sm text-muted-foreground">
          正在恢复会话…
        </CardContent>
      </Card>
    );
  }

  if (!tenantSession) {
    return <TokenRequired hint="登录后即可选择 Agent 并提交请求。" />;
  }

  const pendingHint =
    request?.status === 'queued'
      ? request.lastError || '已持久化，等待调度到 Actor'
      : request?.status === 'admitted'
        ? '已持久化投递到 Actor，等待回答'
        : '';

  return (
    <div className="grid gap-6 lg:grid-cols-2">
      <Card>
        <CardHeader>
          <CardTitle>Playground</CardTitle>
          <CardDescription>提交请求并通过 SSE 跟进状态直到终态。</CardDescription>
        </CardHeader>
        <CardContent>
          <form className="space-y-4" onSubmit={onSubmit}>
            <div className="space-y-1.5">
              <Label htmlFor="agent">Agent</Label>
              <Select
                id="agent"
                value={agentId}
                onChange={(e) => setAgentId(e.target.value)}
                disabled={agentsLoading || agents.length === 0}
              >
                {agents.length === 0 && <option value="">暂无可用 Agent</option>}
                {agents.map((agent) => (
                  <option key={agent.id} value={agent.id}>
                    {agent.name}
                    {agent.isDefault ? '（默认）' : ''}
                    {agent.enabled ? '' : '（已禁用）'}
                  </option>
                ))}
              </Select>
              {agentsLoading && (
                <p className="text-xs text-muted-foreground">正在加载 Agent 列表…</p>
              )}
              {agentsError && (
                <p className="text-xs text-red-600">
                  加载 Agent 失败：{agentsError}{' '}
                  <button
                    type="button"
                    className="underline"
                    onClick={() => void loadAgents()}
                  >
                    重试
                  </button>
                </p>
              )}
              {!agentsLoading && !agentsError && agents.length === 0 && (
                <p className="text-xs text-muted-foreground">当前租户没有已注册的 Agent。</p>
              )}
            </div>

            <div className="space-y-1.5">
              <Label htmlFor="prompt">Prompt</Label>
              <Textarea
                id="prompt"
                className="min-h-40"
                placeholder="输入要发送给 Agent 的 prompt"
                value={prompt}
                onChange={(e) => setPrompt(e.target.value)}
              />
              <p className="text-xs text-muted-foreground">最长 64 KiB。</p>
            </div>

            <div className="space-y-1.5">
              <Label htmlFor="aggregateId">aggregateId（可选）</Label>
              <Input
                id="aggregateId"
                placeholder="留空 = default"
                value={aggregateId}
                onChange={(e) => setAggregateId(e.target.value)}
              />
              <p className="text-xs text-muted-foreground">
                DNS-1123 label：1..63 位小写字母、数字或 -，以字母或数字开头/结尾，不能包含大写、点、下划线。留空使用
                default。
              </p>
            </div>

            {error && (
              <div className="rounded-md border border-red-200 bg-red-50 p-3 text-sm text-red-800">
                {error}
              </div>
            )}

            <div className="flex items-center gap-2">
              <Button type="submit" disabled={submitting || !agentId}>
                {submitting ? <Loader2 className="h-4 w-4 animate-spin" /> : <Play className="h-4 w-4" />}
                提交请求
              </Button>
              <Button type="button" variant="outline" onClick={onReset} disabled={!request}>
                <RotateCcw className="h-4 w-4" />
                重置
              </Button>
            </div>
          </form>
        </CardContent>
      </Card>

      <Card>
        <CardHeader>
          <CardTitle>请求状态</CardTitle>
          <CardDescription>状态快照来自 SSE（或轮询回退），不解析 raw result。</CardDescription>
        </CardHeader>
        <CardContent>
          {!request ? (
            <div className="rounded-md border border-dashed p-6 text-center text-sm text-muted-foreground">
              提交请求后这里会显示 requestId、状态与答案。
            </div>
          ) : (
            <div className="space-y-4">
              <div className="grid gap-2 text-sm">
                <div className="flex flex-wrap items-center gap-2">
                  <span className="text-muted-foreground">status：</span>
                  <StatusBadge status={request.status} />
                  {following && (
                    <span className="inline-flex items-center gap-1 text-xs text-muted-foreground">
                      <Loader2 className="h-3 w-3 animate-spin" /> 跟进中
                    </span>
                  )}
                  {created !== null && (
                    <span className="text-xs text-muted-foreground">
                      {created ? '新建请求' : '幂等复用已有请求'}
                    </span>
                  )}
                </div>
                <div className="break-all">
                  <span className="text-muted-foreground">id：</span>
                  <code className="rounded bg-muted px-1 text-xs">{request.id}</code>
                </div>
                <div className="break-all">
                  <span className="text-muted-foreground">requestId：</span>
                  <code className="rounded bg-muted px-1 text-xs">{request.requestId}</code>
                </div>
                <div>
                  <span className="text-muted-foreground">agentId：</span>
                  <code className="rounded bg-muted px-1 text-xs">{request.agentId}</code>
                </div>
                <div>
                  <span className="text-muted-foreground">aggregateId：</span>
                  <code className="rounded bg-muted px-1 text-xs">{request.aggregateId}</code>
                </div>
                <div className="text-xs text-muted-foreground">
                  createdAt：{formatTimestamp(request.createdAt)} · updatedAt：
                  {formatTimestamp(request.updatedAt)}
                </div>
              </div>

              {live && !isTerminalStatus(request.status) && progress && (
                <ProgressPanel progress={progress} />
              )}

              {pendingHint && (
                <div className="rounded-md border border-amber-200 bg-amber-50 p-3 text-sm text-amber-900">
                  {request.status === 'queued' ? '等待调度' : '运行中'}：{pendingHint}
                </div>
              )}

              {followError && (
                <div className="rounded-md border border-amber-200 bg-amber-50 p-3 text-xs text-amber-900">
                  {followError}
                </div>
              )}

              <AnswerPanel request={request} />
              <FailurePanel request={request} />

              {request.promptPreview && (
                <div className="space-y-1">
                  <div className="text-xs text-muted-foreground">
                    prompt 预览{request.promptTruncated ? '（已截断，前 200 runes）' : ''}
                  </div>
                  <div className="rounded-md border bg-muted/30 p-3 text-xs whitespace-pre-wrap break-words">
                    {request.promptPreview}
                  </div>
                </div>
              )}
            </div>
          )}
        </CardContent>
      </Card>
    </div>
  );
}
