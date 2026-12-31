import { useCallback, useEffect, useRef, useState, type ReactNode } from 'react';
import { Link, useParams } from 'react-router-dom';
import { ArrowLeft, Ban, Check, Copy, RefreshCw } from 'lucide-react';
import {
  ApiError,
  cancelRequest,
  getRequest,
  getRequestCapabilities,
  submitRequestInput,
} from '../api/client';
import {
  isTerminalStatus,
  type CancelState,
  type Request as VelaRequest,
} from '../api/types';
import { useAuthStore } from '../stores/auth';
import { errorMessage, formatTimestamp } from '../lib/utils';
import {
  isApprovalsDecisionsEnabled,
  parentRequestPath,
  shouldShowWaitingIndicator,
  submitPendingInputAction,
  type IdempotencyKeyState,
  type PendingInputAction,
} from '../lib/pendingInputs';
import {
  REQUEST_POLL_INTERVAL_MS,
  createPollController,
  createRequestLoadGuard,
} from '../lib/requestPolling';
import { TokenRequired } from '../components/TokenRequired';
import { StatusBadge } from '../components/StatusBadge';
import { ToolCallsPanel, useRequestToolCalls } from '../components/ToolCallsPanel';
import { CallbackDeliveriesPanel } from '../components/CallbackDeliveriesPanel';
import { ChildRequestsPanel } from '../components/ChildRequestsPanel';
import { PendingInputsPanel } from '../components/PendingInputsPanel';
import { ProducedArtifactsPanel } from '../components/ProducedArtifactsPanel';
import { Badge } from '../components/ui/badge';
import { Button } from '../components/ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '../components/ui/card';

const TOOL_HISTORY_REFRESH_EVERY_POLLS = 3;

function CopyButton({ value, label = '复制' }: { value: string; label?: string }) {
  const [copied, setCopied] = useState(false);
  const copy = async () => {
    try {
      await navigator.clipboard.writeText(value);
      setCopied(true);
      window.setTimeout(() => setCopied(false), 1500);
    } catch {
      setCopied(false);
    }
  };
  return (
    <Button type="button" size="sm" variant="outline" onClick={() => void copy()}>
      {copied ? <Check className="h-3.5 w-3.5" /> : <Copy className="h-3.5 w-3.5" />}
      {copied ? '已复制' : label}
    </Button>
  );
}

function formatResult(result: unknown): string {
  try {
    return JSON.stringify(result, null, 2);
  } catch {
    return String(result);
  }
}

function cancelStateLabel(state: CancelState | string): string {
  switch (state) {
    case 'settled':
      return '请求已处于终态（settled）';
    case 'aborted':
      return '已受理取消（aborted），Actor 正在协作停止';
    case 'already_placed':
      return '取消已登记（already_placed），Actor 正在协作停止';
    default:
      return `取消状态：${state}`;
  }
}

function Field({ label, children }: { label: string; children: ReactNode }) {
  return (
    <div className="grid gap-1 sm:grid-cols-[160px_1fr] sm:items-start">
      <div className="text-xs text-muted-foreground">{label}</div>
      <div className="break-all text-sm">{children}</div>
    </div>
  );
}

export function RequestDetailPage() {
  const tenantSession = useAuthStore((s) => s.tenantSession);
  const authLoading = useAuthStore((s) => s.loading);
  const tenantId = tenantSession?.tenantId ?? '';
  const { id = '' } = useParams();
  const [requestState, setRequestState] = useState<{ request: VelaRequest; silent?: boolean } | null>(null);
  const request = requestState?.request ?? null;
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState('');
  const [notFound, setNotFound] = useState(false);
  const [cancelling, setCancelling] = useState(false);
  const [cancelError, setCancelError] = useState('');
  const [cancelState, setCancelState] = useState<CancelState | null>(null);
  const [cancelSupported, setCancelSupported] = useState(false);
  const [approvalDecisionsEnabled, setApprovalDecisionsEnabled] = useState(false);
  const [submittingInputId, setSubmittingInputId] = useState<string | null>(null);
  const [pendingActionError, setPendingActionError] = useState('');
  const [pendingActionNotice, setPendingActionNotice] = useState('');
  const pendingKeyRef = useRef<IdempotencyKeyState | null>(null);
  const loadGuardRef = useRef(createRequestLoadGuard());
  const toolHistory = useRequestToolCalls(request?.id);
  const lastToolRefreshRequestRef = useRef<{
    id: string;
    polls: number;
    terminal: boolean;
  } | null>(null);
  // Mark the active route id during render so an in-flight load for the
  // previous request cannot apply after navigation, before effects run.
  loadGuardRef.current.setActiveId(id);

  useEffect(() => {
    if (!requestState) {
      lastToolRefreshRequestRef.current = null;
      return;
    }
    const { request, silent } = requestState;
    const terminal = isTerminalStatus(request.status);
    const previous = lastToolRefreshRequestRef.current;
    const sameRequest = previous?.id === request.id;
    const polls = silent && sameRequest
      ? (previous.polls + 1) % TOOL_HISTORY_REFRESH_EVERY_POLLS
      : 0;
    lastToolRefreshRequestRef.current = { id: request.id, polls, terminal };
    if (!sameRequest || previous.terminal || (!terminal && polls !== 0)) return;
    void toolHistory.reload({ background: silent, force: terminal });
  }, [requestState, toolHistory.reload]);

  const load = useCallback(
    async (signal?: AbortSignal, options: { silent?: boolean } = {}) => {
      if (!tenantId || !id) return;
      const silent = options.silent === true;
      const token = loadGuardRef.current.next(id);
      if (!silent) {
        setLoading(true);
        setError('');
        setNotFound(false);
      }
      try {
        const response = await getRequest(id);
        if (signal?.aborted || !loadGuardRef.current.isCurrent(token)) return;
        setRequestState({ request: response.request, silent });
      } catch (err) {
        if (signal?.aborted || !loadGuardRef.current.isCurrent(token)) return;
        if (err instanceof DOMException && err.name === 'AbortError') return;
        // Background polling keeps the last good snapshot on transient errors.
        if (silent) return;
        setRequestState(null);
        if (err instanceof ApiError && err.status === 404) {
          setNotFound(true);
        } else {
          setError(errorMessage(err));
        }
      } finally {
        if (!silent && !signal?.aborted && loadGuardRef.current.isCurrent(token)) {
          setLoading(false);
        }
      }
    },
    [tenantId, id],
  );

  useEffect(() => {
    setRequestState(null);
    setCancelError('');
    setCancelState(null);
    setPendingActionError('');
    setPendingActionNotice('');
    setSubmittingInputId(null);
    pendingKeyRef.current = null;
    const controller = new AbortController();
    void load(controller.signal);
    return () => controller.abort();
  }, [load]);

  const requestId = request?.id;
  const requestStatus = request?.status;
  useEffect(() => {
    setCancelSupported(false);
    setApprovalDecisionsEnabled(false);
    if (!requestId || requestStatus !== 'admitted') return;
    const controller = new AbortController();
    void getRequestCapabilities(requestId, controller.signal)
      .then((response) => {
        if (controller.signal.aborted) return;
        const cancel = response.capabilities?.features?.cancel;
        setCancelSupported(cancel === true || cancel === 'cooperative' || cancel === 'abort');
        setApprovalDecisionsEnabled(isApprovalsDecisionsEnabled(response.capabilities));
      })
      .catch(() => {
        // Capability discovery is best-effort: missing/failed capabilities keep
        // pending cards read-only (fail closed), never break the page.
        if (!controller.signal.aborted) {
          setCancelSupported(false);
          setApprovalDecisionsEnabled(false);
        }
      });
    return () => controller.abort();
  }, [requestId, requestStatus]);

  const shouldPoll = requestStatus !== undefined && !isTerminalStatus(requestStatus);
  useEffect(() => {
    if (!shouldPoll || loading) return;
    const controller = new AbortController();
    const poller = createPollController({
      intervalMs: REQUEST_POLL_INTERVAL_MS,
      isActive: () => !controller.signal.aborted,
      poll: () => load(controller.signal, { silent: true }),
    });
    poller.start();
    return () => {
      controller.abort();
      poller.stop();
    };
  }, [shouldPoll, loading, load]);

  const onPendingInputAction = async (action: PendingInputAction) => {
    if (!request || submittingInputId) return;
    const actionRequestId = request.id;
    setSubmittingInputId(action.input.id);
    setPendingActionError('');
    setPendingActionNotice('');
    try {
      const outcome = await submitPendingInputAction({
        action,
        keyState: pendingKeyRef.current,
        submit: (body) => submitRequestInput(actionRequestId, body),
        refresh: () => load(),
      });
      if (!loadGuardRef.current.isActive(actionRequestId)) return;
      pendingKeyRef.current = outcome.keyState;
      if (!outcome.refreshed && outcome.response?.request) {
        setRequestState({ request: outcome.response.request });
      }
      if (outcome.error) setPendingActionError(outcome.error);
      if (outcome.notice) setPendingActionNotice(outcome.notice);
    } finally {
      if (loadGuardRef.current.isActive(actionRequestId)) setSubmittingInputId(null);
    }
  };

  const onCancel = async () => {
    if (!request || cancelling) return;
    setCancelling(true);
    setCancelError('');
    setCancelState(null);
    try {
      const response = await cancelRequest(request.id);
      setCancelState(response.cancel.state);
      await load();
    } catch (err) {
      if (err instanceof DOMException && err.name === 'AbortError') return;
      setCancelError(errorMessage(err));
    } finally {
      setCancelling(false);
    }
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
    return <TokenRequired hint="登录后可查看请求详情（含完整 prompt）。" />;
  }

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <Button variant="outline" size="sm" onClick={() => window.history.back()}>
          <ArrowLeft className="h-4 w-4" />
          返回
        </Button>
        <Link to="/requests" className="text-sm text-muted-foreground underline underline-offset-4">
          返回请求列表
        </Link>
      </div>

      {loading && !request && !error && !notFound && (
        <Card>
          <CardContent className="py-10 text-center text-sm text-muted-foreground">
            正在加载请求详情…
          </CardContent>
        </Card>
      )}

      {notFound && (
        <Card>
          <CardContent className="space-y-3 py-10 text-center text-sm">
            <div className="text-muted-foreground">未找到请求（404）：{id}</div>
            <Link to="/requests" className="underline underline-offset-4">
              返回请求列表
            </Link>
          </CardContent>
        </Card>
      )}

      {error && (
        <Card>
          <CardContent className="space-y-3 py-6 text-sm">
            <div className="rounded-md border border-red-200 bg-red-50 p-3 text-red-800">
              加载请求详情失败：{error}
            </div>
            <Button size="sm" variant="outline" onClick={() => void load()}>
              重试
            </Button>
          </CardContent>
        </Card>
      )}

      {request && (
        <Card>
          <CardHeader className="flex-row items-start justify-between gap-4">
            <div className="space-y-1.5">
              <CardTitle className="flex flex-wrap items-center gap-2">
                请求详情
                <StatusBadge status={request.status} />
                {shouldShowWaitingIndicator(request) && (
                  <Badge variant="warning">等待输入</Badge>
                )}
              </CardTitle>
              <CardDescription>
                通过 <code>GET /v1/requests/{request.id}</code> 获取，仅详情接口返回完整 prompt。
              </CardDescription>
            </div>
            <div className="flex flex-wrap items-center gap-2">
              {request.status === 'admitted' && cancelSupported && (
                <Button
                  size="sm"
                  variant="destructive"
                  onClick={() => void onCancel()}
                  disabled={cancelling || loading || submittingInputId !== null}
                >
                  <Ban className="h-4 w-4" />
                  {cancelling ? '正在取消…' : '取消请求'}
                </Button>
              )}
              <Button
                size="sm"
                variant={isTerminalStatus(request.status) ? 'outline' : 'default'}
                onClick={() => void load()}
                disabled={loading || cancelling || submittingInputId !== null}
              >
                <RefreshCw className={`h-4 w-4 ${loading ? 'animate-spin' : ''}`} />
                刷新
              </Button>
            </div>
          </CardHeader>
          <CardContent className="space-y-5">
            {cancelError && (
              <div className="rounded-md border border-red-200 bg-red-50 p-3 text-sm text-red-800">
                取消请求失败：{cancelError}
              </div>
            )}
            {cancelState && (
              <div className="rounded-md border border-amber-200 bg-amber-50 p-3 text-sm text-amber-900">
                {cancelStateLabel(cancelState)}。终态会异步更新，可稍后点击“刷新”查看。
              </div>
            )}
            {pendingActionError && (
              <div
                role="alert"
                aria-live="assertive"
                className="rounded-md border border-red-200 bg-red-50 p-3 text-sm text-red-800"
              >
                {pendingActionError}
              </div>
            )}
            {pendingActionNotice && (
              <div
                role="status"
                aria-live="polite"
                className="rounded-md border border-amber-200 bg-amber-50 p-3 text-sm text-amber-900"
              >
                {pendingActionNotice}
              </div>
            )}
            {request.pendingInputs && request.pendingInputs.length > 0 && (
              <PendingInputsPanel
                pendingInputs={request.pendingInputs}
                decisionsEnabled={approvalDecisionsEnabled}
                submittingId={submittingInputId}
                onAction={onPendingInputAction}
              />
            )}
            <div className="space-y-2 rounded-md border p-4">
              <Field label="id">
                <code className="rounded bg-muted px-1 text-xs">{request.id}</code>
              </Field>
              <Field label="requestId">
                <code className="rounded bg-muted px-1 text-xs">{request.requestId}</code>
              </Field>
              <Field label="agentId">
                <code className="rounded bg-muted px-1 text-xs">{request.agentId}</code>
              </Field>
              <Field label="aggregateId">
                <code className="rounded bg-muted px-1 text-xs">{request.aggregateId}</code>
              </Field>
              {request.parentRequestId && (
                <Field label="parentRequestId">
                  <Link
                    to={parentRequestPath(request.parentRequestId) ?? '#'}
                    className="break-all font-mono text-xs underline underline-offset-4"
                  >
                    {request.parentRequestId}
                  </Link>
                </Field>
              )}
              <Field label="status">
                <StatusBadge status={request.status} />
              </Field>
              <Field label="createdAt">{formatTimestamp(request.createdAt)}</Field>
              <Field label="updatedAt">{formatTimestamp(request.updatedAt)}</Field>
              <Field label="actorSubmissionId">
                {request.actorSubmissionId !== undefined ? (
                  <code className="rounded bg-muted px-1 text-xs">{request.actorSubmissionId}</code>
                ) : (
                  '—'
                )}
              </Field>
              <Field label="lastError">
                {request.lastError ? (
                  <span className="break-words text-red-700">{request.lastError}</span>
                ) : (
                  '—'
                )}
              </Field>
            </div>

            {!isTerminalStatus(request.status) && (
              <div className="rounded-md border border-amber-200 bg-amber-50 p-3 text-sm text-amber-900">
                {request.status === 'queued'
                  ? `等待调度${request.lastError ? `：${request.lastError}` : ''}`
                  : shouldShowWaitingIndicator(request)
                    ? '请求正在等待输入或审批；处理后状态会继续推进，可点击“刷新”更新。'
                    : '已投递到 Actor，等待回答。可点击“刷新”更新状态。'}
              </div>
            )}

            <div className="space-y-2">
              <div className="flex items-center justify-between gap-2">
                <div className="text-sm font-medium">Prompt</div>
                {request.prompt !== undefined && <CopyButton value={request.prompt} label="复制 prompt" />}
              </div>
              {request.prompt !== undefined ? (
                <pre className="max-h-96 overflow-auto whitespace-pre-wrap break-words rounded-md border bg-muted/30 p-4 text-sm">
                  {request.prompt}
                </pre>
              ) : (
                <div className="rounded-md border border-dashed bg-muted/30 p-4 text-sm text-muted-foreground">
                  服务端未返回完整 prompt（仅详情接口返回）。
                </div>
              )}
            </div>

            {request.status === 'completed' && (
              <div className="space-y-2">
                <div className="text-sm font-medium">Answer</div>
                {request.answer ? (
                  <div className="space-y-2">
                    <div className="flex flex-wrap items-center gap-2 text-xs text-muted-foreground">
                      {request.answer.provider && (
                        <span className="rounded bg-muted px-1.5 py-0.5">
                          provider: {request.answer.provider}
                        </span>
                      )}
                      {request.answer.model && (
                        <span className="rounded bg-muted px-1.5 py-0.5">
                          model: {request.answer.model}
                        </span>
                      )}
                    </div>
                    <pre className="max-h-96 overflow-auto whitespace-pre-wrap break-words rounded-md border bg-muted/40 p-4 text-sm">
                      {request.answer.text || '（没有文本内容）'}
                    </pre>
                  </div>
                ) : (
                  <div className="rounded-md border border-dashed bg-muted/30 p-4 text-sm text-muted-foreground">
                    已完成但没有可展示的答案
                  </div>
                )}
              </div>
            )}

            {request.status === 'failed' && (
              <div className="space-y-2">
                <div className="text-sm font-medium">Failure</div>
                <div className="space-y-2 rounded-md border border-red-200 bg-red-50 p-4 text-sm text-red-900">
                  {request.failure ? (
                    <>
                      <div>
                        kind：<code className="rounded bg-red-100 px-1">{request.failure.kind}</code>
                      </div>
                      {request.failure.reason && (
                        <div>
                          reason：
                          <code className="rounded bg-red-100 px-1">{request.failure.reason}</code>
                        </div>
                      )}
                    </>
                  ) : (
                    <div>服务端未返回 failure 详情</div>
                  )}
                  {request.lastError && <div className="break-words">lastError：{request.lastError}</div>}
                </div>
              </div>
            )}

            {request.producedArtifacts && request.producedArtifacts.length > 0 && (
              <ProducedArtifactsPanel artifacts={request.producedArtifacts} />
            )}

            {request.result !== undefined && (
              <details className="rounded-md border bg-muted/20 p-3 text-xs">
                <summary className="cursor-pointer text-muted-foreground">
                  原始 result（仅诊断，UI 不解析）
                </summary>
                <pre className="mt-2 max-h-80 overflow-auto whitespace-pre-wrap break-words rounded bg-background/60 p-3">
                  {formatResult(request.result)}
                </pre>
              </details>
            )}
          </CardContent>
        </Card>
      )}

      {request?.id === id && (
        <ChildRequestsPanel
          key={`${tenantId}:${id}`}
          request={request}
          toolHistory={toolHistory}
        />
      )}

      {request && <CallbackDeliveriesPanel requestId={request.id} />}

      {request && <ToolCallsPanel history={toolHistory} />}
    </div>
  );
}
