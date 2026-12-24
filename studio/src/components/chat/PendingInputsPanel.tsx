import { useEffect, useId, useRef, useState } from 'react';
import { AlertTriangle, Check, Clock, Send, X } from 'lucide-react';
import type { PendingInput } from '@/api/types';
import { getRequestCapabilities, submitRequestInput } from '@/api/client';
import type { Block } from '@/data/types';
import {
  argumentsEditorText,
  boundedJsonText,
  buildClarificationMessageAction,
  buildToolApproveAction,
  buildToolRejectAction,
  createCapabilityLoadGuard,
  formatLastRejection,
  isActionablePendingKind,
  isApprovalsDecisionsEnabled,
  pendingDeadlineInfo,
  pendingInputCardMode,
  pendingInputKindMeta,
  pendingInputReadOnlyHint,
  pendingInputsCapabilityIdentity,
  submitPendingInputAction,
  toolApprovalEditorState,
  type IdempotencyKeyState,
  type PendingInputAction,
} from '@/data/pending-inputs';
import { formatTimestamp } from '@/data/vela';
import { useChatStore } from '@/stores/chat';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import { Textarea } from '@/components/ui/textarea';

export interface PendingInputsPanelProps {
  pendingInputs: PendingInput[];
  /** True only when capabilities advertise `features.approvals === "live+decisions"`. */
  decisionsEnabled: boolean;
  submittingId?: string | null;
  actionError?: string;
  actionNotice?: string;
  onAction: (action: PendingInputAction) => void | Promise<void>;
  /** Test/hydration override for relative deadline countdown. */
  now?: number;
}

function KindBadge({ kind }: { kind: PendingInput['kind'] }) {
  const meta = pendingInputKindMeta(kind);
  if (meta.tone === 'warning') {
    return (
      <Badge
        variant="outline"
        className="border-[var(--status-warning)]/30 bg-[var(--status-warning)]/10 text-[var(--status-warning)]"
      >
        {meta.label}
      </Badge>
    );
  }
  return <Badge variant={meta.variant}>{meta.label}</Badge>;
}

function ArgumentsBlock({ value }: { value: unknown }) {
  if (value === undefined) return null;
  const rendered = boundedJsonText(value);
  return (
    <div className="space-y-1">
      <div className="text-xs font-medium text-muted-foreground">参数</div>
      <pre className="max-h-64 overflow-auto rounded-lg border border-border bg-[var(--fill-1)] p-3 font-mono text-xs leading-5 whitespace-pre-wrap break-words">
        {rendered.text || '（空）'}
      </pre>
      {rendered.truncated && (
        <div className="text-xs text-[var(--status-warning)]">参数较长，仅展示前部内容。</div>
      )}
    </div>
  );
}

function PendingCardHeader({ input }: { input: PendingInput }) {
  const title = input.name || input.summary || input.id;
  return (
    <div className="space-y-1.5">
      <div className="flex flex-wrap items-center gap-2">
        <KindBadge kind={input.kind} />
        <span className="break-all text-sm font-medium text-foreground">{title}</span>
        <code className="rounded bg-muted px-1 text-[11px] text-muted-foreground">{input.kind}</code>
        <code className="rounded bg-muted px-1 text-[11px] text-muted-foreground">{input.id}</code>
      </div>
      {input.summary && input.summary !== title && (
        <div className="break-words text-sm leading-6 text-muted-foreground">{input.summary}</div>
      )}
      {(input.callId || input.name) && (
        <div className="flex flex-wrap gap-3 text-xs text-muted-foreground">
          {input.callId && (
            <span>
              callId：<code className="rounded bg-muted px-1">{input.callId}</code>
            </span>
          )}
          {input.name && input.name !== title && <span>name：{input.name}</span>}
        </div>
      )}
    </div>
  );
}

function PendingMetadata({ input, now }: { input: PendingInput; now?: number }) {
  const deadline = pendingDeadlineInfo(input, now);
  const rejection = formatLastRejection(input.lastRejection);
  return (
    <>
      {deadline && (
        <div className="flex flex-wrap items-center gap-2 text-xs text-muted-foreground">
          <Clock className="size-3.5" />
          <span>截止时间：{formatTimestamp(deadline.timestamp)}</span>
          <span className={deadline.expired ? 'font-medium text-destructive' : ''}>
            （{deadline.countdown}）
          </span>
        </div>
      )}
      {rejection && (
        <div
          role="alert"
          className="flex items-start gap-2 rounded-lg border border-[var(--status-warning)]/30 bg-[var(--status-warning)]/10 p-2.5 text-xs text-[var(--status-warning)]"
        >
          <AlertTriangle className="mt-0.5 size-3.5 shrink-0" />
          <div className="break-words">
            上次投递被拒绝：{rejection}。该待处理项仍未解决，可重试或修改后提交。
          </div>
        </div>
      )}
    </>
  );
}

function ToolApprovalCard({
  input,
  busy,
  submitting,
  now,
  onAction,
}: {
  input: PendingInput;
  busy: boolean;
  submitting: boolean;
  now?: number;
  onAction: (action: PendingInputAction) => void | Promise<void>;
}) {
  const editorId = useId();
  const reasonId = useId();
  const [editorText, setEditorText] = useState(() => argumentsEditorText(input.arguments));
  const [editorError, setEditorError] = useState('');
  const [reason, setReason] = useState('');
  const editorState = toolApprovalEditorState(editorText, input.arguments);

  const approve = () => {
    if (busy) return;
    const built = buildToolApproveAction(input, editorText);
    if (!built.ok) {
      setEditorError(built.error);
      return;
    }
    setEditorError('');
    void onAction(built.action);
  };

  const reject = () => {
    if (busy) return;
    setEditorError('');
    void onAction(buildToolRejectAction(input, reason));
  };

  return (
    <section
      aria-label={`待审批：${input.name || input.id}`}
      className="space-y-3 rounded-xl border border-[var(--status-warning)]/30 bg-[var(--status-warning)]/5 p-3"
    >
      <PendingCardHeader input={input} />
      <PendingMetadata input={input} now={now} />
      <ArgumentsBlock value={input.arguments} />

      <div className="space-y-1.5">
        <Label htmlFor={reasonId} className="text-xs text-muted-foreground">
          拒绝原因（可选）
        </Label>
        <Input
          id={reasonId}
          value={reason}
          onChange={(event) => setReason(event.target.value)}
          placeholder="例如：命令影响生产数据"
          disabled={busy}
          className="h-8"
        />
      </div>

      <div className="space-y-1.5">
        <Label htmlFor={editorId} className="text-xs text-muted-foreground">
          修改参数后批准（可选，JSON 对象）
        </Label>
        <Textarea
          id={editorId}
          value={editorText}
          onChange={(event) => {
            setEditorText(event.target.value);
            if (editorError) setEditorError('');
          }}
          className="font-mono text-xs"
          aria-invalid={editorError ? true : undefined}
          aria-describedby={editorError ? `${editorId}-error` : undefined}
          disabled={busy}
        />
        {editorError && (
          <div id={`${editorId}-error`} role="alert" className="text-xs text-destructive">
            {editorError}
          </div>
        )}
        {!editorError && editorState.modifiedHint && (
          <div role="status" className="flex items-center gap-1.5 text-xs font-medium text-[var(--status-warning)]">
            <AlertTriangle className="size-3.5 shrink-0" />
            {editorState.modifiedHint}
          </div>
        )}
      </div>

      <div className="flex flex-wrap items-center gap-2">
        <Button type="button" size="sm" onClick={approve} disabled={busy}>
          <Check className="size-3.5" />
          {submitting ? '正在批准…' : editorState.approveLabel}
        </Button>
        <Button type="button" size="sm" variant="destructive" onClick={reject} disabled={busy}>
          <X className="size-3.5" />
          {submitting ? '正在提交…' : '拒绝'}
        </Button>
      </div>
    </section>
  );
}

function ClarificationCard({
  input,
  busy,
  submitting,
  now,
  onAction,
}: {
  input: PendingInput;
  busy: boolean;
  submitting: boolean;
  now?: number;
  onAction: (action: PendingInputAction) => void | Promise<void>;
}) {
  const textId = useId();
  const [text, setText] = useState('');
  const [localError, setLocalError] = useState('');

  const send = () => {
    if (busy) return;
    const built = buildClarificationMessageAction(input, text);
    if (!built.ok) {
      setLocalError(built.error);
      return;
    }
    setLocalError('');
    void onAction(built.action);
  };

  return (
    <section aria-label={`澄清回复：${input.name || input.id}`} className="space-y-3 rounded-xl border border-border bg-card p-3">
      <PendingCardHeader input={input} />
      <PendingMetadata input={input} now={now} />
      {input.summary && (
        <div className="rounded-lg border border-border bg-[var(--fill-1)] p-3 text-sm leading-6 whitespace-pre-wrap break-words">
          {input.summary}
        </div>
      )}
      <ArgumentsBlock value={input.arguments} />
      <div className="space-y-1.5">
        <Label htmlFor={textId} className="text-xs text-muted-foreground">
          回复内容
        </Label>
        <Textarea
          id={textId}
          value={text}
          onChange={(event) => {
            setText(event.target.value);
            if (localError) setLocalError('');
          }}
          placeholder="输入对模型澄清问题的回复"
          disabled={busy}
          aria-invalid={localError ? true : undefined}
          aria-describedby={localError ? `${textId}-error` : undefined}
        />
        {localError && (
          <div id={`${textId}-error`} role="alert" className="text-xs text-destructive">
            {localError}
          </div>
        )}
      </div>
      <div>
        <Button type="button" size="sm" onClick={send} disabled={busy}>
          <Send className="size-3.5" />
          {submitting ? '正在发送…' : '发送回复'}
        </Button>
      </div>
    </section>
  );
}

function ReadOnlyPendingCard({
  input,
  now,
  decisionsEnabled,
}: {
  input: PendingInput;
  now?: number;
  decisionsEnabled: boolean;
}) {
  const hint = pendingInputReadOnlyHint(input.kind, decisionsEnabled);
  return (
    <section aria-label={`待处理输入（只读）：${input.id}`} className="space-y-3 rounded-xl border border-border p-3">
      <PendingCardHeader input={input} />
      <PendingMetadata input={input} now={now} />
      {input.summary && (
        <div className="rounded-lg border border-border bg-[var(--fill-1)] p-3 text-sm leading-6 whitespace-pre-wrap break-words">
          {input.summary}
        </div>
      )}
      <ArgumentsBlock value={input.arguments} />
      <div className="rounded-lg border border-dashed border-border bg-muted/40 p-2.5 text-xs leading-5 text-muted-foreground">
        {hint}
      </div>
      {input.childRequestId && (
        <div className="text-xs text-muted-foreground">
          子请求：<code className="rounded bg-muted px-1">{input.childRequestId}</code>
        </div>
      )}
    </section>
  );
}

export function PendingInputsPanel({
  pendingInputs,
  decisionsEnabled,
  submittingId,
  actionError,
  actionNotice,
  onAction,
  now,
}: PendingInputsPanelProps) {
  const [clock, setClock] = useState(() => now ?? Date.now());
  useEffect(() => {
    if (now !== undefined) return;
    const timer = window.setInterval(() => setClock(Date.now()), 30000);
    return () => window.clearInterval(timer);
  }, [now]);

  if (pendingInputs.length === 0) return null;
  const busy = submittingId !== null && submittingId !== undefined;
  const displayNow = now ?? clock;
  const hasActionableInputs = pendingInputs.some((input) => isActionablePendingKind(input.kind));
  return (
    <section aria-label="待处理输入" className="space-y-3" data-block="pending-inputs">
      <div className="flex flex-wrap items-center gap-2">
        <h3 className="text-sm font-medium text-foreground">待处理输入</h3>
        <Badge
          variant="outline"
          className="border-[var(--status-warning)]/30 bg-[var(--status-warning)]/10 text-[var(--status-warning)]"
        >
          {pendingInputs.length}
        </Badge>
        {hasActionableInputs && !decisionsEnabled && <Badge variant="outline">只读</Badge>}
      </div>
      {hasActionableInputs && !decisionsEnabled && (
        <div className="rounded-lg border border-dashed border-border bg-muted/40 p-2.5 text-xs leading-5 text-muted-foreground">
          未检测到决策能力（需要 features.approvals = "live+decisions"），审批/澄清卡片仅只读展示。
        </div>
      )}
      {actionError && (
        <div
          role="alert"
          aria-live="assertive"
          className="rounded-lg border border-destructive/30 bg-destructive/10 p-3 text-sm text-destructive"
        >
          {actionError}
        </div>
      )}
      {actionNotice && (
        <div
          role="status"
          aria-live="polite"
          className="rounded-lg border border-[var(--status-warning)]/30 bg-[var(--status-warning)]/10 p-3 text-sm text-[var(--status-warning)]"
        >
          {actionNotice}
        </div>
      )}
      <div className="space-y-3">
        {pendingInputs.map((input) => {
          const submitting = submittingId === input.id;
          if (pendingInputCardMode(input.kind, decisionsEnabled) === 'actions') {
            if (input.kind === 'tool_approval') {
              return (
                <ToolApprovalCard
                  key={input.id}
                  input={input}
                  busy={busy}
                  submitting={submitting}
                  now={displayNow}
                  onAction={onAction}
                />
              );
            }
            if (input.kind === 'clarification') {
              return (
                <ClarificationCard
                  key={input.id}
                  input={input}
                  busy={busy}
                  submitting={submitting}
                  now={displayNow}
                  onAction={onAction}
                />
              );
            }
          }
          return (
            <ReadOnlyPendingCard
              key={input.id}
              input={input}
              now={displayNow}
              decisionsEnabled={decisionsEnabled}
            />
          );
        })}
      </div>
    </section>
  );
}

/**
 * Chat block renderer for a request's pendingInputs. Capability discovery is
 * best-effort and fails closed (read-only); decisions require
 * `features.approvals === "live+decisions"`.
 */
export function PendingInputsBlock({ block }: { block: Extract<Block, { type: 'pendingInputs' }> }) {
  const [decisionsEnabled, setDecisionsEnabled] = useState(false);
  const [submittingId, setSubmittingId] = useState<string | null>(null);
  const [actionError, setActionError] = useState('');
  const [actionNotice, setActionNotice] = useState('');
  const keyStateRef = useRef<IdempotencyKeyState | null>(null);
  const capabilityGuardRef = useRef(createCapabilityLoadGuard());
  const capabilityIdentity = pendingInputsCapabilityIdentity(block);
  const hasActionableInputs = block.inputs.some((input) => isActionablePendingKind(input.kind));

  useEffect(() => {
    const guard = capabilityGuardRef.current;
    setDecisionsEnabled(false);
    setActionError('');
    setActionNotice('');
    setSubmittingId(null);
    keyStateRef.current = null;
    if (!hasActionableInputs) {
      guard.invalidate();
      return;
    }
    const controller = new AbortController();
    const token = guard.next(capabilityIdentity);
    void getRequestCapabilities(block.requestId, controller.signal)
      .then((response) => {
        if (controller.signal.aborted || !guard.isCurrent(token)) return;
        setDecisionsEnabled(isApprovalsDecisionsEnabled(response.capabilities));
      })
      .catch(() => {
        if (controller.signal.aborted || !guard.isCurrent(token)) return;
        setDecisionsEnabled(false);
      });
    return () => {
      controller.abort();
      guard.invalidate();
    };
  }, [block.requestId, capabilityIdentity, hasActionableInputs]);

  // 确保等待中的请求进入轮询（SSE 之外的第二条刷新通道）。
  useEffect(() => {
    void useChatStore.getState().refreshRequest(block.requestId).catch(() => undefined);
  }, [block.requestId, capabilityIdentity]);

  const onAction = async (action: PendingInputAction) => {
    if (submittingId) return;
    setSubmittingId(action.input.id);
    setActionError('');
    setActionNotice('');
    try {
      const outcome = await submitPendingInputAction({
        action,
        keyState: keyStateRef.current,
        submit: (body) => submitRequestInput(block.requestId, body),
        refresh: async () => {
          await useChatStore.getState().refreshRequest(block.requestId);
        },
      });
      keyStateRef.current = outcome.keyState;
      if (outcome.queued) useChatStore.getState().markAwaitingQueuedDelivery(block.requestId);
      if (outcome.error) setActionError(outcome.error);
      if (outcome.notice) setActionNotice(outcome.notice);
    } finally {
      setSubmittingId(null);
    }
  };

  return (
    <PendingInputsPanel
      pendingInputs={block.inputs}
      decisionsEnabled={decisionsEnabled}
      submittingId={submittingId}
      actionError={actionError}
      actionNotice={actionNotice}
      onAction={onAction}
    />
  );
}
