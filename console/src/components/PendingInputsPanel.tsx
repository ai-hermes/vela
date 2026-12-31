import { useEffect, useId, useState } from 'react';
import { Link } from 'react-router-dom';
import { AlertTriangle, Check, Clock, Send, X } from 'lucide-react';
import type { PendingInput, RunBudgetCharge, RunBudgetLimit } from '../api/types';
import {
  argumentsEditorText,
  boundedJsonText,
  buildClarificationMessageAction,
  buildRejectAction,
  buildToolApproveAction,
  childRequestPath,
  formatLastRejection,
  isActionablePendingKind,
  pendingDeadlineInfo,
  pendingInputCardMode,
  pendingInputKindMeta,
  pendingInputReadOnlyHint,
  toolApprovalEditorState,
  type PendingInputAction,
} from '../lib/pendingInputs';
import { budgetFields, buildBudgetApproveAction, formatBudgetAmount } from '../lib/runBudget';
import { formatTimestamp } from '../lib/utils';
import { Badge } from './ui/badge';
import { Button } from './ui/button';
import { Input } from './ui/input';
import { Label } from './ui/label';
import { Textarea } from './ui/textarea';

export interface PendingInputsPanelProps {
  pendingInputs: PendingInput[];
  /** True only when capabilities advertise `features.approvals === "live+decisions"`. */
  decisionsEnabled: boolean;
  /** Budget waits advertise their decision capability independently. */
  budgetDecisionsEnabled?: boolean;
  budgetCharged?: RunBudgetCharge;
  submittingId?: string | null;
  actionError?: string;
  actionNotice?: string;
  onAction: (action: PendingInputAction) => void | Promise<void>;
  /** Test/hydration override for relative deadline countdown. */
  now?: number;
}

function ArgumentsBlock({ value }: { value: unknown }) {
  if (value === undefined) return null;
  const rendered = boundedJsonText(value);
  return (
    <div className="space-y-1">
      <div className="text-xs font-medium text-muted-foreground">参数</div>
      <pre className="max-h-64 overflow-auto whitespace-pre-wrap break-words rounded-md border bg-muted/30 p-3 text-xs">
        {rendered.text || '（空）'}
      </pre>
      {rendered.truncated && (
        <div className="text-xs text-amber-800">参数较长，仅展示前部内容。</div>
      )}
    </div>
  );
}

function PendingCardHeader({ input }: { input: PendingInput }) {
  const meta = pendingInputKindMeta(input.kind);
  const title = input.name || input.summary || input.id;
  return (
    <div className="space-y-1.5">
      <div className="flex flex-wrap items-center gap-2">
        <Badge variant={meta.variant}>{meta.label}</Badge>
        <span className="break-all text-sm font-medium">{title}</span>
        <code className="rounded bg-muted px-1 text-[11px] text-muted-foreground">
          {input.kind}
        </code>
        <code className="rounded bg-muted px-1 text-[11px] text-muted-foreground">
          {input.id}
        </code>
      </div>
      {input.summary && input.summary !== title && (
        <div className="break-words text-sm text-muted-foreground">{input.summary}</div>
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

function PendingMetadata({
  input,
  now,
}: {
  input: PendingInput;
  now?: number;
}) {
  const deadline = pendingDeadlineInfo(input, now);
  const rejection = formatLastRejection(input.lastRejection);
  return (
    <>
      {deadline && (
        <div className="flex flex-wrap items-center gap-2 text-xs text-muted-foreground">
          <Clock className="h-3.5 w-3.5" />
          <span>截止时间：{formatTimestamp(deadline.timestamp)}</span>
          <span className={deadline.expired ? 'font-medium text-red-700' : ''}>
            （{deadline.countdown}）
          </span>
        </div>
      )}
      {rejection && (
        <div
          role="alert"
          className="flex items-start gap-2 rounded-md border border-amber-200 bg-amber-50 p-2.5 text-xs text-amber-900"
        >
          <AlertTriangle className="mt-0.5 h-3.5 w-3.5 shrink-0" />
          <div className="break-words">
            上次投递被拒绝：{rejection}。该待处理项仍未解决，
            {input.kind === 'tool_recovery' ? '可重新提交决策。' : '可重试或修改后提交。'}
          </div>
        </div>
      )}
    </>
  );
}

function ToolDecisionCard({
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
  const recovery = input.kind === 'tool_recovery';
  const editorId = useId();
  const reasonId = useId();
  const [editorText, setEditorText] = useState(() => recovery ? '' : argumentsEditorText(input.arguments));
  const [editorError, setEditorError] = useState('');
  const [reason, setReason] = useState('');
  const editorState = recovery ? null : toolApprovalEditorState(editorText, input.arguments);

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
    void onAction(buildRejectAction(input, reason));
  };

  return (
    <section
      aria-label={`${recovery ? '待恢复' : '待审批'}：${input.name || input.id}`}
      className="space-y-3 rounded-md border border-amber-200 bg-amber-50/40 p-3"
    >
      <PendingCardHeader input={input} />
      <PendingMetadata input={input} now={now} />
      <ArgumentsBlock value={input.arguments} />
      {recovery && (
        <p className="text-sm text-amber-900">
          工具中断前可能已产生副作用。批准后将使用已保存的参数重试一次，可能重复产生副作用。
        </p>
      )}

      <div className="space-y-1.5">
        <Label htmlFor={reasonId} className="text-xs">
          拒绝原因（可选）
        </Label>
        <Input
          id={reasonId}
          value={reason}
          onChange={(event) => setReason(event.target.value)}
          placeholder="例如：命令影响生产数据"
          disabled={busy}
        />
      </div>

      {editorState && (
        <div className="space-y-1.5">
          <Label htmlFor={editorId} className="text-xs">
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
            <div id={`${editorId}-error`} role="alert" className="text-xs text-red-700">
              {editorError}
            </div>
          )}
          {!editorError && editorState.modifiedHint && (
            <div role="status" className="flex items-center gap-1.5 text-xs font-medium text-amber-800">
              <AlertTriangle className="h-3.5 w-3.5 shrink-0" />
              {editorState.modifiedHint}
            </div>
          )}
        </div>
      )}

      <div className="flex flex-wrap items-center gap-2">
        <Button type="button" size="sm" onClick={approve} disabled={busy}>
          <Check className="h-3.5 w-3.5" />
          {submitting ? '正在批准…' : editorState?.approveLabel ?? '批准重试'}
        </Button>
        <Button type="button" size="sm" variant="destructive" onClick={reject} disabled={busy}>
          <X className="h-3.5 w-3.5" />
          {submitting ? '正在提交…' : recovery ? '拒绝重试' : '拒绝'}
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
    <section
      aria-label={`澄清回复：${input.name || input.id}`}
      className="space-y-3 rounded-md border bg-card p-3"
    >
      <PendingCardHeader input={input} />
      <PendingMetadata input={input} now={now} />
      {input.summary && (
        <div className="whitespace-pre-wrap break-words rounded-md border bg-muted/30 p-3 text-sm">
          {input.summary}
        </div>
      )}
      <ArgumentsBlock value={input.arguments} />
      <div className="space-y-1.5">
        <Label htmlFor={textId} className="text-xs">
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
          <div id={`${textId}-error`} role="alert" className="text-xs text-red-700">
            {localError}
          </div>
        )}
      </div>
      <div>
        <Button type="button" size="sm" onClick={send} disabled={busy}>
          <Send className="h-3.5 w-3.5" />
          {submitting ? '正在发送…' : '发送回复'}
        </Button>
      </div>
    </section>
  );
}

function BudgetPendingCard({
  input,
  charged,
  decisionsEnabled,
  busy,
  submitting,
  now,
  onAction,
}: {
  input: PendingInput;
  charged?: RunBudgetCharge;
  decisionsEnabled: boolean;
  busy: boolean;
  submitting: boolean;
  now: number;
  onAction: PendingInputsPanelProps['onAction'];
}) {
  const formId = useId();
  const [reason, setReason] = useState('');
  const [values, setValues] = useState<Partial<Record<keyof RunBudgetLimit, string>>>({});
  const [error, setError] = useState('');
  const fields = budgetFields(input.arguments);

  return (
    <section aria-label={`预算续批 ${input.id}`} className="space-y-3 rounded-md border border-amber-200 bg-amber-50/40 p-3">
      <PendingCardHeader input={input} />
      <PendingMetadata input={input} now={now} />
      <form className="space-y-3" onSubmit={(event) => {
        event.preventDefault();
        if (!decisionsEnabled || !fields || busy) return;
        const result = buildBudgetApproveAction(input, fields, values);
        setError(result.ok ? '' : result.error);
        if (result.ok) void onAction(result.action);
      }}>
        {fields?.map(({ key, charge, label, unit, limited, current, ceiling, minimum }) => (
          <div key={key} className="space-y-1.5 rounded-md border bg-background p-3 text-sm">
            <p className="font-medium">{label}{limited && ' · 受限'}</p>
            <p>已消耗 {formatBudgetAmount(key, charged?.[charge])} / 当前上限 {formatBudgetAmount(key, current)}</p>
            <p>固定上界 {formatBudgetAmount(key, ceiling)}</p>
            {ceiling > current && (
              <p>最小新上限 {formatBudgetAmount(key, Math.max(current + 1, minimum))}（至少增加 {formatBudgetAmount(key, Math.max(1, minimum - current))}）</p>
            )}
            {decisionsEnabled && ceiling > current && (
              <>
                <Label htmlFor={`${formId}-${key}`}>
                  {label}新绝对上限（{unit}{minimum <= current && '，可选'}）
                </Label>
                <Input id={`${formId}-${key}`} inputMode="numeric" disabled={busy} value={values[key] ?? ''}
                  onChange={(event) => {
                    setValues({ ...values, [key]: event.target.value });
                    setError('');
                  }} />
              </>
            )}
          </div>
        )) ?? <p className="text-sm text-muted-foreground">当前等待缺少有效的预算边界，无法批准续批。</p>}
        {decisionsEnabled && (
          <>
            <div className="space-y-1.5">
              <Label htmlFor={`${formId}-reason`} className="text-xs">拒绝原因（可选）</Label>
              <Input id={`${formId}-reason`} value={reason} disabled={busy}
                onChange={(event) => setReason(event.target.value)} />
            </div>
            {error && <p role="alert" className="text-sm text-red-700">{error}</p>}
            <div className="flex flex-wrap items-center gap-2">
              {fields && <Button type="submit" size="sm" disabled={busy}>批准新上限</Button>}
              <Button type="button" variant="outline" size="sm" disabled={busy}
                onClick={() => {
                  setError('');
                  void onAction(buildRejectAction(input, reason));
                }}>
                拒绝续批
              </Button>
              {submitting && <span role="status" className="text-sm text-muted-foreground">正在提交…</span>}
            </div>
          </>
        )}
      </form>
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
  const childPath = childRequestPath(input.childRequestId);
  const hint = pendingInputReadOnlyHint(input.kind, decisionsEnabled);
  return (
    <section aria-label={`待处理输入（只读）：${input.id}`} className="space-y-3 rounded-md border p-3">
      <PendingCardHeader input={input} />
      <PendingMetadata input={input} now={now} />
      {input.summary && (
        <div className="whitespace-pre-wrap break-words rounded-md border bg-muted/30 p-3 text-sm">
          {input.summary}
        </div>
      )}
      <ArgumentsBlock value={input.arguments} />
      <div className="rounded-md border border-dashed bg-muted/20 p-2.5 text-xs text-muted-foreground">
        {hint}
      </div>
      {childPath && (
        <div className="text-sm">
          <Link
            to={childPath}
            className="font-medium text-primary underline underline-offset-4"
          >
            查看子请求 {input.childRequestId}
          </Link>
        </div>
      )}
    </section>
  );
}

/**
 * Render pending-input cards whenever pendingInputs exists. Decision controls
 * require the capability for the corresponding wait kind.
 */
export function PendingInputsPanel({
  pendingInputs,
  decisionsEnabled,
  budgetDecisionsEnabled = false,
  budgetCharged,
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
    <section aria-label="待处理输入" className="space-y-3">
      <div className="flex flex-wrap items-center gap-2">
        <h3 className="text-sm font-medium">待处理输入</h3>
        <Badge variant="warning">{pendingInputs.length}</Badge>
        {hasActionableInputs && !decisionsEnabled && <Badge variant="outline">只读</Badge>}
      </div>
      {hasActionableInputs && !decisionsEnabled && (
        <div className="rounded-md border border-dashed bg-muted/20 p-2.5 text-xs text-muted-foreground">
          未检测到控制台决策能力（需要 features.approvals = "live+decisions"），待处理卡片仅供查看。
        </div>
      )}
      {actionError && (
        <div
          role="alert"
          aria-live="assertive"
          className="rounded-md border border-red-200 bg-red-50 p-3 text-sm text-red-800"
        >
          {actionError}
        </div>
      )}
      {actionNotice && (
        <div
          role="status"
          aria-live="polite"
          className="rounded-md border border-amber-200 bg-amber-50 p-3 text-sm text-amber-900"
        >
          {actionNotice}
        </div>
      )}
      <div className="space-y-3">
        {pendingInputs.map((input) => {
          const submitting = submittingId === input.id;
          if (input.kind === 'budget') {
            return (
              <BudgetPendingCard
                key={input.id}
                input={input}
                charged={budgetCharged}
                decisionsEnabled={budgetDecisionsEnabled}
                busy={busy}
                submitting={submitting}
                now={displayNow}
                onAction={onAction}
              />
            );
          }
          if (pendingInputCardMode(input.kind, decisionsEnabled) === 'actions') {
            if (input.kind === 'tool_approval' || input.kind === 'tool_recovery') {
              return (
                <ToolDecisionCard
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
