import { useState, type ReactNode } from 'react';
import { Check, ChevronDown, ChevronRight, Download, Info } from 'lucide-react';
import { cn } from 'cn';
import { downloadProducedArtifact } from '@/api/client';
import type { ProducedArtifact } from '@/api/types';
import type { Block } from '@/data/types';
import {
  artifactDisplayName,
  formatArtifactSize,
  artifactStateLabel,
  isArtifactDownloadable,
} from '@/data/vela';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from '@/components/ui/collapsible';
import { Spinner } from '@/components/ui/spinner';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import { Markdown } from './Markdown';

/* ------------------------------ 思考推理 ------------------------------ */

export function ThinkingBlock({ block }: { block: Extract<Block, { type: 'thinking' }> }) {
  const [open, setOpen] = useState(true);
  const running = block.steps.some((step) => !step.done);

  return (
    <Collapsible open={open} onOpenChange={setOpen} data-block="thinking">
      <CollapsibleTrigger asChild>
        <Button variant="ghost" size="sm" className="h-auto gap-1.5 px-0 py-0 text-sm font-medium">
          {open ? <ChevronDown className="size-4" /> : <ChevronRight className="size-4" />}
          {block.title}
          {running && <Spinner className="size-3.5 text-muted-foreground" />}
        </Button>
      </CollapsibleTrigger>

      <CollapsibleContent className="mt-1.5 flex flex-col gap-2.5 pl-1.5">
        {block.steps.map((step) => (
          <div key={step.id} className="flex gap-2">
            <span className="mt-[5px] flex size-3.5 shrink-0 items-center justify-center">
              {step.done ? (
                <Check className="size-3.5 text-[var(--chart-2)]" />
              ) : (
                <Spinner className="size-3.5 text-muted-foreground" />
              )}
            </span>
            <div className="min-w-0">
              <div className="text-sm leading-6 font-medium text-foreground">{step.title}</div>
              {step.detail && (
                <div className="text-sm leading-6 text-muted-foreground">{step.detail}</div>
              )}
            </div>
          </div>
        ))}
      </CollapsibleContent>
    </Collapsible>
  );
}

/** progress.thinking：模型推理文本（可折叠） */
export function ReasoningBlock({ block }: { block: Extract<Block, { type: 'reasoning' }> }) {
  const [open, setOpen] = useState(true);

  return (
    <Collapsible open={open} onOpenChange={setOpen} data-block="reasoning">
      <CollapsibleTrigger asChild>
        <Button variant="ghost" size="sm" className="h-auto gap-1.5 px-0 py-0 text-sm font-medium">
          {open ? <ChevronDown className="size-4" /> : <ChevronRight className="size-4" />}
          思考推理
          {!block.done && <Spinner className="size-3.5 text-muted-foreground" />}
        </Button>
      </CollapsibleTrigger>
      <CollapsibleContent className="mt-1.5 pl-1.5 text-sm leading-6 whitespace-pre-wrap text-muted-foreground">
        {block.text}
      </CollapsibleContent>
    </Collapsible>
  );
}

/* ------------------------------ 召回结果 ------------------------------ */

export function RecallBlock({ block }: { block: Extract<Block, { type: 'recall' }> }) {
  return (
    <div>
      <div className="text-xs leading-[18px] text-[var(--text-2)]">分析过程</div>
      <div className="mt-1 flex flex-wrap items-center gap-3 text-sm leading-[22px]">
        <span className="text-muted-foreground">{block.summary}</span>
        {block.items.map((item) => (
          <span key={item.label} className="text-[var(--text-2)]">
            {item.label}({item.count})
          </span>
        ))}
      </div>
      <div className="mt-1 flex flex-col">
        {block.datasets.map((dataset) => (
          <div key={dataset} className="text-xs leading-5 text-[var(--text-2)]">
            {dataset}
          </div>
        ))}
      </div>
    </div>
  );
}

/* ------------------------------ SQL ------------------------------ */

const SQL_TOKEN =
  /(--[^\n]*)|('(?:[^']|'')*')|(\b\d+(?:\.\d+)?\b)|(\b(?:SELECT|FROM|WHERE|GROUP BY|ORDER BY|BETWEEN|AND|OR|AS|DESC|ASC|LIMIT|ON|JOIN|LEFT|RIGHT|INNER|OUTER|IN|NOT|NULL|HAVING|BY)\b)|(\b(?:SUM|COUNT|AVG|MIN|MAX|LAG|LEAD|COALESCE|CAST|ROUND)\b)/gi;

function highlightSql(code: string) {
  const nodes: ReactNode[] = [];
  let last = 0;
  let match: RegExpExecArray | null;
  let key = 0;
  while ((match = SQL_TOKEN.exec(code)) !== null) {
    if (match.index > last) nodes.push(code.slice(last, match.index));
    const [token, comment, str, num, keyword, fn] = match;
    const className = comment
      ? 'text-[var(--syntax-comment)]'
      : str
        ? 'text-[var(--syntax-string)]'
        : num
          ? 'text-[var(--syntax-number)]'
          : keyword
            ? 'text-[var(--syntax-keyword)]'
            : fn
              ? 'text-[var(--syntax-function)]'
              : undefined;
    nodes.push(
      <span key={key++} className={className}>
        {token}
      </span>,
    );
    last = match.index + token.length;
  }
  if (last < code.length) nodes.push(code.slice(last));
  return nodes;
}

export function SqlBlock({ block }: { block: Extract<Block, { type: 'sql' }> }) {
  const [open, setOpen] = useState(true);
  const lines = block.code.split('\n');

  return (
    <Collapsible open={open} onOpenChange={setOpen}>
      <CollapsibleTrigger asChild>
        <Button
          variant="ghost"
          size="sm"
          className="h-[26px] gap-1.5 rounded bg-[var(--fill-1)] px-2 text-xs font-normal text-muted-foreground"
        >
          {block.label}
          {open ? <ChevronDown className="size-3.5" /> : <ChevronRight className="size-3.5" />}
        </Button>
      </CollapsibleTrigger>

      <CollapsibleContent className="mt-1.5 overflow-x-auto rounded-lg border border-border bg-card py-2">
        <pre className="m-0 font-mono text-xs leading-5 text-[var(--syntax-punctuation)]">
          {lines.map((line, index) => (
            <div key={index} className="flex px-3">
              <span className="w-[26px] shrink-0 pr-3 text-right text-[var(--syntax-comment)] select-none">
                {index + 1}
              </span>
              <span className="whitespace-pre">{highlightSql(line)}</span>
            </div>
          ))}
        </pre>
      </CollapsibleContent>
    </Collapsible>
  );
}

/* ------------------------------ 表格 ------------------------------ */

export function TableBlock({ block }: { block: Extract<Block, { type: 'table' }> }) {
  return (
    <div>
      <div className="text-sm leading-[22px] font-medium text-muted-foreground">{block.label}</div>
      <div className="mt-1.5 overflow-x-auto rounded-lg border border-border">
        <Table>
          <TableHeader>
            <TableRow className="bg-[var(--fill-1)] hover:bg-[var(--fill-1)]">
              {block.columns.map((column) => (
                <TableHead key={column} className="h-auto px-3 py-2 text-[15px] leading-6 font-medium text-foreground">
                  {column}
                </TableHead>
              ))}
            </TableRow>
          </TableHeader>
          <TableBody>
            {block.rows.map((row, rowIndex) => (
              <TableRow key={rowIndex}>
                {row.map((cell, cellIndex) => (
                  <TableCell key={cellIndex} className="px-3 py-2 text-[15px] leading-6 text-foreground/85">
                    {cell}
                  </TableCell>
                ))}
              </TableRow>
            ))}
          </TableBody>
        </Table>
      </div>
      {block.total && (
        <Button variant="link" size="sm" className="mt-1 h-auto px-0 py-0 font-mono text-xs">
          {block.total}
        </Button>
      )}
    </div>
  );
}

/* ------------------------------ 图表 ------------------------------ */

export function ChartBlock({ block }: { block: Extract<Block, { type: 'chart' }> }) {
  const width = 800;
  const height = 220;
  const padLeft = 44;
  const padRight = 16;
  const padTop = 16;
  const padBottom = 30;
  const values = block.points.map((point) => point.y);
  const min = Math.min(...values);
  const max = Math.max(...values);
  const span = max - min || 1;
  const plotW = width - padLeft - padRight;
  const plotH = height - padTop - padBottom;

  const coords = block.points.map((point, index) => {
    const cx = padLeft + (plotW * index) / Math.max(block.points.length - 1, 1);
    const cy = padTop + plotH - ((point.y - min) / span) * plotH;
    return { cx, cy, label: point.x, value: point.y };
  });

  const path = coords
    .map((c, i) => `${i === 0 ? 'M' : 'L'}${c.cx.toFixed(1)},${c.cy.toFixed(1)}`)
    .join(' ');
  const ticks = [min, min + span / 2, max];

  return (
    <div>
      <div className="text-sm leading-[22px] font-medium text-muted-foreground">{block.title}</div>
      <div className="mt-1.5 rounded-lg border border-border bg-card p-2">
        <svg
          viewBox={`0 0 ${width} ${height}`}
          className="h-auto w-full"
          role="img"
          aria-label={block.title}
        >
          {ticks.map((tick, index) => {
            const y = padTop + plotH - ((tick - min) / span) * plotH;
            return (
              <g key={index}>
                <line
                  x1={padLeft}
                  x2={width - padRight}
                  y1={y}
                  y2={y}
                  stroke="var(--border)"
                  strokeDasharray="2 3"
                />
                <text
                  x={padLeft - 8}
                  y={y + 4}
                  textAnchor="end"
                  className="fill-[var(--text-4)] text-[11px]"
                >
                  {tick.toFixed(1)}
                  {block.unit}
                </text>
              </g>
            );
          })}
          <path d={path} fill="none" stroke="var(--chart-1)" strokeWidth="1.6" strokeLinejoin="round" />
          {coords.map((c) => (
            <circle key={c.label} cx={c.cx} cy={c.cy} r="2.5" fill="var(--chart-1)" />
          ))}
          {coords.map((c) => (
            <text
              key={`x-${c.label}`}
              x={c.cx}
              y={height - 10}
              textAnchor="middle"
              className="fill-[var(--text-4)] text-[11px]"
            >
              {c.label}
            </text>
          ))}
        </svg>
      </div>
    </div>
  );
}

/* ------------------------------ 工具调用 ------------------------------ */

const TOOL_STATUS_LABEL: Record<string, string> = {
  pending: '等待中',
  running: '执行中',
  sleeping: '休眠',
  waiting: '排队',
  done: '完成',
};

/** progress.tools：工具调用列表（无参数，只有名称/状态/输出/耗时） */
export function ToolsBlock({ block }: { block: Extract<Block, { type: 'tools' }> }) {
  return (
    <div data-block="tools" role="group" aria-label="工具调用" className="flex flex-col gap-2">
      {block.tools.map((tool) => {
        const done = tool.status === 'done';
        return (
          <div key={tool.callId} className="flex gap-2">
            <span className="mt-[5px] flex size-3.5 shrink-0 items-center justify-center">
              {done ? (
                <Check className="size-3.5 text-[var(--chart-2)]" />
              ) : (
                <Spinner className="size-3.5 text-muted-foreground" />
              )}
            </span>
            <div className="min-w-0 flex-1">
              <div className="flex flex-wrap items-center gap-2">
                <span className="text-sm leading-6 font-medium text-foreground">{tool.name}</span>
                <Badge variant="secondary">{TOOL_STATUS_LABEL[tool.status] ?? tool.status}</Badge>
                {tool.elapsedMs !== undefined && (
                  <span className="text-xs leading-[18px] text-muted-foreground">
                    {tool.elapsedMs >= 1000
                      ? `${(tool.elapsedMs / 1000).toFixed(1)}s`
                      : `${tool.elapsedMs}ms`}
                  </span>
                )}
              </div>
              {tool.output && (
                <pre className="mt-1 max-h-[160px] overflow-auto rounded-lg border border-border bg-[var(--fill-1)] px-3 py-2 font-mono text-xs leading-5 whitespace-pre-wrap text-[var(--syntax-punctuation)]">
                  {tool.output}
                </pre>
              )}
              {(tool.droppedBytes || tool.droppedLines) && (
                <div className="mt-0.5 text-xs leading-[18px] text-muted-foreground">
                  输出已截断
                  {tool.droppedLines ? ` ${tool.droppedLines} 行` : ''}
                  {tool.droppedBytes ? ` ${tool.droppedBytes} 字节` : ''}
                </div>
              )}
            </div>
          </div>
        );
      })}
    </div>
  );
}

/* ------------------------------ 免责声明 / 提示 / 失败 / 分割线 ------------------------------ */

export function DisclaimerBlock({ block }: { block: Extract<Block, { type: 'disclaimer' }> }) {
  return (
    <div className="flex items-center gap-1 pl-1 text-sm leading-6 text-muted-foreground">
      <Info className="size-4 shrink-0" />
      <span>{block.text}</span>
      {block.actionLabel && (
        <Button variant="link" size="sm" className="h-auto px-1 py-0 text-sm text-muted-foreground">
          {block.actionLabel}
        </Button>
      )}
    </div>
  );
}

const FAILURE_LABEL: Record<string, string> = {
  unanswered: '未得到回答',
  unknown_submission: '提交状态未知',
  actor_failed: '执行失败',
};

/** 终态 failed：failure.kind / reason + lastError */
export function FailureBlock({ block }: { block: Extract<Block, { type: 'failure' }> }) {
  return (
    <div className="rounded-[10px] border border-destructive/30 bg-destructive/10 px-4 py-3">
      <div className="text-sm leading-[22px] font-medium text-destructive">
        {FAILURE_LABEL[block.kind] ?? block.kind}
        {block.reason ? ` · ${block.reason}` : ''}
      </div>
      {block.lastError && (
        <div className="mt-1 text-[13px] leading-5 text-muted-foreground">{block.lastError}</div>
      )}
    </div>
  );
}

/** 过程提示（排队 / 重试 / 无回答等） */
export function NoticeBlock({ block }: { block: Extract<Block, { type: 'notice' }> }) {
  const warning = block.tone === 'warning';
  return (
    <div
      className={cn(
        'flex items-center gap-1.5 rounded-lg px-3 py-2 text-[13px] leading-5',
        warning
          ? 'bg-[var(--brand-warning)]/10 text-[var(--brand-warning)]'
          : 'bg-muted text-muted-foreground',
      )}
    >
      <Info className="size-4 shrink-0" />
      <span>{block.text}</span>
    </div>
  );
}

/** 请求终态携带的 Agent 产出文件。下载经 BFF，短期签名地址不进浏览器。 */
export function ArtifactsBlock({ block }: { block: Extract<Block, { type: 'artifacts' }> }) {
  const [busy, setBusy] = useState<string | null>(null);
  const [error, setError] = useState('');

  const download = async (item: ProducedArtifact) => {
    if (busy) return;
    setBusy(item.artifact.id); setError('');
    try {
      await downloadProducedArtifact(block.requestId, item.artifact.id, artifactDisplayName(item));
    } catch (downloadError) {
      setError(downloadError instanceof Error ? downloadError.message : String(downloadError));
    } finally { setBusy(null); }
  };

  return (
    <div data-block="artifacts" className="rounded-[10px] border border-border bg-card px-4 py-3">
      <div className="text-sm font-medium text-foreground">产出文件</div>
      {error && <div role="alert" className="mt-2 text-xs leading-5 text-destructive">下载失败：{error}</div>}
      <ul className="mt-2 flex flex-col gap-2">
        {block.items.map((item) => {
          const name = artifactDisplayName(item);
          const downloadable = isArtifactDownloadable(item);
          return (
            <li key={item.artifact.id} className="flex items-center justify-between gap-3 rounded-lg bg-[var(--fill-1)] px-3 py-2">
              <div className="min-w-0">
                <div className="truncate text-[13px] leading-5 font-medium" title={name}>{name}</div>
                <div className="text-xs leading-[18px] text-muted-foreground">
                  {item.artifact.mediaType && <span>{item.artifact.mediaType} · </span>}
                  {formatArtifactSize(item.artifact.size)}
                  {!downloadable && <span> · {artifactStateLabel(item)}</span>}
                </div>
              </div>
              <Button
                variant="outline"
                size="xs"
                disabled={!downloadable || busy !== null}
                onClick={() => void download(item)}
              >
                <Download className="size-3" />
                下载
              </Button>
            </li>
          );
        })}
      </ul>
    </div>
  );
}

export function DividerWithText({ text }: { text: string }) {
  return (
    <div className="rounded-2xl py-3.5">
      <div className="flex items-center">
        <span className="h-px flex-1 bg-border" />
        <span className="px-4 text-sm leading-6 text-muted-foreground">{text}</span>
        <span className="h-px flex-1 bg-border" />
      </div>
    </div>
  );
}

/* ------------------------------ 分发 ------------------------------ */

export function BlockRenderer({ block }: { block: Block }) {
  switch (block.type) {
    case 'thinking':
      return <ThinkingBlock block={block} />;
    case 'recall':
      return <RecallBlock block={block} />;
    case 'sql':
      return <SqlBlock block={block} />;
    case 'table':
      return <TableBlock block={block} />;
    case 'chart':
      return <ChartBlock block={block} />;
    case 'answer':
      return (
        <div
          data-block="answer"
          aria-live="polite"
          aria-busy={!block.done}
          className={cn(
            'rounded-[10px] bg-[var(--fill-1)] px-6 py-2 shadow-[0_1px_2px_rgba(28,31,36,0.03)]',
            !block.done && 'animate-pulse',
          )}
        >
          <Markdown source={block.markdown} />
        </div>
      );
    case 'disclaimer':
      return <DisclaimerBlock block={block} />;
    case 'reasoning':
      return <ReasoningBlock block={block} />;
    case 'tools':
      return <ToolsBlock block={block} />;
    case 'failure':
      return <FailureBlock block={block} />;
    case 'notice':
      return <NoticeBlock block={block} />;
    case 'artifacts':
      return <ArtifactsBlock block={block} />;
    default:
      return null;
  }
}
