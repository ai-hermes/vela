import { useState, type ReactNode } from 'react';
import { Check, ChevronDown, ChevronRight, Info, Loader2 } from 'lucide-react';
import type { Block } from '@/data/types';
import { Markdown } from './Markdown';
import { cn } from '@/lib/utils';

/* ------------------------------ 思考推理 ------------------------------ */

export function ThinkingBlock({ block }: { block: Extract<Block, { type: 'thinking' }> }) {
  const [open, setOpen] = useState(true);
  const running = block.steps.some((step) => !step.done);

  return (
    <div>
      <button
        type="button"
        onClick={() => setOpen((value) => !value)}
        aria-expanded={open}
        className="flex items-center gap-[6px] text-[14px] leading-[22px] font-medium text-[#0c0d0e] transition-colors hover:text-[#2563eb]"
      >
        {open ? <ChevronDown className="h-4 w-4" /> : <ChevronRight className="h-4 w-4" />}
        <span>{block.title}</span>
        {running && <Loader2 className="h-3.5 w-3.5 animate-spin text-[#5f6672]" />}
      </button>

      {open && (
        <div className="mt-[6px] flex flex-col gap-[10px] pl-[6px]">
          {block.steps.map((step) => (
            <div key={step.id} className="flex gap-[8px]">
              <span className="mt-[5px] flex h-[14px] w-[14px] shrink-0 items-center justify-center">
                {step.done ? (
                  <Check className="h-3.5 w-3.5 text-[#046c3c]" />
                ) : (
                  <Loader2 className="h-3.5 w-3.5 animate-spin text-[#5f6672]" />
                )}
              </span>
              <div className="min-w-0">
                <div className="text-[14px] leading-[24px] font-medium text-[#161718]">
                  {step.title}
                </div>
                {step.detail && (
                  <div className="text-[14px] leading-[24px] text-[#5f6672]">{step.detail}</div>
                )}
              </div>
            </div>
          ))}
        </div>
      )}
    </div>
  );
}

/* ------------------------------ 召回结果 ------------------------------ */

export function RecallBlock({ block }: { block: Extract<Block, { type: 'recall' }> }) {
  return (
    <div>
      <div className="text-[12px] leading-[18px] text-[#42464e]">分析过程</div>
      <div className="mt-[4px] flex flex-wrap items-center gap-[12px] text-[14px] leading-[22px]">
        <span className="text-[#5f6672]">{block.summary}</span>
        {block.items.map((item) => (
          <span key={item.label} className="text-[#42464e]">
            {item.label}({item.count})
          </span>
        ))}
      </div>
      <div className="mt-[4px] flex flex-col">
        {block.datasets.map((dataset) => (
          <div key={dataset} className="text-[12px] leading-[20px] text-[#42464e]">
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
      ? 'text-[#5f6672]'
      : str
        ? 'text-[#2f7d32]'
        : num
          ? 'text-[#8a5a00]'
          : keyword
            ? 'text-[#a626a4]'
            : fn
              ? 'text-[#2456d6]'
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
    <div>
      <button
        type="button"
        onClick={() => setOpen((value) => !value)}
        aria-expanded={open}
        className="inline-flex h-[26px] items-center gap-[6px] rounded-[4px] bg-[#fafafa] px-[8px] text-[12px] leading-[26px] text-[#5f6672] transition-colors hover:bg-[#f1f3f5]"
      >
        <span>{block.label}</span>
        {open ? <ChevronDown className="h-3.5 w-3.5" /> : <ChevronRight className="h-3.5 w-3.5" />}
      </button>

      {open && (
        <div className="mt-[6px] overflow-x-auto rounded-[8px] border border-[#e3e5eb] bg-white py-[8px]">
          <pre className="vs-sql m-0">
            {lines.map((line, index) => (
              <div key={index} className="flex px-[12px]">
                <span className="w-[26px] shrink-0 pr-[12px] text-right text-[#5f6672] select-none">
                  {index + 1}
                </span>
                <span className="whitespace-pre">{highlightSql(line)}</span>
              </div>
            ))}
          </pre>
        </div>
      )}
    </div>
  );
}

/* ------------------------------ 表格 ------------------------------ */

export function TableBlock({ block }: { block: Extract<Block, { type: 'table' }> }) {
  return (
    <div>
      <div className="text-[14px] leading-[22px] font-medium text-[#5f6672]">{block.label}</div>
      <div className="mt-[6px] overflow-x-auto rounded-[8px] border border-[#e3e5eb]">
        <table className="w-full border-collapse text-[15px] leading-[24px]">
          <thead>
            <tr className="border-b border-[#e3e5eb] bg-[#fafbfc]">
              {block.columns.map((column) => (
                <th key={column} className="px-[12px] py-[8px] text-left font-medium text-black">
                  {column}
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            {block.rows.map((row, rowIndex) => (
              <tr
                key={rowIndex}
                className="border-b border-[#e3e5eb] transition-colors last:border-b-0 hover:bg-[#f6f8fa]"
              >
                {row.map((cell, cellIndex) => (
                  <td key={cellIndex} className="px-[12px] py-[8px] text-black/85">
                    {cell}
                  </td>
                ))}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      {block.total && (
        <button
          type="button"
          className="mt-[6px] font-mono text-[12px] leading-[20px] text-[#21252c] hover:text-[#2563eb]"
        >
          {block.total}
        </button>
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
      <div className="text-[14px] leading-[22px] font-medium text-[#5f6672]">{block.title}</div>
      <div className="mt-[6px] rounded-[8px] border border-[#e3e5eb] bg-white p-[8px]">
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
                  stroke="#e3e5eb"
                  strokeDasharray="2 3"
                />
                <text
                  x={padLeft - 8}
                  y={y + 4}
                  textAnchor="end"
                  className="fill-[#666d77] text-[11px]"
                >
                  {tick.toFixed(1)}
                  {block.unit}
                </text>
              </g>
            );
          })}
          <path d={path} fill="none" stroke="#2563eb" strokeWidth="1.6" strokeLinejoin="round" />
          {coords.map((c) => (
            <circle key={c.label} cx={c.cx} cy={c.cy} r="2.5" fill="#2563eb" />
          ))}
          {coords.map((c) => (
            <text
              key={`x-${c.label}`}
              x={c.cx}
              y={height - 10}
              textAnchor="middle"
              className="fill-[#666d77] text-[11px]"
            >
              {c.label}
            </text>
          ))}
        </svg>
      </div>
    </div>
  );
}

/* ------------------------------ 免责声明 / 分割线 ------------------------------ */

export function DisclaimerBlock({ block }: { block: Extract<Block, { type: 'disclaimer' }> }) {
  return (
    <div className="flex items-center gap-[4px] pl-[4px] text-[14px] leading-[24px] text-[#5f6672]">
      <Info className="h-4 w-4 shrink-0" />
      <span>{block.text}</span>
      {block.actionLabel && (
        <button type="button" className="ml-[8px] text-[#5f6672] underline-offset-2 hover:underline">
          {block.actionLabel}
        </button>
      )}
    </div>
  );
}

export function DividerWithText({ text }: { text: string }) {
  return (
    <div className="rounded-[16px] py-[14px]">
      <div className="flex items-center">
        <span className="h-px flex-1 bg-[#e3e5eb]" />
        <span className="px-[16px] text-[14px] leading-[24px] text-[#5f6672]">{text}</span>
        <span className="h-px flex-1 bg-[#e3e5eb]" />
      </div>
    </div>
  );
}

/* ------------------------------ Vela 接入新增块 ------------------------------ */

/** progress.thinking：模型推理文本（可折叠） */
export function ReasoningBlock({ block }: { block: Extract<Block, { type: 'reasoning' }> }) {
  const [open, setOpen] = useState(true);
  return (
    <div data-block="reasoning">
      <button
        type="button"
        onClick={() => setOpen((value) => !value)}
        aria-expanded={open}
        className="flex items-center gap-[6px] text-[14px] leading-[22px] font-medium text-[#0c0d0e] transition-colors hover:text-[#2563eb]"
      >
        {open ? <ChevronDown className="h-4 w-4" /> : <ChevronRight className="h-4 w-4" />}
        <span>思考推理</span>
        {!block.done && <Loader2 className="h-3.5 w-3.5 animate-spin text-[#5f6672]" />}
      </button>
      {open && (
        <div className="mt-[6px] pl-[6px] text-[14px] leading-[24px] whitespace-pre-wrap text-[#5f6672]">
          {block.text}
        </div>
      )}
    </div>
  );
}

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
    <div data-block="tools" role="group" aria-label="工具调用" className="flex flex-col gap-[8px]">
      {block.tools.map((tool) => {
        const done = tool.status === 'done';
        return (
          <div key={tool.callId} className="flex gap-[8px]">
            <span className="mt-[5px] flex h-[14px] w-[14px] shrink-0 items-center justify-center">
              {done ? (
                <Check className="h-3.5 w-3.5 text-[#046c3c]" />
              ) : (
                <Loader2 className="h-3.5 w-3.5 animate-spin text-[#5f6672]" />
              )}
            </span>
            <div className="min-w-0 flex-1">
              <div className="flex flex-wrap items-center gap-[8px]">
                <span className="text-[14px] leading-[24px] font-medium text-[#161718]">
                  {tool.name}
                </span>
                <span className="vs-tag">{TOOL_STATUS_LABEL[tool.status] ?? tool.status}</span>
                {tool.elapsedMs !== undefined && (
                  <span className="text-[12px] leading-[18px] text-[#666d77]">
                    {tool.elapsedMs >= 1000
                      ? `${(tool.elapsedMs / 1000).toFixed(1)}s`
                      : `${tool.elapsedMs}ms`}
                  </span>
                )}
              </div>
              {tool.output && (
                <pre className="mt-[4px] max-h-[160px] overflow-auto rounded-[8px] border border-[#e3e5eb] bg-[#fafafa] px-[12px] py-[8px] font-mono text-[12px] leading-[20px] whitespace-pre-wrap text-[#383a42]">
                  {tool.output}
                </pre>
              )}
              {(tool.droppedBytes || tool.droppedLines) && (
                <div className="mt-[2px] text-[12px] leading-[18px] text-[#666d77]">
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

const FAILURE_LABEL: Record<string, string> = {
  unanswered: '未得到回答',
  unknown_submission: '提交状态未知',
  actor_failed: '执行失败',
};

/** 终态 failed：failure.kind / reason + lastError */
export function FailureBlock({ block }: { block: Extract<Block, { type: 'failure' }> }) {
  return (
    <div className="rounded-[10px] border border-[#f9c8c1] bg-[#fff5f3] px-[16px] py-[12px]">
      <div className="text-[14px] leading-[22px] font-medium text-[#b42318]">
        {FAILURE_LABEL[block.kind] ?? block.kind}
        {block.reason ? ` · ${block.reason}` : ''}
      </div>
      {block.lastError && (
        <div className="mt-[4px] text-[13px] leading-[20px] text-[#5f6672]">{block.lastError}</div>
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
        'flex items-center gap-[6px] rounded-[8px] px-[12px] py-[8px] text-[13px] leading-[20px]',
        warning ? 'bg-[#fff8e6] text-[#8a5a00]' : 'bg-[#f1f3f5] text-[#5f6672]',
      )}
    >
      <Info className="h-4 w-4 shrink-0" />
      <span>{block.text}</span>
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
          className={cn('vs-answer-card', !block.done && 'animate-pulse')}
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
    default:
      return null;
  }
}
