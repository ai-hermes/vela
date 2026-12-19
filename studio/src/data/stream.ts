import type { Block, ThinkingStep } from './types';

/**
 * 模拟 SSE 事件流（演示数据用）。真实接入时把 `mockStream` 换成
 * `fetch('/api/v1/requests', { method: 'POST' })` + ReadableStream 解析即可，
 * 事件形状保持一致（block / step / delta / done）。
 */
export type StreamEvent =
  | { type: 'block'; block: Block }
  | { type: 'step'; blockId: string; step: ThinkingStep }
  | { type: 'step-done'; blockId: string; stepId: string }
  | { type: 'delta'; blockId: string; delta: string }
  | { type: 'block-done'; blockId: string }
  | { type: 'done' };

function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(new DOMException('Aborted', 'AbortError'));
      return;
    }
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    function onAbort() {
      clearTimeout(timer);
      reject(new DOMException('Aborted', 'AbortError'));
    }
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}

function buildAnswer(prompt: string): string {
  const topic = prompt.trim().slice(0, 24);
  return `基于对「${topic}」的分析，结论如下：

## 核心结论

已完成指标检索与口径确认，整体表现稳定，结构性问题集中在少数维度。

### 主要发现

- 头部维度贡献 **62%** 的量级，环比 +3.1pp
- 长尾维度效率下滑，环比 -1.4pp
- 异常点集中在最近 3 天，建议优先排查

| 维度 | 本期 | 环比 |
| --- | --- | --- |
| 头部 | 62.0% | +3.1pp |
| 中部 | 24.5% | -0.4pp |
| 长尾 | 13.5% | -1.4pp |

### 建议

1. 保持头部预算，扩量时监控边际成本
2. 长尾维度先做人群与素材拆分
3. 补充一次口径对齐，避免跨团队误读

数据来源：[指标口径字典](#dataset)`;
}

const SQL = `SELECT
  dim_name,
  SUM(value) / SUM(total) AS ratio,
  ratio - LAG(ratio) OVER (ORDER BY dim_name) AS delta
FROM dwd_topic_daily
WHERE dt BETWEEN '2025-12-01' AND '2025-12-31'
GROUP BY dim_name
ORDER BY ratio DESC`;

function chunk(text: string, size: number): string[] {
  const out: string[] = [];
  for (let i = 0; i < text.length; i += size) out.push(text.slice(i, i + size));
  return out;
}

export async function mockStream(
  prompt: string,
  emit: (event: StreamEvent) => void,
  signal?: AbortSignal,
): Promise<void> {
  const thinkId = 'b-think';
  emit({
    type: 'block',
    block: { type: 'thinking', id: thinkId, title: '思考推理', steps: [] },
  });

  const steps: ThinkingStep[] = [
    { id: 'st-1', title: '查找相关数据资产与指标口径', done: false },
    { id: 'st-2', title: '确认时间窗口与维度枚举', done: false },
    { id: 'st-3', title: '生成并执行查询', done: false },
  ];

  for (const step of steps) {
    emit({ type: 'step', blockId: thinkId, step });
    await sleep(520, signal);
    emit({
      type: 'step-done',
      blockId: thinkId,
      stepId: step.id,
    });
    await sleep(180, signal);
  }

  emit({
    type: 'block',
    block: {
      type: 'recall',
      id: 'b-recall',
      summary: '本次搜索共召回：',
      items: [
        { label: '数据集', count: 4 },
        { label: '指标', count: 9 },
        { label: '文档', count: 3 },
      ],
      datasets: ['主题明细表-天级', '指标口径字典', '历史结论归档'],
    },
  });
  await sleep(380, signal);

  const sqlId = 'b-sql';
  emit({ type: 'block', block: { type: 'sql', id: sqlId, label: '实际执行SQL', code: '', done: false } });
  for (const part of chunk(SQL, 24)) {
    emit({ type: 'delta', blockId: sqlId, delta: part });
    await sleep(45, signal);
  }
  emit({ type: 'block-done', blockId: sqlId });
  await sleep(320, signal);

  emit({
    type: 'block',
    block: {
      type: 'table',
      id: 'b-table',
      label: '表格',
      columns: ['维度', '本期', '环比'],
      rows: [
        ['头部', '62.0%', '+3.1pp'],
        ['中部', '24.5%', '-0.4pp'],
        ['长尾', '13.5%', '-1.4pp'],
      ],
      total: '查看全部',
    },
  });
  await sleep(420, signal);

  const answerId = 'b-answer';
  emit({ type: 'block', block: { type: 'answer', id: answerId, markdown: '', done: false } });
  for (const part of chunk(buildAnswer(prompt), 14)) {
    emit({ type: 'delta', blockId: answerId, delta: part });
    await sleep(38, signal);
  }
  emit({ type: 'block-done', blockId: answerId });
  await sleep(200, signal);

  emit({
    type: 'block',
    block: {
      type: 'disclaimer',
      id: 'b-disclaimer',
      text: '基于你有权限的文档、聊天记录等信息来源生成，数据保密。',
      actionLabel: '取消授权',
    },
  });
  emit({ type: 'done' });
}
