import type {
  ProducedArtifact,
  ProgressSnapshot,
  ProgressTool,
  RequestStatus,
  VelaAgent,
  VelaRequest,
} from '@/api/types';
import type { Agent, AssistantMessage, Block, Message, Session } from './types';

/**
 * Vela 控制面 → Vela Studio 视图模型的适配层（纯函数，便于测试）。
 *
 * 关键映射：**会话 = aggregateId**。同一 (tenantId, agentId, aggregateId) 的请求共享执行上下文
 * （串行、共享历史），所以多轮对话用同一个 aggregateId，新会话换一个新的。
 */

const ACCENTS = ['#2563eb', '#2f7d32', '#605db3', '#b45309', '#0e7490'];

export function newAggregateId(): string {
  const bytes = new Uint8Array(6);
  crypto.getRandomValues(bytes);
  const hex = Array.from(bytes, (b) => b.toString(16).padStart(2, '0')).join('');
  return `chat-${hex}`; // DNS-1123 label，17 字符
}

export function newRequestId(): string {
  const bytes = new Uint8Array(8);
  crypto.getRandomValues(bytes);
  return Array.from(bytes, (b) => b.toString(16).padStart(2, '0')).join('');
}

export function formatTimestamp(iso: string | undefined): string {
  if (!iso) return '—';
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return iso;
  const pad = (n: number) => String(n).padStart(2, '0');
  return `${pad(date.getMonth() + 1)}-${pad(date.getDate())} ${pad(date.getHours())}:${pad(
    date.getMinutes(),
  )}`;
}

export function artifactDisplayName(item: ProducedArtifact): string {
  return item.artifact.name || item.ref.name || item.artifact.id;
}

export function artifactExpired(item: ProducedArtifact, now = Date.now()): boolean {
  const expiresAt = Date.parse(item.artifact.expiresAt ?? '');
  return Number.isFinite(expiresAt) && expiresAt <= now;
}

export function isArtifactDownloadable(item: ProducedArtifact, now = Date.now()): boolean {
  return item.artifact.state === 'uploaded' && !artifactExpired(item, now);
}

export function artifactStateLabel(item: ProducedArtifact, now = Date.now()): string {
  if (artifactExpired(item, now)) return '已过期';
  switch (item.artifact.state) {
    case 'pending': return '待上传';
    case 'uploaded': return '已上传';
    case 'expired': return '已过期';
    case 'deleting': return '删除中';
    case 'deleted': return '已删除';
    default: return '未知状态';
  }
}

export function formatArtifactSize(size: number | undefined): string {
  if (size === undefined || !Number.isFinite(size) || size < 0) return '—';
  if (size < 1024) return `${size} B`;
  let value = size / 1024;
  let unit = 'KiB';
  for (const next of ['MiB', 'GiB', 'TiB']) {
    if (value < 1024) break;
    value /= 1024;
    unit = next;
  }
  return `${value >= 10 ? value.toFixed(0) : value.toFixed(1)} ${unit}`;
}

export function agentFromVela(agent: VelaAgent, index = 0): Agent {
  return {
    id: agent.id,
    name: agent.name,
    description: `${agent.enabled ? '已启用' : '已停用'} · tenant ${agent.tenantId}`,
    avatarText: agent.name.trim().slice(0, 1) || 'A',
    accent: ACCENTS[index % ACCENTS.length],
    enabled: agent.enabled,
    isDefault: agent.isDefault,
    isolationPolicy: agent.isolationPolicy,
  };
}

export function sessionStatus(status: RequestStatus): Session['status'] {
  if (status === 'failed') return 'failed';
  if (status === 'queued' || status === 'admitted') return 'running';
  return 'idle';
}

/**
 * 工具轨迹累积：progress 是全量快照，工具执行完后的快照可能不再带 tools，
 * 但 UI 上希望保留「调过哪些工具」。按 callId 合并，后出现的状态覆盖先前的。
 */
export function mergeTools(previous: ProgressTool[], next: ProgressTool[]): ProgressTool[] {
  const byId = new Map<string, ProgressTool>();
  for (const tool of previous) byId.set(tool.callId, tool);
  for (const tool of next) byId.set(tool.callId, { ...byId.get(tool.callId), ...tool });
  return [...byId.values()];
}

/** progress 快照 → 过程块（每次都是全量替换，不做增量） */
export function progressBlocks(progress: ProgressSnapshot): Block[] {
  const blocks: Block[] = [];

  if (progress.state === 'waiting') {
    blocks.push({
      type: 'notice',
      id: 'notice-waiting',
      text: '同一会话有更早的请求正在执行，当前请求排队等待中。',
      tone: 'info',
    });
  }

  if (progress.thinking.trim()) {
    blocks.push({
      type: 'reasoning',
      id: 'reasoning',
      text: progress.thinking,
      done: false,
    });
  }

  if (progress.tools.length > 0) {
    blocks.push({
      type: 'tools',
      id: 'tools',
      tools: progress.tools.map((tool) => ({
        callId: tool.callId,
        name: tool.name,
        status: tool.status,
        output: tool.output,
        elapsedMs: tool.elapsedMs,
        droppedBytes: tool.droppedBytes,
        droppedLines: tool.droppedLines,
      })),
    });
  }

  if (progress.text.trim()) {
    blocks.push({ type: 'answer', id: 'answer', markdown: progress.text, done: false });
  }

  return blocks;
}

/**
 * 终态 → 块。progress 是瞬时的、不会被重放，所以终态以 `answer` / `failure` 为准；
 * 保留最后一帧的 reasoning / tools 作为过程展示。
 */
export function terminalBlocks(request: VelaRequest, previous: Block[] = []): Block[] {
  const kept = previous.filter(
    (block) => block.type === 'reasoning' || block.type === 'tools' || block.type === 'notice',
  );

  const blocks: Block[] = kept.map((block) =>
    block.type === 'reasoning' ? { ...block, done: true } : block,
  );
  const artifactBlocks: Block[] = request.producedArtifacts?.length
    ? [{ type: 'artifacts', id: 'artifacts', requestId: request.id, items: request.producedArtifacts }]
    : [];

  if (request.status === 'failed') {
    blocks.push({
      type: 'failure',
      id: 'failure',
      kind: request.failure?.kind ?? 'actor_failed',
      reason: request.failure?.reason,
      lastError: request.lastError,
    });
    blocks.push(...artifactBlocks);
    return blocks;
  }

  if (request.answer) {
    blocks.push({
      type: 'answer',
      id: 'answer',
      markdown: request.answer.text,
      done: true,
    });
    if (request.answer.model || request.answer.provider) {
      blocks.push({
        type: 'disclaimer',
        id: 'disclaimer',
        text: `由 ${request.answer.provider ?? '未知提供方'} / ${request.answer.model ?? '未知模型'} 生成。`,
      });
    }
    blocks.push(...artifactBlocks);
    return blocks;
  }

  blocks.push({
    type: 'notice',
    id: 'notice-empty',
    text: '请求已完成，但没有可展示的回答（可能是纯工具调用）。',
    tone: 'info',
  });
  blocks.push(...artifactBlocks);
  return blocks;
}

/** 非终态（queued / admitted）→ 过程提示块；不要用「已完成」文案 */
export function pendingBlocks(request: VelaRequest): Block[] {
  if (request.status === 'queued') {
    return [
      {
        type: 'notice',
        id: 'notice-queued',
        text: request.lastError ? `已提交，排队中：${request.lastError}` : '已提交，排队等待执行…',
        tone: request.lastError ? 'warning' : 'info',
      },
    ];
  }
  return [{ type: 'notice', id: 'notice-admitted', text: '已受理，执行中…', tone: 'info' }];
}

export function isTerminal(request: VelaRequest): boolean {
  return request.status === 'completed' || request.status === 'failed';
}

/** Read missing artifact metadata from terminal request details with bounded concurrency. */
export async function hydrateProducedArtifacts(
  items: VelaRequest[], fetchDetail: (id: string) => Promise<VelaRequest>, concurrency = 4,
): Promise<VelaRequest[]> {
  const hydrated = [...items];
  let cursor = 0;
  const worker = async () => {
    while (cursor < items.length) {
      const index = cursor++;
      const item = items[index];
      if (item.producedArtifacts !== undefined || !isTerminal(item)) continue;
      try {
        const detail = await fetchDetail(item.id);
        hydrated[index] = { ...item, producedArtifacts: detail.producedArtifacts ?? [] };
      } catch {
        // Keep the conversation readable when one detail request fails.
      }
    }
  };
  await Promise.all(Array.from({ length: Math.min(concurrency, items.length) }, () => worker()));
  return hydrated;
}

/** 单个请求 → 一轮对话（user + assistant） */
export function requestToMessages(request: VelaRequest, prompt?: string): Message[] {
  const user: Message = {
    id: `u-${request.id}`,
    role: 'user',
    createdAt: formatTimestamp(request.createdAt),
    text: prompt ?? request.prompt ?? request.promptPreview,
  };
  const assistant: AssistantMessage = {
    id: `a-${request.id}`,
    role: 'assistant',
    createdAt: formatTimestamp(request.createdAt),
    status: isTerminal(request) ? 'done' : 'streaming',
    blocks: isTerminal(request) ? terminalBlocks(request, []) : pendingBlocks(request),
  };
  return [user, assistant];
}

/** 请求列表（newest first）→ 会话列表（按 aggregateId 聚合） */
export function groupSessions(items: VelaRequest[]): Session[] {
  const byAggregate = new Map<string, VelaRequest[]>();
  for (const item of items) {
    const list = byAggregate.get(item.aggregateId);
    if (list) list.push(item);
    else byAggregate.set(item.aggregateId, [item]);
  }

  const sessions: Session[] = [];
  for (const [aggregateId, requests] of byAggregate) {
    const newest = requests[0];
    const oldest = requests[requests.length - 1];
    sessions.push({
      id: aggregateId,
      aggregateId,
      agentId: newest.agentId,
      title: oldest.promptPreview || '新对话',
      updatedAt: formatTimestamp(newest.createdAt),
      status: sessionStatus(newest.status),
      hydrated: false,
      messages: [],
    });
  }

  return sessions.sort((a, b) => (a.updatedAt < b.updatedAt ? 1 : -1));
}

/** 一个会话的请求（newest first）→ 完整对话（oldest first） */
export function sessionFromRequests(aggregateId: string, items: VelaRequest[]): Session | null {
  if (items.length === 0) return null;
  const ordered = [...items].reverse();
  const newest = ordered[ordered.length - 1];
  return {
    id: aggregateId,
    aggregateId,
    agentId: newest.agentId,
    title: ordered[0].promptPreview || '新对话',
    updatedAt: formatTimestamp(newest.createdAt),
    status: sessionStatus(newest.status),
    hydrated: true,
    messages: ordered.flatMap((request) => requestToMessages(request)),
  };
}
