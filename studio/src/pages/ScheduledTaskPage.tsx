import { useEffect, useMemo, useState } from 'react';
import { ChevronUp, LayoutGrid, List, Pause, Play, Plus, RefreshCw, Search, Trash2 } from 'lucide-react';
import type { RunDto, ScheduledTaskDto } from '@/api/studio';
import { RUN_RECORDS, SCHEDULED_TASKS, SCHEDULED_TEMPLATES } from '@/data/mock';
import type { RunRecord, ScheduledTask, ScheduledTemplate } from '@/data/types';
import { useChatStore } from '@/stores/chat';
import { useStudio } from '@/stores/studio';
import { useUiStore } from '@/stores/ui';
import { PageContainer, PageHeader, EmptyState } from '@/components/common/Page';
import { UnderlineTabs } from '@/components/common/UnderlineTabs';
import { Button } from '@/components/ui/button';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from '@/components/ui/alert-dialog';

const STATUS_META: Record<string, { label: string; className: string }> = {
  success: { label: '成功', className: 'bg-[#e8fff0] text-[#046c3c]' },
  failed: { label: '失败', className: 'bg-[#ffece8] text-[#b42318]' },
  running: { label: '运行中', className: 'bg-[#e8f4ff] text-[#1d4ed8]' },
  paused: { label: '已暂停', className: 'bg-[#f1f3f5] text-[#5f6672]' },
  skipped: { label: '已跳过', className: 'bg-[#fff8e6] text-[#8a5a00]' },
};

function fmt(iso: string | null): string {
  if (!iso) return '—';
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return '—';
  const pad = (n: number) => String(n).padStart(2, '0');
  return `${pad(date.getMonth() + 1)}-${pad(date.getDate())} ${pad(date.getHours())}:${pad(date.getMinutes())}`;
}

function toUiTask(task: ScheduledTaskDto): ScheduledTask {
  return {
    id: task.id,
    name: task.name,
    agent: task.agent,
    cron: task.cronLabel,
    lastRun: fmt(task.lastRunAt),
    status: task.status,
    nextRun: fmt(task.nextRunAt),
  };
}

function toUiRun(run: RunDto): RunRecord {
  const started = run.startedAt ? new Date(run.startedAt).getTime() : 0;
  const finished = run.finishedAt ? new Date(run.finishedAt).getTime() : 0;
  const durationMs = finished > started ? finished - started : 0;
  return {
    id: run.id,
    taskName: run.taskName,
    startedAt: fmt(run.startedAt),
    duration: durationMs ? `${Math.max(1, Math.round(durationMs / 1000))}s` : '—',
    status: run.status === 'queued' ? 'running' : run.status === 'skipped' ? 'failed' : run.status,
    summary: run.summary,
  };
}

function TemplateCover({ cover }: { cover: ScheduledTemplate['cover'] }) {
  const palette: Record<ScheduledTemplate['cover'], [string, string]> = {
    report: ['#e8f1ff', '#c9dcff'],
    brief: ['#eaf7f4', '#c6ece4'],
    sync: ['#eef0ff', '#d3d8ff'],
    chat: ['#e9f6ff', '#c5e6ff'],
  };
  const [from, to] = palette[cover] ?? palette.report;

  return (
    <div
      className="h-[120px] w-full overflow-hidden"
      style={{ background: `linear-gradient(120deg, ${from} 0%, ${to} 100%)` }}
    >
      <svg viewBox="0 0 388 120" className="h-full w-full" aria-hidden>
        <rect x="24" y="22" width="120" height="76" rx="8" fill="#fff" opacity="0.85" />
        <rect x="36" y="36" width="60" height="8" rx="4" fill="#2563eb" opacity="0.55" />
        <rect x="36" y="52" width="92" height="6" rx="3" fill="#94a3b8" opacity="0.45" />
        <rect x="36" y="66" width="76" height="6" rx="3" fill="#94a3b8" opacity="0.35" />
        <rect x="180" y="30" width="150" height="60" rx="8" fill="#fff" opacity="0.7" />
        <path d="M196 76l24-20 22 12 26-26 30 20" stroke="#2563eb" strokeWidth="2.5" fill="none" />
        <circle cx="318" cy="34" r="10" fill="#2563eb" opacity="0.35" />
      </svg>
    </div>
  );
}

export function ScheduledTaskPage() {
  const studio = useStudio();
  const agents = useChatStore((s) => s.agents);
  const agentId = useUiStore((s) => s.agentId);

  const [tab, setTab] = useState('tasks');
  const [showTemplates, setShowTemplates] = useState(true);
  const [query, setQuery] = useState('');
  const [agentFilter, setAgentFilter] = useState('all');
  const [view, setView] = useState<'grid' | 'list'>('list');
  const [localTasks, setLocalTasks] = useState<ScheduledTask[]>(SCHEDULED_TASKS);
  const [pendingDelete, setPendingDelete] = useState<ScheduledTask | null>(null);

  const remote = studio.available;

  useEffect(() => {
    if (remote) void useStudio.getState().loadScheduled();
  }, [remote]);

  const templates: ScheduledTemplate[] = remote ? studio.scheduledTemplates : SCHEDULED_TEMPLATES;
  const tasks: ScheduledTask[] = remote ? studio.tasks.map(toUiTask) : localTasks;
  const runs: RunRecord[] = remote ? studio.runs.map(toUiRun) : RUN_RECORDS;

  const visible = useMemo(() => {
    return tasks.filter((task) => {
      if (agentFilter !== 'all' && task.agent !== agentFilter) return false;
      if (query.trim() && !task.name.toLowerCase().includes(query.trim().toLowerCase())) return false;
      return true;
    });
  }, [tasks, agentFilter, query]);

  const agentOptions = useMemo(() => {
    const names = new Set<string>();
    for (const task of tasks) if (task.agent) names.add(task.agent);
    for (const agent of agents) names.add(agent.name);
    return [...names];
  }, [tasks, agents]);

  const createDraft = async () => {
    if (remote) {
      const agent = agents.find((item) => item.id === agentId) ?? agents[0];
      await studio.createTask({
        name: '未命名定时任务',
        agentId: agent?.id ?? 'default-agent',
        agentName: agent?.name,
        cron: '0 9 * * *',
        prompt: '执行定时任务：未命名定时任务',
      });
      setTab('tasks');
      setView('list');
      return;
    }
    const draft: ScheduledTask = {
      id: `task-${Date.now()}`,
      name: '未命名定时任务',
      agent: agents[0]?.name ?? 'Vela 数据助手',
      cron: '每天 09:00',
      lastRun: '—',
      status: 'paused',
      nextRun: '—',
    };
    setLocalTasks((prev) => [draft, ...prev]);
    setTab('tasks');
    setView('list');
  };

  const togglePause = async (task: ScheduledTask) => {
    if (remote) {
      const dto = studio.tasks.find((item) => item.id === task.id);
      await studio.patchTask(task.id, { status: dto?.enabled === false ? 'active' : 'paused' });
      return;
    }
    setLocalTasks((prev) =>
      prev.map((item) =>
        item.id === task.id
          ? { ...item, status: item.status === 'paused' ? 'success' : 'paused', nextRun: item.status === 'paused' ? '—' : '明天 09:00' }
          : item,
      ),
    );
  };

  const remove = async (task: ScheduledTask) => {
    if (remote) {
      await studio.deleteTask(task.id);
      return;
    }
    setLocalTasks((prev) => prev.filter((item) => item.id !== task.id));
  };

  const runNow = async (task: ScheduledTask) => {
    if (!remote) return;
    await studio.runTask(task.id);
    setTab('runs');
  };

  return (
    <PageContainer>
      <PageHeader
        title="定时任务"
        subtitle={
          <>
            <span>
              按计划自动运行任务，也可随时手动触发。在任意对话中描述你想定期做的事，即可快速创建。
            </span>
            <button
              type="button"
              onClick={() => setShowTemplates((value) => !value)}
              className="flex h-[28px] shrink-0 items-center gap-[6px] rounded-[12px] px-[12px] text-[14px] leading-[20px] text-[#3b3d3d] transition-colors hover:bg-[#f1f3f5]"
            >
              {showTemplates ? '收起模板' : '展开模板'}
              <ChevronUp
                className={`h-[11px] w-[11px] transition-transform ${showTemplates ? '' : 'rotate-180'}`}
              />
            </button>
          </>
        }
      />

      {showTemplates && (
        <div className="grid grid-cols-4 gap-[16px]">
          {templates.map((template) => (
            <button
              key={template.id}
              type="button"
              onClick={() => void createDraft()}
              className="vs-surface-card overflow-hidden text-left"
            >
              <TemplateCover cover={template.cover} />
              <div className="p-[12px] px-[16px]">
                <div className="text-[14px] leading-[22px] font-semibold text-[#0c0d0d]">
                  {template.title}
                </div>
                <div className="mt-[6px] line-clamp-2 text-[12px] leading-[20px] text-[#666d77]">
                  {template.description}
                </div>
              </div>
            </button>
          ))}
        </div>
      )}

      <div className="flex flex-col gap-[10px]">
        <div className="flex h-[42px] items-center justify-between gap-[16px] pb-[10px]">
          <UnderlineTabs
            items={[
              { value: 'tasks', label: '任务列表' },
              { value: 'runs', label: '运行记录' },
            ]}
            value={tab}
            onValueChange={setTab}
            className="gap-[32px]"
          />

          <div className="flex items-center gap-[12px]">
            <div className="flex h-[32px] items-center gap-[8px]">
              <div className="flex h-[32px] w-[56px] items-center rounded-[12px] bg-[#f8fafa] p-[2px]">
                <button
                  type="button"
                  aria-label="卡片视图"
                  onClick={() => setView('grid')}
                  className={`flex h-[26px] w-[26px] items-center justify-center rounded-[8px] transition-all ${
                    view === 'grid'
                      ? 'bg-white text-[#3b3d3d] shadow-[0_2px_6px_rgba(0,0,0,0.05)]'
                      : 'text-[#666d77]'
                  }`}
                >
                  <LayoutGrid className="h-4 w-4" />
                </button>
                <button
                  type="button"
                  aria-label="列表视图"
                  onClick={() => setView('list')}
                  className={`flex h-[26px] w-[26px] items-center justify-center rounded-[8px] transition-all ${
                    view === 'list'
                      ? 'bg-white text-[#3b3d3d] shadow-[0_2px_6px_rgba(0,0,0,0.05)]'
                      : 'text-[#666d77]'
                  }`}
                >
                  <List className="h-4 w-4" />
                </button>
              </div>

              <div className="relative w-[180px]">
                <Search className="pointer-events-none absolute top-1/2 left-[10px] h-4 w-4 -translate-y-1/2 text-[#5f6672]" />
                <input
                  value={query}
                  onChange={(event) => setQuery(event.target.value)}
                  placeholder="搜索任务名称"
                  className="vs-input w-full pl-[34px]"
                />
              </div>

              <Select value={agentFilter} onValueChange={setAgentFilter}>
                <SelectTrigger className="w-[180px]">
                  <span className="flex items-center gap-[8px]">
                    <span className="h-[20px] w-[20px] rounded-[6px] bg-[#e5ecff]" />
                    <SelectValue />
                  </span>
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="all">全部智能体</SelectItem>
                  {agentOptions.map((name) => (
                    <SelectItem key={name} value={name}>
                      {name}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </div>

            <Button variant="dark" size="pill" onClick={() => void createDraft()} disabled={studio.busy}>
              <Plus className="h-4 w-4" />
              新建定时任务
            </Button>
          </div>
        </div>

        {studio.error && (
          <div className="rounded-[8px] bg-[#fff5f3] px-[12px] py-[8px] text-[13px] leading-[20px] text-[#b42318]">
            {studio.error}
          </div>
        )}

        {tab === 'tasks' ? (
          visible.length === 0 ? (
            <EmptyState
              title={
                <>
                  没有找到符合条件的定时任务，可以调整筛选条件，或直接
                  <button
                    type="button"
                    onClick={() => void createDraft()}
                    className="text-[#666d77] underline underline-offset-2 hover:text-[#2563eb]"
                  >
                    新建定时任务
                  </button>
                </>
              }
            />
          ) : view === 'list' ? (
            <div className="overflow-x-auto">
            <table className="vs-table">
              <thead>
                <tr>
                  <th>任务名称</th>
                  <th>智能体</th>
                  <th>执行计划</th>
                  <th>上次运行</th>
                  <th>下次运行</th>
                  <th>状态</th>
                  <th className="w-[150px]">操作</th>
                </tr>
              </thead>
              <tbody>
                {visible.map((task) => (
                  <tr key={task.id}>
                    <td className="font-medium text-[#0c0d0e]">{task.name}</td>
                    <td>{task.agent}</td>
                    <td>{task.cron}</td>
                    <td>{task.lastRun}</td>
                    <td>{task.nextRun}</td>
                    <td>
                      <span
                        className={`inline-flex h-[22px] items-center rounded-[6px] px-[8px] text-[12px] leading-[18px] ${STATUS_META[task.status].className}`}
                      >
                        {STATUS_META[task.status].label}
                      </span>
                    </td>
                    <td>
                      <span className="flex items-center gap-[4px]">
                        {remote && (
                          <button
                            type="button"
                            aria-label="立即运行"
                            title="立即运行"
                            onClick={() => void runNow(task)}
                            className="flex h-[26px] w-[26px] items-center justify-center rounded-[6px] text-[#5f6672] transition-colors hover:bg-[#eef1f4]"
                          >
                            <RefreshCw className="h-4 w-4" />
                          </button>
                        )}
                        <button
                          type="button"
                          aria-label={task.status === 'paused' ? '恢复' : '暂停'}
                          title={task.status === 'paused' ? '恢复' : '暂停'}
                          onClick={() => void togglePause(task)}
                          className="flex h-[26px] w-[26px] items-center justify-center rounded-[6px] text-[#5f6672] transition-colors hover:bg-[#eef1f4]"
                        >
                          {task.status === 'paused' ? (
                            <Play className="h-4 w-4" />
                          ) : (
                            <Pause className="h-4 w-4" />
                          )}
                        </button>
                        <button
                          type="button"
                          aria-label="删除"
                          title="删除"
                          onClick={() => setPendingDelete(task)}
                          className="flex h-[26px] w-[26px] items-center justify-center rounded-[6px] text-[#5f6672] transition-colors hover:bg-[#eef1f4]"
                        >
                          <Trash2 className="h-4 w-4" />
                        </button>
                      </span>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
            </div>
          ) : (
            <div className="grid grid-cols-4 gap-[16px]">
              {visible.map((task) => (
                <div key={task.id} className="vs-surface-card p-[16px]">
                  <div className="flex items-start justify-between gap-[8px]">
                    <div className="text-[14px] leading-[22px] font-semibold text-[#0c0d0d]">
                      {task.name}
                    </div>
                    <span
                      className={`inline-flex h-[22px] shrink-0 items-center rounded-[6px] px-[8px] text-[12px] leading-[18px] ${STATUS_META[task.status].className}`}
                    >
                      {STATUS_META[task.status].label}
                    </span>
                  </div>
                  <div className="mt-[8px] text-[12px] leading-[20px] text-[#666d77]">{task.agent}</div>
                  <div className="mt-[12px] flex items-center justify-between text-[12px] leading-[20px] text-[#42464e]">
                    <span>{task.cron}</span>
                    <span className="flex items-center gap-[4px] text-[#5f6672]">
                      <RefreshCw className="h-3.5 w-3.5" />
                      {task.nextRun}
                    </span>
                  </div>
                </div>
              ))}
            </div>
          )
        ) : (
          <div className="overflow-x-auto">
          <table className="vs-table">
            <thead>
              <tr>
                <th>任务</th>
                <th>开始时间</th>
                <th>耗时</th>
                <th>状态</th>
                <th>结果摘要</th>
              </tr>
            </thead>
            <tbody>
              {runs.map((record) => (
                <tr key={record.id}>
                  <td className="font-medium text-[#0c0d0e]">{record.taskName}</td>
                  <td>{record.startedAt}</td>
                  <td>{record.duration}</td>
                  <td>
                    <span
                      className={`inline-flex h-[22px] items-center rounded-[6px] px-[8px] text-[12px] leading-[18px] ${STATUS_META[record.status].className}`}
                    >
                      {STATUS_META[record.status].label}
                    </span>
                  </td>
                  <td className="text-[#5f6672]">{record.summary}</td>
                </tr>
              ))}
            </tbody>
          </table>
          </div>
        )}
      </div>

      <AlertDialog
        open={pendingDelete !== null}
        onOpenChange={(open) => {
          if (!open) setPendingDelete(null);
        }}
      >
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>删除定时任务？</AlertDialogTitle>
            <AlertDialogDescription>
              「{pendingDelete?.name}」及其运行记录会被永久删除，此操作无法撤销。
            </AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel>取消</AlertDialogCancel>
            <AlertDialogAction
              onClick={() => {
                if (pendingDelete) void remove(pendingDelete);
                setPendingDelete(null);
              }}
            >
              删除
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
    </PageContainer>
  );
}
