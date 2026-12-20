import { useEffect, useMemo, useState } from 'react';
import { ChevronUp, LayoutGrid, List, Pause, Play, Plus, RefreshCw, Search, Trash2 } from 'lucide-react';
import { cn } from 'cn';
import type { RunDto, ScheduledTaskDto } from '@/api/studio';
import { RUN_RECORDS, SCHEDULED_TASKS, SCHEDULED_TEMPLATES } from '@/data/mock';
import type { RunRecord, ScheduledTask, ScheduledTemplate } from '@/data/types';
import { useChatStore } from '@/stores/chat';
import { useStudio } from '@/stores/studio';
import { useUiStore } from '@/stores/ui';
import { PageContainer, PageHeader, EmptyState } from '@/components/common/Page';
import { UnderlineTabs } from '@/components/common/UnderlineTabs';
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
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';

const STATUS_META: Record<string, { label: string; className: string }> = {
  success: { label: '成功', className: 'bg-[var(--status-success)]/10 text-[var(--status-success)]' },
  failed: { label: '失败', className: 'bg-[var(--status-failed)]/10 text-[var(--status-failed)]' },
  running: { label: '运行中', className: 'bg-[var(--status-running)]/10 text-[var(--status-running)]' },
  paused: { label: '已暂停', className: 'bg-muted text-muted-foreground' },
  skipped: { label: '已跳过', className: 'bg-[var(--status-warning)]/10 text-[var(--status-warning)]' },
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

const COVER_PALETTE: Record<ScheduledTemplate['cover'], [string, string]> = {
  report: ['#e8f1ff', '#c9dcff'],
  brief: ['#eaf7f4', '#c6ece4'],
  sync: ['#eef0ff', '#d3d8ff'],
  chat: ['#e9f6ff', '#c5e6ff'],
};

function TemplateCover({ cover }: { cover: ScheduledTemplate['cover'] }) {
  const [from, to] = COVER_PALETTE[cover] ?? COVER_PALETTE.report;
  return (
    <div
      className="h-[120px] w-full overflow-hidden rounded-t-[15px]"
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
      await useStudio.getState().createTask({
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
      await useStudio.getState().patchTask(task.id, { status: dto?.enabled === false ? 'active' : 'paused' });
      return;
    }
    setLocalTasks((prev) =>
      prev.map((item) =>
        item.id === task.id
          ? {
              ...item,
              status: item.status === 'paused' ? 'success' : 'paused',
              nextRun: item.status === 'paused' ? '—' : '明天 09:00',
            }
          : item,
      ),
    );
  };

  const remove = async (task: ScheduledTask) => {
    if (remote) {
      await useStudio.getState().deleteTask(task.id);
      return;
    }
    setLocalTasks((prev) => prev.filter((item) => item.id !== task.id));
  };

  const runNow = async (task: ScheduledTask) => {
    if (!remote) return;
    await useStudio.getState().runTask(task.id);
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
            <Button
              variant="ghost"
              size="pill"
              onClick={() => setShowTemplates((value) => !value)}
              className="h-7 shrink-0 px-3 font-normal"
            >
              {showTemplates ? '收起模板' : '展开模板'}
              <ChevronUp className={cn('size-3 transition-transform', !showTemplates && 'rotate-180')} />
            </Button>
          </>
        }
      />

      {showTemplates && (
        <div className="grid grid-cols-4 gap-4">
          {templates.map((template) => (
            <button
              key={template.id}
              type="button"
              onClick={() => void createDraft()}
              className="surface-card overflow-hidden text-left"
            >
              <TemplateCover cover={template.cover} />
              <div className="px-4 py-3">
                <div className="text-sm leading-[22px] font-semibold text-foreground">
                  {template.title}
                </div>
                <div className="mt-1.5 line-clamp-2 text-xs leading-5 text-muted-foreground">
                  {template.description}
                </div>
              </div>
            </button>
          ))}
        </div>
      )}

      <div className="flex flex-col gap-2.5">
        <div className="flex h-[42px] items-center justify-between gap-4 pb-2.5">
          <UnderlineTabs
            items={[
              { value: 'tasks', label: '任务列表' },
              { value: 'runs', label: '运行记录' },
            ]}
            value={tab}
            onValueChange={setTab}
            className="gap-8"
          />

          <div className="flex items-center gap-3">
            <div className="flex h-8 items-center gap-2">
              <div className="flex h-8 w-14 items-center rounded-lg bg-muted p-0.5" role="group" aria-label="视图">
                <Button
                  variant={view === 'grid' ? 'default' : 'ghost'}
                  size="icon-xs"
                  aria-label="卡片视图"
                  aria-pressed={view === 'grid'}
                  onClick={() => setView('grid')}
                  className="size-[26px] rounded-md"
                >
                  <LayoutGrid className="size-4" />
                </Button>
                <Button
                  variant={view === 'list' ? 'default' : 'ghost'}
                  size="icon-xs"
                  aria-label="列表视图"
                  aria-pressed={view === 'list'}
                  onClick={() => setView('list')}
                  className="size-[26px] rounded-md"
                >
                  <List className="size-4" />
                </Button>
              </div>

              <div className="relative w-[180px]">
                <Search className="pointer-events-none absolute top-1/2 left-2.5 size-4 -translate-y-1/2 text-muted-foreground" />
                <Input
                  value={query}
                  onChange={(event) => setQuery(event.target.value)}
                  placeholder="搜索任务名称"
                  aria-label="搜索任务名称"
                  className="h-8 rounded-lg pl-8"
                />
              </div>

              <Select value={agentFilter} onValueChange={setAgentFilter}>
                <SelectTrigger className="h-8 w-[180px] rounded-lg" aria-label="按智能体筛选">
                  <SelectValue />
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
              <Plus className="size-4" />
              新建定时任务
            </Button>
          </div>
        </div>

        {studio.error && (
          <div className="rounded-lg bg-destructive/10 px-3 py-2 text-[13px] leading-5 text-destructive">
            {studio.error}
          </div>
        )}

        {tab === 'tasks' ? (
          visible.length === 0 ? (
            <EmptyState
              title={
                <>
                  没有找到符合条件的定时任务，可以调整筛选条件，或直接
                  <Button variant="link" size="sm" className="h-auto px-1 py-0" onClick={() => void createDraft()}>
                    新建定时任务
                  </Button>
                </>
              }
            />
          ) : view === 'list' ? (
            <div className="overflow-x-auto">
              <Table>
                <TableHeader>
                  <TableRow>
                    <TableHead>任务名称</TableHead>
                    <TableHead>智能体</TableHead>
                    <TableHead>执行计划</TableHead>
                    <TableHead>上次运行</TableHead>
                    <TableHead>下次运行</TableHead>
                    <TableHead>状态</TableHead>
                    <TableHead className="w-[150px]">操作</TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {visible.map((task) => (
                    <TableRow key={task.id}>
                      <TableCell className="font-medium text-foreground">{task.name}</TableCell>
                      <TableCell>{task.agent}</TableCell>
                      <TableCell>{task.cron}</TableCell>
                      <TableCell>{task.lastRun}</TableCell>
                      <TableCell>{task.nextRun}</TableCell>
                      <TableCell>
                        <Badge variant="secondary" className={cn('border-0', STATUS_META[task.status].className)}>
                          {STATUS_META[task.status].label}
                        </Badge>
                      </TableCell>
                      <TableCell>
                        <div className="flex items-center gap-1">
                          {remote && (
                            <Tooltip>
                              <TooltipTrigger asChild>
                                <Button
                                  variant="ghost"
                                  size="icon-xs"
                                  aria-label="立即运行"
                                  onClick={() => void runNow(task)}
                                >
                                  <RefreshCw className="size-4" />
                                </Button>
                              </TooltipTrigger>
                              <TooltipContent>立即运行</TooltipContent>
                            </Tooltip>
                          )}
                          <Tooltip>
                            <TooltipTrigger asChild>
                              <Button
                                variant="ghost"
                                size="icon-xs"
                                aria-label={task.status === 'paused' ? '恢复' : '暂停'}
                                onClick={() => void togglePause(task)}
                              >
                                {task.status === 'paused' ? (
                                  <Play className="size-4" />
                                ) : (
                                  <Pause className="size-4" />
                                )}
                              </Button>
                            </TooltipTrigger>
                            <TooltipContent>{task.status === 'paused' ? '恢复' : '暂停'}</TooltipContent>
                          </Tooltip>
                          <Tooltip>
                            <TooltipTrigger asChild>
                              <Button
                                variant="ghost"
                                size="icon-xs"
                                aria-label="删除"
                                onClick={() => setPendingDelete(task)}
                              >
                                <Trash2 className="size-4" />
                              </Button>
                            </TooltipTrigger>
                            <TooltipContent>删除</TooltipContent>
                          </Tooltip>
                        </div>
                      </TableCell>
                    </TableRow>
                  ))}
                </TableBody>
              </Table>
            </div>
          ) : (
            <div className="grid grid-cols-4 gap-4">
              {visible.map((task) => (
                <div key={task.id} className="surface-card p-4">
                  <div className="flex items-start justify-between gap-2">
                    <div className="text-sm leading-[22px] font-semibold text-foreground">
                      {task.name}
                    </div>
                    <Badge variant="secondary" className={cn('shrink-0 border-0', STATUS_META[task.status].className)}>
                      {STATUS_META[task.status].label}
                    </Badge>
                  </div>
                  <div className="mt-2 text-xs leading-5 text-muted-foreground">{task.agent}</div>
                  <div className="mt-3 flex items-center justify-between text-xs leading-5 text-[var(--text-2)]">
                    <span>{task.cron}</span>
                    <span className="flex items-center gap-1 text-muted-foreground">
                      <RefreshCw className="size-3.5" />
                      {task.nextRun}
                    </span>
                  </div>
                </div>
              ))}
            </div>
          )
        ) : (
          <div className="overflow-x-auto">
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>任务</TableHead>
                  <TableHead>开始时间</TableHead>
                  <TableHead>耗时</TableHead>
                  <TableHead>状态</TableHead>
                  <TableHead>结果摘要</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {runs.map((record) => (
                  <TableRow key={record.id}>
                    <TableCell className="font-medium text-foreground">{record.taskName}</TableCell>
                    <TableCell>{record.startedAt}</TableCell>
                    <TableCell>{record.duration}</TableCell>
                    <TableCell>
                      <Badge variant="secondary" className={cn('border-0', STATUS_META[record.status].className)}>
                        {STATUS_META[record.status].label}
                      </Badge>
                    </TableCell>
                    <TableCell className="text-muted-foreground">{record.summary}</TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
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
