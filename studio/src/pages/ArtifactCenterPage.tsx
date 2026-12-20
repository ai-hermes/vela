import { useEffect, useMemo, useRef, useState } from 'react';
import {
  Archive,
  ArrowUpDown,
  BarChart3,
  ChevronDown,
  File,
  FileText,
  PanelRight,
  RefreshCw,
  Search,
  Star,
  Table2,
  X,
} from 'lucide-react';
import { cn } from 'cn';
import type { ArtifactDto } from '@/api/studio';
import { AGENTS, ARTIFACTS } from '@/data/mock';
import type { Artifact } from '@/data/types';
import { useStudio } from '@/stores/studio';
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
import { Button } from '@/components/ui/button';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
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

const KIND_ICON = {
  table: Table2,
  chart: BarChart3,
  report: FileText,
  file: File,
} as const;

const KIND_LABEL = {
  table: '表格',
  chart: '图表',
  report: '报告',
  file: '文件',
} as const;

function fmt(iso: string | null): string {
  if (!iso) return '—';
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return '—';
  const pad = (n: number) => String(n).padStart(2, '0');
  return `${pad(date.getMonth() + 1)}-${pad(date.getDate())} ${pad(date.getHours())}:${pad(date.getMinutes())}`;
}

function toUiArtifact(item: ArtifactDto): Artifact {
  return {
    id: item.id,
    name: item.name,
    kind: item.kind,
    session: item.session,
    updatedAt: fmt(item.updatedAt),
    favorite: item.favorite,
    archived: item.archived,
    size: item.size,
  };
}

const MIN_PANEL = 320;
const MAX_PANEL = 640;

export function ArtifactCenterPage() {
  const studio = useStudio();
  const remote = studio.available;

  const [localArtifacts, setLocalArtifacts] = useState<Artifact[]>(ARTIFACTS);
  const [tab, setTab] = useState('all');
  const [kind, setKind] = useState('all');
  const [agent, setAgent] = useState('all');
  const [query, setQuery] = useState('');
  const [sortDesc, setSortDesc] = useState(true);
  const [selectedId, setSelectedId] = useState<string | null>(ARTIFACTS[0].id);
  const [width, setWidth] = useState(420);
  const [panelOpen, setPanelOpen] = useState(true);
  const [pendingDelete, setPendingDelete] = useState<Artifact | null>(null);
  const dragRef = useRef<{ startX: number; startW: number } | null>(null);

  // Vela 模式：筛选交给后端
  useEffect(() => {
    if (!remote) return;
    void useStudio.getState().loadArtifacts({
      tab,
      kind,
      agentId: agent === 'all' ? undefined : agent,
      q: query.trim() || undefined,
      sort: sortDesc ? 'desc' : 'asc',
    });
  }, [remote, tab, kind, agent, query, sortDesc]);

  const visible = useMemo(() => {
    if (remote) return studio.artifacts.map(toUiArtifact);
    const list = localArtifacts.filter((item) => {
      if (tab === 'favorites' && !item.favorite) return false;
      if (tab === 'archived' && !item.archived) return false;
      if (tab === 'all' && item.archived) return false;
      if (kind !== 'all' && item.kind !== kind) return false;
      if (query.trim() && !item.name.toLowerCase().includes(query.trim().toLowerCase())) return false;
      return true;
    });
    return sortDesc ? list : [...list].reverse();
  }, [remote, studio.artifacts, localArtifacts, tab, kind, query, sortDesc]);

  const selected = visible.find((item) => item.id === selectedId) ?? null;

  const select = (id: string) => {
    setSelectedId(id);
    setPanelOpen(true);
  };

  const toggle = async (id: string, patch: Partial<Artifact>) => {
    if (remote) {
      await useStudio.getState().patchArtifact(id, patch as Record<string, unknown>);
      return;
    }
    setLocalArtifacts((prev) => prev.map((item) => (item.id === id ? { ...item, ...patch } : item)));
  };

  const remove = async (id: string) => {
    if (remote) {
      await useStudio.getState().deleteArtifact(id);
    } else {
      setLocalArtifacts((prev) => prev.filter((item) => item.id !== id));
    }
    if (selectedId === id) setSelectedId(null);
  };

  const startDrag = (event: React.PointerEvent) => {
    event.preventDefault();
    dragRef.current = { startX: event.clientX, startW: width };
    const onMove = (moveEvent: PointerEvent) => {
      const drag = dragRef.current;
      if (!drag) return;
      const next = drag.startW + (drag.startX - moveEvent.clientX);
      setWidth(Math.min(MAX_PANEL, Math.max(MIN_PANEL, next)));
    };
    const onUp = () => {
      dragRef.current = null;
      window.removeEventListener('pointermove', onMove);
      window.removeEventListener('pointerup', onUp);
    };
    window.addEventListener('pointermove', onMove);
    window.addEventListener('pointerup', onUp);
  };

  return (
    <div className="flex h-full">
      <div className="grid-bg scrollbar min-w-0 flex-1 overflow-y-auto">
        <PageContainer>
          <PageHeader title="产物中心" subtitle="为你管理所有历史对话中生成的产物" />

          <div className="flex h-[38px] items-center justify-between gap-6">
            <UnderlineTabs
              ink="fixed"
              items={[
                { value: 'all', label: '全部' },
                { value: 'favorites', label: '收藏夹' },
                { value: 'archived', label: '归档' },
              ]}
              value={tab}
              onValueChange={setTab}
            />

            <div className="flex items-center gap-3">
              <Select value={kind} onValueChange={setKind}>
                <SelectTrigger className="h-8 w-[180px] rounded-lg" aria-label="按类型筛选">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="all">全部类型</SelectItem>
                  <SelectItem value="table">表格</SelectItem>
                  <SelectItem value="chart">图表</SelectItem>
                  <SelectItem value="report">报告</SelectItem>
                  <SelectItem value="file">文件</SelectItem>
                </SelectContent>
              </Select>

              <DropdownMenu>
                <DropdownMenuTrigger asChild>
                  <Button variant="outline" size="pill" className="w-[180px] justify-between font-normal">
                    <span className="truncate">
                      {agent === 'all'
                        ? '全部智能体'
                        : (AGENTS.find((item) => item.id === agent)?.name ?? '全部智能体')}
                    </span>
                    <ChevronDown className="size-4 opacity-70" />
                  </Button>
                </DropdownMenuTrigger>
                <DropdownMenuContent align="end" className="w-[200px]">
                  <DropdownMenuItem onSelect={() => setAgent('all')}>全部智能体</DropdownMenuItem>
                  {AGENTS.map((item) => (
                    <DropdownMenuItem key={item.id} onSelect={() => setAgent(item.id)}>
                      {item.name}
                    </DropdownMenuItem>
                  ))}
                </DropdownMenuContent>
              </DropdownMenu>

              <div className="relative w-[180px]">
                <Search className="pointer-events-none absolute top-1/2 left-2.5 size-4 -translate-y-1/2 text-muted-foreground" />
                <Input
                  value={query}
                  onChange={(event) => setQuery(event.target.value)}
                  placeholder="搜索产物名称"
                  aria-label="搜索产物名称"
                  className="h-8 rounded-lg pl-8"
                />
              </div>

              <Tooltip>
                <TooltipTrigger asChild>
                  <Button
                    variant="outline"
                    size="icon-sm"
                    aria-label="排序"
                    onClick={() => setSortDesc((value) => !value)}
                  >
                    <ArrowUpDown className="size-4" />
                  </Button>
                </TooltipTrigger>
                <TooltipContent>按更新时间排序</TooltipContent>
              </Tooltip>

              <Tooltip>
                <TooltipTrigger asChild>
                  <Button
                    variant="outline"
                    size="icon-sm"
                    aria-label={panelOpen ? '收起详情栏' : '展开详情栏'}
                    aria-expanded={panelOpen}
                    onClick={() => setPanelOpen((value) => !value)}
                    className="hidden lg:inline-flex"
                  >
                    <PanelRight className="size-4" />
                  </Button>
                </TooltipTrigger>
                <TooltipContent>{panelOpen ? '收起详情栏' : '展开详情栏'}</TooltipContent>
              </Tooltip>

              {remote && (
                <Button
                  variant="outline"
                  size="pill"
                  onClick={() => void useStudio.getState().syncArtifacts()}
                  disabled={studio.busy}
                  title="从 Vela 已完成的回答同步产物"
                >
                  <RefreshCw className={cn('size-4', studio.busy && 'animate-spin')} />
                  同步 Vela
                </Button>
              )}
            </div>
          </div>

          {studio.error && (
            <div className="rounded-lg bg-destructive/10 px-3 py-2 text-[13px] leading-5 text-destructive">
              {studio.error}
            </div>
          )}

          {visible.length === 0 ? (
            <EmptyState
              title="暂无内容，快和 Vela 对话吧～"
              action={
                <Button asChild variant="dark" size="pill">
                  <a href="/">前往对话</a>
                </Button>
              }
            />
          ) : (
            <div className="overflow-x-auto">
              <Table>
                <TableHeader>
                  <TableRow>
                    <TableHead className="w-[30%]">名称</TableHead>
                    <TableHead className="w-[30%]">来源会话</TableHead>
                    <TableHead className="w-[30%]">更新时间</TableHead>
                    <TableHead className="w-[150px]">操作</TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {visible.map((item) => {
                    const Icon = KIND_ICON[item.kind];
                    return (
                      <TableRow
                        key={item.id}
                        tabIndex={0}
                        aria-selected={item.id === selectedId}
                        data-selected={item.id === selectedId}
                        onClick={() => select(item.id)}
                        onKeyDown={(event) => {
                          if (event.key !== 'Enter' && event.key !== ' ') return;
                          event.preventDefault();
                          select(item.id);
                        }}
                        className="cursor-pointer data-[selected=true]:bg-muted"
                      >
                        <TableCell>
                          <span className="flex items-center gap-2">
                            <Icon className="size-4 shrink-0 text-muted-foreground" />
                            <span className="truncate">{item.name}</span>
                          </span>
                        </TableCell>
                        <TableCell className="max-w-0 truncate text-muted-foreground">
                          {item.session}
                        </TableCell>
                        <TableCell className="text-muted-foreground">{item.updatedAt}</TableCell>
                        <TableCell onClick={(event) => event.stopPropagation()}>
                          <div className="flex items-center gap-1">
                            <Button
                              variant="ghost"
                              size="icon-xs"
                              aria-label={item.favorite ? '取消收藏' : '收藏'}
                              aria-pressed={item.favorite}
                              onClick={() => void toggle(item.id, { favorite: !item.favorite })}
                            >
                              <Star
                                className={cn(
                                  'size-4',
                                  item.favorite && 'fill-[var(--status-warning)] text-[var(--status-warning)]',
                                )}
                              />
                            </Button>
                            <Button
                              variant="ghost"
                              size="icon-xs"
                              aria-label={item.archived ? '取消归档' : '归档'}
                              aria-pressed={item.archived}
                              onClick={() => void toggle(item.id, { archived: !item.archived })}
                            >
                              <Archive className="size-4" />
                            </Button>
                            <Button
                              variant="ghost"
                              size="icon-xs"
                              aria-label="删除"
                              onClick={() => setPendingDelete(item)}
                            >
                              <X className="size-4" />
                            </Button>
                          </div>
                        </TableCell>
                      </TableRow>
                    );
                  })}
                </TableBody>
              </Table>
            </div>
          )}
        </PageContainer>
      </div>

      {/* 右侧可拖拽详情侧栏 */}
      {panelOpen && (
        <aside
          data-panel="artifact"
          style={{ width }}
          className="relative hidden shrink-0 border-l border-border bg-card lg:block"
        >
          <div
            data-panel-handle
            role="separator"
            aria-orientation="vertical"
            aria-label="调整详情栏宽度"
            aria-valuenow={width}
            aria-valuemin={MIN_PANEL}
            aria-valuemax={MAX_PANEL}
            tabIndex={0}
            onPointerDown={startDrag}
            onKeyDown={(event) => {
              if (event.key === 'ArrowLeft') setWidth((value) => Math.min(MAX_PANEL, value + 16));
              else if (event.key === 'ArrowRight') setWidth((value) => Math.max(MIN_PANEL, value - 16));
              else if (event.key === 'Home') setWidth(MIN_PANEL);
              else if (event.key === 'End') setWidth(MAX_PANEL);
              else return;
              event.preventDefault();
            }}
            className="absolute top-0 -left-[2px] h-full w-[4px] cursor-col-resize transition-colors hover:bg-primary/40"
          />
          {selected ? (
            <div className="flex h-full flex-col">
              <div className="flex h-[50px] shrink-0 items-center justify-between px-4">
                <span className="truncate text-sm leading-[22px] font-medium text-foreground">
                  {selected.name}
                </span>
                <Button
                  variant="ghost"
                  size="icon-xs"
                  aria-label="关闭"
                  onClick={() => {
                    setSelectedId(null);
                    setPanelOpen(false);
                  }}
                >
                  <X className="size-4" />
                </Button>
              </div>

              <div className="flex flex-col gap-3 px-4 pb-4">
                <div className="flex h-[160px] items-center justify-center rounded-xl border border-border bg-[var(--fill-1)]">
                  {(() => {
                    const Icon = KIND_ICON[selected.kind];
                    return <Icon className="size-10 text-muted-foreground" />;
                  })()}
                </div>

                <dl className="grid grid-cols-[72px_1fr] gap-y-2 text-[13px] leading-5">
                  <dt className="text-muted-foreground">类型</dt>
                  <dd className="text-foreground">{KIND_LABEL[selected.kind]}</dd>
                  <dt className="text-muted-foreground">来源会话</dt>
                  <dd className="text-foreground">{selected.session}</dd>
                  <dt className="text-muted-foreground">更新时间</dt>
                  <dd className="text-foreground">{selected.updatedAt}</dd>
                  <dt className="text-muted-foreground">大小</dt>
                  <dd className="text-foreground">{selected.size}</dd>
                </dl>

                <div className="mt-2 flex gap-2">
                  <Button
                    variant="outline"
                    size="pill"
                    className="flex-1"
                    onClick={() => void toggle(selected.id, { favorite: !selected.favorite })}
                  >
                    {selected.favorite ? '取消收藏' : '收藏'}
                  </Button>
                  <Button
                    variant="outline"
                    size="pill"
                    className="flex-1"
                    onClick={() => void toggle(selected.id, { archived: !selected.archived })}
                  >
                    {selected.archived ? '取消归档' : '归档'}
                  </Button>
                </div>
              </div>
            </div>
          ) : (
            <div className="flex h-full items-center justify-center px-6 text-center text-[13px] leading-5 text-muted-foreground">
              选择左侧产物查看详情
            </div>
          )}
        </aside>
      )}

      <AlertDialog
        open={pendingDelete !== null}
        onOpenChange={(open) => {
          if (!open) setPendingDelete(null);
        }}
      >
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>删除产物？</AlertDialogTitle>
            <AlertDialogDescription>
              「{pendingDelete?.name}」会被永久删除，此操作无法撤销。
            </AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel>取消</AlertDialogCancel>
            <AlertDialogAction
              onClick={() => {
                if (pendingDelete) void remove(pendingDelete.id);
                setPendingDelete(null);
              }}
            >
              删除
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
    </div>
  );
}
