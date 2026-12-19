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
import type { ArtifactDto } from '@/api/studio';
import { AGENTS, ARTIFACTS } from '@/data/mock';
import type { Artifact } from '@/data/types';
import { useStudio } from '@/stores/studio';
import { PageContainer, PageHeader, EmptyState } from '@/components/common/Page';
import { UnderlineTabs } from '@/components/common/UnderlineTabs';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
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
      if (selectedId === id) setSelectedId(null);
      return;
    }
    setLocalArtifacts((prev) => prev.filter((item) => item.id !== id));
    if (selectedId === id) setSelectedId(null);
  };

  const startDrag = (event: React.PointerEvent) => {
    event.preventDefault();
    dragRef.current = { startX: event.clientX, startW: width };
    const onMove = (moveEvent: PointerEvent) => {
      const drag = dragRef.current;
      if (!drag) return;
      const next = drag.startW + (drag.startX - moveEvent.clientX);
      setWidth(Math.min(640, Math.max(320, next)));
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
      <div className="vs-grid-bg vs-scroll min-w-0 flex-1 overflow-y-auto">
        <PageContainer>
          <PageHeader title="产物中心" subtitle="为你管理所有历史对话中生成的产物" />

          <div className="flex h-[38px] items-center justify-between gap-[24px]">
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

            <div className="flex items-center gap-[12px]">
              <Select value={kind} onValueChange={setKind}>
                <SelectTrigger className="w-[180px]">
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
                  <button type="button" className="vs-select w-[180px]">
                    <span className="flex items-center gap-[8px]">
                      <span className="h-[24px] w-[24px] rounded-full bg-[#e5ecff]" />
                      <span className="text-[14px] leading-[22px] text-[#3b3d3d]">
                        {agent === 'all'
                          ? '全部智能体'
                          : (AGENTS.find((item) => item.id === agent)?.name ?? '全部智能体')}
                      </span>
                    </span>
                    <ChevronDown className="h-4 w-4 text-[#5f6672]" />
                  </button>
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
                <Search className="pointer-events-none absolute top-1/2 left-[10px] h-4 w-4 -translate-y-1/2 text-[#5f6672]" />
                <input
                  value={query}
                  onChange={(event) => setQuery(event.target.value)}
                  placeholder="搜索产物名称"
                  className="vs-input w-full pl-[32px]"
                />
              </div>

              <button
                type="button"
                aria-label="排序"
                onClick={() => setSortDesc((value) => !value)}
                className="vs-icon-btn"
              >
                <ArrowUpDown className="h-4 w-4" />
              </button>

              <button
                type="button"
                aria-label={panelOpen ? '收起详情栏' : '展开详情栏'}
                aria-expanded={panelOpen}
                onClick={() => setPanelOpen((value) => !value)}
                className="vs-icon-btn hidden lg:inline-flex"
              >
                <PanelRight className="h-4 w-4" />
              </button>

              {remote && (
                <button
                  type="button"
                  onClick={() => void useStudio.getState().syncArtifacts()}
                  disabled={studio.busy}
                  className="vs-select gap-[6px]"
                  title="从 Vela 已完成的回答同步产物"
                >
                  <RefreshCw className={`h-4 w-4 ${studio.busy ? 'animate-spin' : ''}`} />
                  同步 Vela
                </button>
              )}
            </div>
          </div>

          {studio.error && (
            <div className="rounded-[8px] bg-[#fff5f3] px-[12px] py-[8px] text-[13px] leading-[20px] text-[#b42318]">
              {studio.error}
            </div>
          )}

          {visible.length === 0 ? (
            <EmptyState
              title="暂无内容，快和 Vela 对话吧～"
              action={
                <a
                  href="/"
                  className="rounded-[12px] bg-[#212326] px-[12px] py-[5px] text-[14px] leading-[22px] text-white transition-colors hover:bg-[#2e3034]"
                >
                  前往对话
                </a>
              }
            />
          ) : (
            <div className="overflow-x-auto">
              <table className="vs-table">
              <thead>
                <tr>
                  <th className="w-[30%] rounded-tl-[6px]">名称</th>
                  <th className="w-[30%]">来源会话</th>
                  <th className="w-[30%]">更新时间</th>
                  <th className="w-[150px] rounded-tr-[6px]">操作</th>
                </tr>
              </thead>
              <tbody>
                {visible.map((item) => {
                  const Icon = KIND_ICON[item.kind];
                  return (
                    <tr
                      key={item.id}
                      tabIndex={0}
                      aria-selected={item.id === selectedId}
                      onClick={() => {
                        setSelectedId(item.id);
                        setPanelOpen(true);
                      }}
                      onKeyDown={(event) => {
                        if (event.key !== 'Enter' && event.key !== ' ') return;
                        event.preventDefault();
                        setSelectedId(item.id);
                        setPanelOpen(true);
                      }}
                      data-selected={item.id === selectedId}
                      className="cursor-pointer data-[selected=true]:bg-[#f1f3f5]"
                    >
                      <td>
                        <span className="flex items-center gap-[8px]">
                          <Icon className="h-4 w-4 shrink-0 text-[#5f6672]" />
                          <span className="truncate">{item.name}</span>
                        </span>
                      </td>
                      <td className="max-w-0 truncate text-[#5f6672]">{item.session}</td>
                      <td className="text-[#5f6672]">{item.updatedAt}</td>
                      <td onClick={(event) => event.stopPropagation()}>
                        <span className="flex items-center gap-[4px]">
                          <button
                            type="button"
                            aria-label="收藏"
                            onClick={() => void toggle(item.id, { favorite: !item.favorite })}
                            className="flex h-[26px] w-[26px] items-center justify-center rounded-[6px] text-[#5f6672] transition-colors hover:bg-[#eef1f4]"
                          >
                            <Star
                              className={`h-4 w-4 ${item.favorite ? 'fill-[#b45309] text-[#b45309]' : ''}`}
                            />
                          </button>
                          <button
                            type="button"
                            aria-label={item.archived ? '取消归档' : '归档'}
                            onClick={() => void toggle(item.id, { archived: !item.archived })}
                            className="flex h-[26px] w-[26px] items-center justify-center rounded-[6px] text-[#5f6672] transition-colors hover:bg-[#eef1f4]"
                          >
                            <Archive className="h-4 w-4" />
                          </button>
                          <button
                            type="button"
                            aria-label="删除"
                            onClick={() => setPendingDelete(item)}
                            className="flex h-[26px] w-[26px] items-center justify-center rounded-[6px] text-[#5f6672] transition-colors hover:bg-[#eef1f4]"
                          >
                            <X className="h-4 w-4" />
                          </button>
                        </span>
                      </td>
                    </tr>
                  );
                })}
              </tbody>
              </table>
            </div>
          )}
        </PageContainer>
      </div>

      {/* 右侧可拖拽详情侧栏 */}
      {panelOpen && (
      <aside
        data-panel="artifact"
        style={{ width }}
        className="relative hidden shrink-0 border-l border-[#e3e5eb] bg-white lg:block"
      >
        <div
          data-panel-handle
          role="separator"
          aria-orientation="vertical"
          aria-label="调整详情栏宽度"
          aria-valuenow={width}
          aria-valuemin={320}
          aria-valuemax={640}
          tabIndex={0}
          onPointerDown={startDrag}
          onKeyDown={(event) => {
            if (event.key === 'ArrowLeft') setWidth((value) => Math.min(640, value + 16));
            else if (event.key === 'ArrowRight') setWidth((value) => Math.max(320, value - 16));
            else if (event.key === 'Home') setWidth(320);
            else if (event.key === 'End') setWidth(640);
            else return;
            event.preventDefault();
          }}
          className="absolute top-0 -left-[2px] h-full w-[4px] cursor-col-resize transition-colors hover:bg-[#2563eb]/40"
        />
        {selected ? (
          <div className="flex h-full flex-col">
            <div className="flex h-[50px] shrink-0 items-center justify-between px-[16px]">
              <span className="truncate text-[14px] leading-[22px] font-medium text-[#0c0d0e]">
                {selected.name}
              </span>
              <button
                type="button"
                aria-label="关闭"
                onClick={() => {
                  setSelectedId(null);
                  setPanelOpen(false);
                }}
                className="flex h-[26px] w-[26px] items-center justify-center rounded-[6px] text-[#5f6672] transition-colors hover:bg-[#f1f1f1]"
              >
                <X className="h-4 w-4" />
              </button>
            </div>

            <div className="flex flex-col gap-[12px] px-[16px] pb-[16px]">
              <div className="flex h-[160px] items-center justify-center rounded-[12px] border border-[#e3e5eb] bg-[#fafbfc]">
                {(() => {
                  const Icon = KIND_ICON[selected.kind];
                  return <Icon className="h-10 w-10 text-[#5f6672]" />;
                })()}
              </div>

              <dl className="grid grid-cols-[72px_1fr] gap-y-[8px] text-[13px] leading-[20px]">
                <dt className="text-[#666d77]">类型</dt>
                <dd className="text-[#21252c]">{KIND_LABEL[selected.kind]}</dd>
                <dt className="text-[#666d77]">来源会话</dt>
                <dd className="text-[#21252c]">{selected.session}</dd>
                <dt className="text-[#666d77]">更新时间</dt>
                <dd className="text-[#21252c]">{selected.updatedAt}</dd>
                <dt className="text-[#666d77]">大小</dt>
                <dd className="text-[#21252c]">{selected.size}</dd>
              </dl>

              <div className="mt-[8px] flex gap-[8px]">
                <button
                  type="button"
                  onClick={() => void toggle(selected.id, { favorite: !selected.favorite })}
                  className="vs-select flex-1 justify-center"
                >
                  {selected.favorite ? '取消收藏' : '收藏'}
                </button>
                <button
                  type="button"
                  onClick={() => void toggle(selected.id, { archived: !selected.archived })}
                  className="vs-select flex-1 justify-center"
                >
                  {selected.archived ? '取消归档' : '归档'}
                </button>
              </div>
            </div>
          </div>
        ) : (
          <div className="flex h-full items-center justify-center px-[24px] text-center text-[13px] leading-[20px] text-[#666d77]">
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
