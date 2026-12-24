import { useEffect, useMemo, useRef, useState } from 'react';
import { useIsMobile } from '@/components/hooks/use-mobile';
import {
  Download,
  File as FileIcon,
  PanelRight,
  RefreshCw,
  Search,
  Upload,
  X,
} from 'lucide-react';
import { toast } from 'sonner';
import { cn } from 'cn';
import type { ArtifactDto } from '@/api/studio';
import { artifactEmptyTitle, shouldShowArtifactLoadMore } from '@/data/artifacts';
import { useStudio } from '@/stores/studio';
import { PageContainer, PageHeader, EmptyState } from '@/components/common/Page';
import { DataTable } from '@/components/common/DataTable';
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
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetHeader,
  SheetTitle,
} from '@/components/ui/sheet';

const STATE_META: Record<string, { label: string; className: string }> = {
  pending: { label: '待上传', className: 'bg-[var(--status-warning)]/10 text-[var(--status-warning)]' },
  uploaded: { label: '已上传', className: 'bg-[var(--status-success)]/10 text-[var(--status-success)]' },
  expired: { label: '已过期', className: 'bg-muted text-muted-foreground' },
};

function fmt(iso: string | null): string {
  if (!iso) return '—';
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return '—';
  const pad = (n: number) => String(n).padStart(2, '0');
  return `${pad(date.getMonth() + 1)}-${pad(date.getDate())} ${pad(date.getHours())}:${pad(date.getMinutes())}`;
}

function formatSize(bytes: number | null): string {
  if (bytes === null || !Number.isFinite(bytes)) return '—';
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  if (bytes < 1024 * 1024 * 1024) return `${(bytes / (1024 * 1024)).toFixed(1)} MB`;
  return `${(bytes / (1024 * 1024 * 1024)).toFixed(1)} GB`;
}

function artifactName(item: ArtifactDto): string {
  return item.name ?? item.id;
}

function StateBadge({ state }: { state: string | null }) {
  const meta = STATE_META[state ?? ''] ?? {
    label: state ?? '未知',
    className: 'bg-muted text-muted-foreground',
  };
  return <Badge variant="secondary" className={cn('border-0', meta.className)}>{meta.label}</Badge>;
}

const MIN_PANEL = 320;
const MAX_PANEL = 640;

export function ArtifactCenterPage() {
  const studio = useStudio();
  const remote = studio.available;

  const [query, setQuery] = useState('');
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [width, setWidth] = useState(420);
  const [panelOpen, setPanelOpen] = useState(true);
  const [pendingDelete, setPendingDelete] = useState<ArtifactDto | null>(null);
  const [uploading, setUploading] = useState(false);
  const dragRef = useRef<{ startX: number; startW: number } | null>(null);
  const fileRef = useRef<HTMLInputElement>(null);
  const isMobile = useIsMobile();

  useEffect(() => {
    if (!remote) return;
    void useStudio.getState().loadArtifacts({ limit: 20 });
  }, [remote]);

  const visible = useMemo(() => {
    const needle = query.trim().toLowerCase();
    if (!needle) return studio.artifacts;
    return studio.artifacts.filter((item) => {
      const text = `${item.name ?? ''} ${item.mediaType ?? ''}`.toLowerCase();
      return text.includes(needle);
    });
  }, [studio.artifacts, query]);

  const selected = studio.artifacts.find((item) => item.id === selectedId) ?? null;
  const showLoadMore = shouldShowArtifactLoadMore(studio.artifactsCursor, query);

  const select = (id: string) => {
    setSelectedId(id);
    setPanelOpen(true);
  };

  const upload = async (file: File) => {
    if (!remote) return;
    setUploading(true);
    try {
      const ok = await useStudio.getState().uploadArtifact(file);
      if (ok) toast.success(`已上传「${file.name}」`);
      else toast.error(useStudio.getState().error ?? '上传失败');
    } finally {
      setUploading(false);
      if (fileRef.current) fileRef.current.value = '';
    }
  };

  const download = async (item: ArtifactDto) => {
    if (!remote) return;
    const ok = await useStudio.getState().downloadArtifact(item);
    if (!ok) toast.error(useStudio.getState().error ?? '下载失败');
  };

  const remove = async (id: string) => {
    if (remote && (await useStudio.getState().deleteArtifact(id)) && selectedId === id) setSelectedId(null);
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
          <PageHeader
            title="产物中心"
            subtitle="仅展示通过 Studio 上传的 Vela 控制面预签名产物（presigned artifacts）；运行时产物暂未接入（决策 L）"
          />

          <div className="flex flex-wrap items-center justify-between gap-3">
            <div className="relative w-[240px]">
              <Search className="pointer-events-none absolute top-1/2 left-2.5 size-4 -translate-y-1/2 text-muted-foreground" />
              <Input
                value={query}
                onChange={(event) => setQuery(event.target.value)}
                placeholder="筛选已加载产物名称或类型"
                aria-label="搜索产物名称"
                className="h-8 rounded-lg pl-8"
              />
            </div>

            <div className="flex flex-wrap items-center gap-2">
              <Button
                variant="outline"
                size="pill"
                onClick={() => void useStudio.getState().loadArtifacts({ limit: 20 })}
                disabled={studio.busy || !remote}
                title="刷新产物列表"
              >
                <RefreshCw className={cn('size-4', studio.busy && 'animate-spin')} />
                刷新
              </Button>

              <input
                ref={fileRef}
                type="file"
                className="hidden"
                aria-hidden
                onChange={(event) => {
                  const file = event.target.files?.[0];
                  if (file) void upload(file);
                }}
              />
              <Button
                variant="dark"
                size="pill"
                onClick={() => fileRef.current?.click()}
                disabled={studio.busy || uploading || !remote}
              >
                <Upload className="size-4" />
                {uploading ? '上传中…' : '上传产物'}
              </Button>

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
            </div>
          </div>

          {studio.error && (
            <div className="rounded-lg bg-destructive/10 px-3 py-2 text-[13px] leading-5 text-destructive">
              {studio.error}
            </div>
          )}

          {visible.length === 0 ? (
            <EmptyState
              title={artifactEmptyTitle({
                query,
                nextCursor: studio.artifactsCursor,
                loadedCount: studio.artifacts.length,
              })}
              action={
                remote ? (
                  <Button variant="dark" size="pill" onClick={() => fileRef.current?.click()} disabled={studio.busy || uploading}>
                    <Upload className="size-4" />
                    上传产物
                  </Button>
                ) : undefined
              }
            />
          ) : (
              <DataTable<ArtifactDto>
                rowId={(row) => row.id}
                pageSize={10}
                onRowClick={(row) => select(row.id)}
                selectedRowId={selectedId}
                columns={[
                  {
                    accessorKey: 'name',
                    header: '名称',
                    cell: (c) => (
                      <span className="flex items-center gap-2">
                        <FileIcon className="size-4 shrink-0 text-muted-foreground" />
                        <span className="truncate">{artifactName(c.row.original)}</span>
                      </span>
                    ),
                  },
                  {
                    accessorKey: 'state',
                    header: '状态',
                    cell: (c) => <StateBadge state={c.row.original.state} />,
                  },
                  {
                    accessorKey: 'mediaType',
                    header: '类型',
                    cell: (c) => <span className="text-muted-foreground">{c.row.original.mediaType ?? '—'}</span>,
                  },
                  {
                    id: 'size',
                    header: '大小',
                    enableSorting: false,
                    cell: (c) => <span className="text-muted-foreground">{formatSize(c.row.original.size)}</span>,
                  },
                  {
                    accessorKey: 'updatedAt',
                    header: '更新时间',
                    cell: (c) => <span className="text-muted-foreground">{fmt(c.row.original.updatedAt)}</span>,
                  },
                  {
                    id: 'actions',
                    header: '操作',
                    enableSorting: false,
                    cell: (c) => {
                      const item = c.row.original;
                      const downloadable = item.state === 'uploaded';
                      return (
                        <div className="flex items-center gap-1" onClick={(event) => event.stopPropagation()}>
                          <Tooltip>
                            <TooltipTrigger asChild>
                              <Button
                                variant="ghost"
                                size="icon-xs"
                                aria-label="下载"
                                disabled={!downloadable || studio.busy}
                                onClick={() => void download(item)}
                              >
                                <Download className="size-4" />
                              </Button>
                            </TooltipTrigger>
                            <TooltipContent>
                              {downloadable ? '下载' : '仅 uploaded 状态的产物可下载'}
                            </TooltipContent>
                          </Tooltip>
                          <Button
                            variant="ghost"
                            size="icon-xs"
                            aria-label="删除"
                            disabled={studio.busy}
                            onClick={() => setPendingDelete(item)}
                          >
                            <X className="size-4" />
                          </Button>
                        </div>
                      );
                    },
                  },
                ]}
                data={visible}
              />
          )}
          {showLoadMore && (
            <div className="flex justify-center">
              <Button
                variant="outline"
                size="pill"
                onClick={() => void useStudio.getState().loadArtifacts({ limit: 20 }, { append: true })}
                disabled={studio.busy}
              >
                加载更多
              </Button>
            </div>
          )}
        </PageContainer>
      </div>

      {/* 桌面端：可拖拽详情侧栏 */}
      {panelOpen && !isMobile && (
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
          <ArtifactDetail
            selected={selected}
            busy={studio.busy}
            onClose={() => {
              setSelectedId(null);
              setPanelOpen(false);
            }}
            onDownload={(item) => void download(item)}
          />
        </aside>
      )}

      {/* 移动端：详情抽屉 */}
      <Sheet
        open={isMobile && panelOpen && selected !== null}
        onOpenChange={(open) => {
          if (!open) {
            setSelectedId(null);
            setPanelOpen(false);
          }
        }}
      >
        <SheetContent side="right" showCloseButton={false} className="w-[min(90vw,420px)] p-0 lg:hidden">
          <SheetHeader className="sr-only">
            <SheetTitle>{selected ? artifactName(selected) : '产物详情'}</SheetTitle>
            <SheetDescription>产物详情</SheetDescription>
          </SheetHeader>
          <ArtifactDetail
            selected={selected}
            busy={studio.busy}
            onClose={() => {
              setSelectedId(null);
              setPanelOpen(false);
            }}
            onDownload={(item) => void download(item)}
          />
        </SheetContent>
      </Sheet>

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
              「{pendingDelete ? artifactName(pendingDelete) : ''}」会在控制面标记删除并移除存储对象，此操作无法撤销。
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

function ArtifactDetail({
  selected,
  busy,
  onClose,
  onDownload,
}: {
  selected: ArtifactDto | null;
  busy: boolean;
  onClose: () => void;
  onDownload: (item: ArtifactDto) => void;
}) {
  if (!selected) {
    return (
      <div className="flex h-full items-center justify-center px-6 text-center text-[13px] leading-5 text-muted-foreground">
        选择左侧产物查看详情
      </div>
    );
  }
  const downloadable = selected.state === 'uploaded';
  return (
    <div className="flex h-full flex-col">
      <div className="flex h-[50px] shrink-0 items-center justify-between px-4">
        <span className="truncate text-sm leading-[22px] font-medium text-foreground">{artifactName(selected)}</span>
        <Button variant="ghost" size="icon-xs" aria-label="关闭" onClick={onClose}>
          <X className="size-4" />
        </Button>
      </div>

      <div className="flex flex-col gap-3 overflow-y-auto px-4 pb-4">
        <div className="flex h-[120px] items-center justify-center rounded-xl border border-border bg-[var(--fill-1)]">
          <FileIcon className="size-10 text-muted-foreground" />
        </div>

        <dl className="grid grid-cols-[84px_1fr] gap-y-2 text-[13px] leading-5">
          <dt className="text-muted-foreground">状态</dt>
          <dd><StateBadge state={selected.state} /></dd>
          <dt className="text-muted-foreground">类型</dt>
          <dd className="break-all text-foreground">{selected.mediaType ?? '—'}</dd>
          <dt className="text-muted-foreground">大小</dt>
          <dd className="text-foreground">{formatSize(selected.size)}</dd>
          <dt className="text-muted-foreground">创建时间</dt>
          <dd className="text-foreground">{fmt(selected.createdAt)}</dd>
          <dt className="text-muted-foreground">更新时间</dt>
          <dd className="text-foreground">{fmt(selected.updatedAt)}</dd>
          <dt className="text-muted-foreground">上传时间</dt>
          <dd className="text-foreground">{fmt(selected.uploadedAt)}</dd>
          <dt className="text-muted-foreground">URI</dt>
          <dd className="break-all font-mono text-xs text-foreground">{selected.uri ?? '—'}</dd>
          <dt className="text-muted-foreground">Digest</dt>
          <dd className="break-all font-mono text-xs text-foreground">{selected.digest ?? '—'}</dd>
          <dt className="text-muted-foreground">ID</dt>
          <dd className="break-all font-mono text-xs text-foreground">{selected.id}</dd>
        </dl>

        <div className="mt-2 flex gap-2">
          <Button
            variant="outline"
            size="pill"
            className="flex-1"
            disabled={!downloadable || busy}
            onClick={() => onDownload(selected)}
            title={downloadable ? undefined : '仅 uploaded 状态的产物可下载'}
          >
            <Download className="size-4" />
            下载
          </Button>
        </div>
      </div>
    </div>
  );
}
