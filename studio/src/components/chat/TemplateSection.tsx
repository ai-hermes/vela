import { useEffect, useState } from 'react';
import { LayoutGrid, List, Plus, Search, Sparkles, Star, Trash2, Users } from 'lucide-react';
import { toast } from 'sonner';
import { cn } from 'cn';
import type { TemplateDto } from '@/api/studio';
import type { PromptTemplate } from '@/data/types';
import { useStudio } from '@/stores/studio';
import { useAuthStore } from '@/stores/auth';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { Textarea } from '@/components/ui/textarea';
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
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Field, FieldLabel } from '@/components/ui/field';
import { UnderlineTabs } from '@/components/common/UnderlineTabs';
import { EmptyState } from '@/components/common/EmptyState';

const TABS = [
  { value: 'all', label: '全部模板' },
  { value: 'favorited', label: '我收藏的' },
  { value: 'mine', label: '我创建的' },
];

function toUiTemplate(template: TemplateDto): PromptTemplate {
  return {
    id: template.id,
    title: template.title,
    summary: template.summary,
    category: template.category,
    uses: template.uses,
    author: template.author,
    favorited: template.favorited,
    mine: template.mine,
  };
}

const CARD_CLASS =
  'group relative flex h-[158px] w-[240px] flex-col justify-between overflow-hidden rounded-2xl border border-[var(--line-2)] bg-card p-4 text-left transition-shadow hover:border-[var(--text-4)] hover:shadow-[0_4px_16px_rgba(28,31,36,0.06)]';

interface TemplateSectionProps {
  onPick: (template: PromptTemplate) => void;
}

export function TemplateSection({ onPick }: TemplateSectionProps) {
  const studio = useStudio();
  const remote = studio.available;
  const oidc = useAuthStore((s) => s.oidc);

  const [tab, setTab] = useState('all');
  const [query, setQuery] = useState('');
  const [compact, setCompact] = useState(false);
  const [createOpen, setCreateOpen] = useState(false);
  const [title, setTitle] = useState('');
  const [summary, setSummary] = useState('');
  const [category, setCategory] = useState('数据分析');
  const [pendingDelete, setPendingDelete] = useState<TemplateDto | null>(null);

  // tab / 搜索交给 BFF（本地 Studio DB）
  useEffect(() => {
    if (!remote) return;
    void useStudio.getState().loadTemplates({ tab, q: query.trim() || undefined });
  }, [remote, tab, query]);

  const templates = studio.templates;
  const visible = templates.map(toUiTemplate);

  const openCreate = () => {
    setTitle('');
    setSummary('');
    setCategory('数据分析');
    setCreateOpen(true);
  };

  const submitCreate = async () => {
    if (!remote) return;
    if (!title.trim() || !summary.trim() || !category.trim()) {
      toast.error('请填写模板标题、内容和分类');
      return;
    }
    const ok = await useStudio.getState().createTemplate({
      title: title.trim(),
      summary: summary.trim(),
      category: category.trim(),
    });
    if (ok) {
      setCreateOpen(false);
      setTab('mine');
      await useStudio.getState().loadTemplates({ tab: 'mine', q: query.trim() || undefined });
      toast.success('已创建本地提问模板');
    } else {
      toast.error(useStudio.getState().error ?? '创建失败');
    }
  };

  const pick = (template: PromptTemplate) => {
    if (remote) void useStudio.getState().useTemplate(template.id);
    onPick(template);
  };

  const toggleFavorite = async (template: TemplateDto) => {
    if (!remote) return;
    const ok = await useStudio.getState().patchTemplate(template.id, { favorited: !template.favorited });
    if (!ok) toast.error(useStudio.getState().error ?? '操作失败');
  };

  const remove = async (template: TemplateDto) => {
    if (!remote) return;
    const ok = await useStudio.getState().deleteTemplate(template.id);
    if (ok) {
      await useStudio.getState().loadTemplates({ tab, q: query.trim() || undefined });
      toast.success(`已删除「${template.title}」`);
    } else {
      toast.error(useStudio.getState().error ?? '删除失败');
    }
  };

  return (
    <section className="mt-10 pb-5">
      <div className="flex flex-wrap items-center justify-between gap-2.5 pb-1">
        <div className="flex flex-col gap-1">
          <UnderlineTabs items={TABS} value={tab} onValueChange={setTab} />
          <span className="text-xs leading-[18px] text-muted-foreground">
            本地提问模板（保存在 Studio，不是 Agent 运行时技能）
          </span>
        </div>

        <div className="flex items-center gap-2">
          <div className="relative w-[180px]">
            <Search className="pointer-events-none absolute top-1/2 left-2.5 size-4 -translate-y-1/2 text-muted-foreground" />
            <Input
              value={query}
              onChange={(event) => setQuery(event.target.value)}
              placeholder="搜索模板名称或描述"
              aria-label="搜索模板"
              className="h-8 rounded-lg pl-8"
            />
          </div>
          <Button variant="dark" size="pill" onClick={openCreate} disabled={!remote}>
            <Plus className="size-3.5" />
            创建模板
          </Button>
          <Button
            variant="outline"
            size="icon-sm"
            aria-label={compact ? '卡片视图' : '紧凑视图'}
            onClick={() => setCompact((value) => !value)}
          >
            {compact ? <LayoutGrid className="size-4" /> : <List className="size-4" />}
          </Button>
        </div>
      </div>

      <div
        className={cn(
          'mt-3 flex pb-5',
          compact ? 'flex-col gap-2' : 'flex-wrap gap-x-3 gap-y-5',
        )}
      >
        {tab === 'all' && !compact && (
          <button
            type="button"
            onClick={openCreate}
            className="flex h-[158px] w-[240px] flex-col justify-between rounded-2xl border border-dashed border-[var(--line-2)] bg-[var(--fill-1)] p-4 text-left transition-colors hover:border-[var(--text-4)]"
          >
            <span className="text-sm leading-[22px] text-muted-foreground">沉淀可复用的提问模板</span>
            <span className="inline-flex h-7 w-fit items-center gap-1 rounded-lg border border-[var(--line-2)] bg-card px-2 text-xs leading-[18px] text-[var(--text-2)]">
              <Plus className="size-3.5" />
              创建
            </span>
          </button>
        )}

        {templates.map((template) =>
          compact ? (
            <div
              key={template.id}
              className="flex h-14 w-full items-center gap-3 rounded-2xl border border-[var(--line-2)] bg-card px-4 transition-shadow hover:shadow-[0_4px_16px_rgba(28,31,36,0.06)]"
            >
              <button
                type="button"
                onClick={() => pick(toUiTemplate(template))}
                className="flex min-w-0 flex-1 items-center gap-3 text-left"
              >
                <Sparkles className="size-4 shrink-0 text-muted-foreground" />
                <span className="w-[220px] shrink-0 truncate text-sm leading-[22px] font-medium text-foreground">
                  {template.title}
                </span>
                <span className="min-w-0 flex-1 truncate text-xs leading-5 text-muted-foreground">
                  {template.summary}
                </span>
                <span className="shrink-0 rounded bg-muted px-1.5 text-xs leading-[18px] text-[var(--text-2)]">
                  {template.category}
                </span>
              </button>
              {(template.mine || !oidc) && (
                <Button
                  variant="ghost"
                  size="icon-xs"
                  aria-label={template.favorited ? '取消收藏' : '收藏模板'}
                  aria-pressed={template.favorited}
                  onClick={() => void toggleFavorite(template)}
                >
                  <Star className={cn('size-4', template.favorited && 'fill-[var(--status-warning)] text-[var(--status-warning)]')} />
                </Button>
              )}
              {template.mine && (
                <Button
                  variant="ghost"
                  size="icon-xs"
                  aria-label={`删除模板 ${template.title}`}
                  onClick={() => setPendingDelete(template)}
                >
                  <Trash2 className="size-4" />
                </Button>
              )}
            </div>
          ) : (
            <div
              key={template.id}
              className={cn(CARD_CLASS, 'p-0')}
              style={{
                backgroundImage:
                  'radial-gradient(120px 80px at 100% 0%, color-mix(in oklab, var(--chart-4) 14%, transparent), transparent 70%)',
              }}
            >
              <button
                type="button"
                onClick={() => pick(toUiTemplate(template))}
                className="flex h-full w-full flex-col justify-between p-4 text-left"
              >
                <span className="flex items-center gap-1.5 pr-12 text-xs leading-[18px] text-muted-foreground">
                  <Sparkles className="size-3.5 shrink-0" />
                  <span className="truncate">{template.title}</span>
                </span>

                <span className="pointer-events-none absolute top-3 right-3 rounded-lg bg-foreground px-2 py-[3px] text-xs leading-[18px] text-background opacity-0 transition-opacity group-hover:opacity-100">
                  使用模板
                </span>

                <span className="flex flex-col gap-1.5">
                  <span className="truncate text-sm leading-[22px] font-semibold text-foreground">
                    {template.title}
                  </span>
                  <span className="flex items-center justify-between">
                    <span className="rounded bg-muted px-1.5 text-xs leading-[18px] text-[var(--text-2)]">
                      {template.category}
                    </span>
                    <span className="flex items-center gap-1 text-xs leading-5 text-muted-foreground">
                      <Users className="size-3.5 text-muted-foreground" aria-hidden />
                      本地使用 {template.uses} 次
                    </span>
                  </span>
                </span>
              </button>
              <div className="absolute top-2 right-2 flex items-center gap-0.5">
                {(template.mine || !oidc) && (
                  <Button
                    variant="ghost"
                    size="icon-xs"
                    aria-label={template.favorited ? '取消收藏' : '收藏模板'}
                    aria-pressed={template.favorited}
                    onClick={() => void toggleFavorite(template)}
                  >
                    <Star className={cn('size-4', template.favorited && 'fill-[var(--status-warning)] text-[var(--status-warning)]')} />
                  </Button>
                )}
                {template.mine && (
                  <Button
                    variant="ghost"
                    size="icon-xs"
                    aria-label={`删除模板 ${template.title}`}
                    onClick={() => setPendingDelete(template)}
                  >
                    <Trash2 className="size-4" />
                  </Button>
                )}
              </div>
            </div>
          ),
        )}

        {visible.length === 0 && (
          <div className="w-full">
            <EmptyState title="没有符合条件的模板" />
          </div>
        )}
      </div>

      <Dialog open={createOpen} onOpenChange={setCreateOpen}>
        <DialogContent>
          <DialogHeader>
            <DialogTitle>创建本地提问模板</DialogTitle>
            <DialogDescription>
              模板保存在 Studio 本地，用于填充输入框；不会改变 Agent 能力。
            </DialogDescription>
          </DialogHeader>
          <div className="flex flex-col gap-3">
            <Field className="gap-1.5">
              <FieldLabel htmlFor="template-title">标题</FieldLabel>
              <Input
                id="template-title"
                value={title}
                onChange={(event) => setTitle(event.target.value)}
                placeholder="例如：渠道转化漏斗分析"
                maxLength={120}
              />
            </Field>
            <Field className="gap-1.5">
              <FieldLabel htmlFor="template-summary">提问内容</FieldLabel>
              <Textarea
                id="template-summary"
                value={summary}
                onChange={(event) => setSummary(event.target.value)}
                placeholder="点击模板后填充到输入框的完整提问"
                rows={4}
                maxLength={2000}
              />
            </Field>
            <Field className="gap-1.5">
              <FieldLabel htmlFor="template-category">分类</FieldLabel>
              <Input
                id="template-category"
                value={category}
                onChange={(event) => setCategory(event.target.value)}
                placeholder="数据分析"
                maxLength={40}
              />
            </Field>
          </div>
          <DialogFooter>
            <Button variant="outline" size="pill" onClick={() => setCreateOpen(false)}>
              取消
            </Button>
            <Button variant="dark" size="pill" onClick={() => void submitCreate()} disabled={studio.busy}>
              创建
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      <AlertDialog
        open={pendingDelete !== null}
        onOpenChange={(open) => {
          if (!open) setPendingDelete(null);
        }}
      >
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>删除本地提问模板？</AlertDialogTitle>
            <AlertDialogDescription>
              「{pendingDelete?.title}」会从 Studio 本地目录移除，此操作无法撤销。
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
    </section>
  );
}
