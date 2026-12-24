import { useEffect, useRef, useState } from 'react';
import { ChevronDown, Plus, Search, Trash2 } from 'lucide-react';
import { toast } from 'sonner';
import { cn } from 'cn';
import type { SkillDto } from '@/api/studio';
import { useStudio } from '@/stores/studio';
import { PageContainer, PageHeader } from '@/components/common/Page';
import { UnderlineTabs } from '@/components/common/UnderlineTabs';
import { EmptyState } from '@/components/common/EmptyState';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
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
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { Field, FieldLabel } from '@/components/ui/field';
import { Input } from '@/components/ui/input';
import { Skeleton } from '@/components/ui/skeleton';
import { Textarea } from '@/components/ui/textarea';
import { skillIcon } from '@/components/common/skill-icons';

function SkillIcon({ name }: { name: string }) {
  const Icon = skillIcon(name);
  return <Icon className="size-4 text-muted-foreground" />;
}

function SkillCard({
  skill,
  onDelete,
}: {
  skill: SkillDto;
  onDelete?: (skill: SkillDto) => void;
}) {
  return (
    <div className="surface-card flex w-full flex-col p-4 text-left">
      <span className="flex items-center gap-1.5">
        <SkillIcon name={skill.icon} />
        <span className="truncate text-sm leading-[22px] font-semibold text-foreground">
          {skill.name}
        </span>
        <Badge variant="secondary" className="ml-auto shrink-0">
          {skill.mine ? '我的' : '共享目录'}
        </Badge>
        {skill.mine && onDelete && (
          <Button
            variant="ghost"
            size="icon-xs"
            aria-label={`删除技能 ${skill.name}`}
            onClick={() => onDelete(skill)}
          >
            <Trash2 className="size-3.5" />
          </Button>
        )}
      </span>

      <span className="mt-2 flex flex-wrap gap-1.5">
        {skill.tags.map((tag) => (
          <Badge key={tag} variant="secondary">
            {tag}
          </Badge>
        ))}
      </span>

      <span className="mt-2 line-clamp-3 text-xs leading-5 text-muted-foreground">
        {skill.description}
      </span>
    </div>
  );
}

const PAGE_SIZE = 8;

export function SkillCenterPage() {
  const studio = useStudio();
  const remote = studio.available;

  const [tab, setTab] = useState('all');
  const [category, setCategory] = useState<string>('所有场景');
  const [query, setQuery] = useState('');
  const [createOpen, setCreateOpen] = useState(false);
  const [name, setName] = useState('');
  const [description, setDescription] = useState('');
  const [tagsInput, setTagsInput] = useState('');
  const [pendingDelete, setPendingDelete] = useState<SkillDto | null>(null);
  const loading = studio.busy;
  const sentinelRef = useRef<HTMLDivElement>(null);

  // 筛选与分页都交给 BFF（本地 Studio DB）
  useEffect(() => {
    if (!remote) return;
    void useStudio.getState().loadSkills({
      tab,
      category,
      q: query.trim() || undefined,
      limit: PAGE_SIZE,
    });
  }, [remote, tab, category, query]);

  const visible: SkillDto[] = studio.skills;
  const hasMore = studio.skillsCursor !== null;
  const categories = ['所有场景', ...studio.categories.filter((item) => item !== '所有场景')];

  useEffect(() => {
    const sentinel = sentinelRef.current;
    if (!sentinel || !hasMore) return;
    const observer = new IntersectionObserver(
      (entries) => {
        if (!entries[0]?.isIntersecting) return;
        if (remote) {
          void useStudio
            .getState()
            .loadSkills({ tab, category, q: query.trim() || undefined, limit: PAGE_SIZE }, { append: true });
        }
      },
      { rootMargin: '160px' },
    );
    observer.observe(sentinel);
    return () => observer.disconnect();
  }, [hasMore, remote, tab, category, query]);

  const openCreate = () => {
    setName('');
    setDescription('');
    setTagsInput(category === '所有场景' ? '' : category);
    setCreateOpen(true);
  };

  const submitCreate = async () => {
    if (!remote) return;
    const trimmedName = name.trim();
    const trimmedDescription = description.trim();
    if (!trimmedName || !trimmedDescription) {
      toast.error('请填写技能名称和说明');
      return;
    }
    const tags = tagsInput
      .split(/[,，]/)
      .map((item) => item.trim())
      .filter(Boolean);
    const ok = await useStudio.getState().createSkill({
      name: trimmedName,
      description: trimmedDescription,
      tags,
    });
    if (ok) {
      setCreateOpen(false);
      setTab('mine');
      await useStudio.getState().loadSkills({
        tab: 'mine',
        category,
        q: query.trim() || undefined,
        limit: PAGE_SIZE,
      });
      toast.success('已创建本地技能条目');
    } else {
      toast.error(useStudio.getState().error ?? '创建失败');
    }
  };

  const remove = async (skill: SkillDto) => {
    if (!remote) return;
    const ok = await useStudio.getState().deleteSkill(skill.id);
    if (ok) {
      await useStudio.getState().loadSkills({
        tab,
        category,
        q: query.trim() || undefined,
        limit: PAGE_SIZE,
      });
      toast.success(`已删除「${skill.name}」`);
    } else {
      toast.error(useStudio.getState().error ?? '删除失败');
    }
  };

  return (
    <div className="grid-bg min-h-full">
      <PageContainer>
        <PageHeader
          title="本地技能目录"
          subtitle={
            <span>
              这里维护 Studio 本地复用的技能说明与提示词目录，不会安装或注入到 Agent 运行时；Agent
              实际调用的工具与历史以会话中的「工具记录」为准。
            </span>
          }
        />

        <div className="flex flex-wrap items-center justify-between gap-4">
          <UnderlineTabs
            items={[
              { value: 'all', label: '全部' },
              { value: 'mine', label: '我的' },
            ]}
            value={tab}
            onValueChange={setTab}
          />

          <div className="flex max-w-full flex-wrap items-center gap-3">
            <div className="relative w-[180px]">
              <Search className="pointer-events-none absolute top-1/2 left-2.5 size-4 -translate-y-1/2 text-muted-foreground" />
              <Input
                value={query}
                onChange={(event) => setQuery(event.target.value)}
                placeholder="搜索技能说明"
                aria-label="搜索技能"
                className="h-8 rounded-lg pl-8"
              />
            </div>

            <Button variant="dark" size="pill" onClick={openCreate} disabled={!remote}>
              <Plus className="size-4" />
              创建条目
            </Button>
          </div>
        </div>

        <div className="flex flex-wrap items-center gap-1.5" role="group" aria-label="场景分类">
          {categories.map((item) => (
            <Button
              key={item}
              variant="ghost"
              size="sm"
              aria-pressed={category === item}
              onClick={() => setCategory(item)}
              className={cn(
                'h-[30px] rounded-lg border px-3 text-[13px] font-normal',
                category === item
                  ? 'border-transparent bg-[var(--fill-2)] text-foreground'
                  : 'border-[var(--line-2)] text-[var(--text-2)]',
              )}
            >
              {item}
            </Button>
          ))}
          {categories.length > 8 && (
            <DropdownMenu>
              <DropdownMenuTrigger asChild>
                <Button
                  variant="ghost"
                  size="sm"
                  className="h-[30px] gap-1 rounded-lg border border-[var(--line-2)] px-3 text-[13px] font-normal text-[var(--text-2)]"
                >
                  更多
                  <ChevronDown className="size-3" />
                </Button>
              </DropdownMenuTrigger>
              <DropdownMenuContent align="start">
                {categories.slice(8).map((item) => (
                  <DropdownMenuItem key={item} onSelect={() => setCategory(item)}>
                    {item}
                  </DropdownMenuItem>
                ))}
              </DropdownMenuContent>
            </DropdownMenu>
          )}
        </div>

        {studio.error && (
          <div className="rounded-lg bg-destructive/10 px-3 py-2 text-[13px] leading-5 text-destructive">
            {studio.error}
          </div>
        )}

        <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 xl:grid-cols-4">
          {visible.map((skill) => (
            <SkillCard
              key={skill.id}
              skill={skill}
              onDelete={(item) => setPendingDelete(item)}
            />
          ))}
          {loading &&
            Array.from({ length: 4 }).map((_, index) => (
              <div key={`skeleton-${index}`} className="surface-card flex flex-col gap-2.5 p-4">
                <Skeleton className="h-[22px] w-[60%]" />
                <div className="flex gap-1.5">
                  <Skeleton className="h-5 w-12" />
                  <Skeleton className="h-5 w-14" />
                </div>
                <Skeleton className="h-3.5 w-full" />
                <Skeleton className="h-3.5 w-[80%]" />
              </div>
            ))}
        </div>

        {visible.length === 0 && !loading && (
          <EmptyState title="没有符合条件的本地技能条目" />
        )}

        <div ref={sentinelRef} className="h-2" />

        <Dialog open={createOpen} onOpenChange={setCreateOpen}>
          <DialogContent>
            <DialogHeader>
              <DialogTitle>创建本地技能条目</DialogTitle>
              <DialogDescription>
                只写入 Studio 本地目录，供团队复用说明与提示词；不会安装到 Agent 运行时。
              </DialogDescription>
            </DialogHeader>
            <div className="flex flex-col gap-3">
              <Field className="gap-1.5">
                <FieldLabel htmlFor="skill-name">名称</FieldLabel>
                <Input
                  id="skill-name"
                  value={name}
                  onChange={(event) => setName(event.target.value)}
                  placeholder="例如：周报口径说明"
                  maxLength={80}
                />
              </Field>
              <Field className="gap-1.5">
                <FieldLabel htmlFor="skill-description">说明</FieldLabel>
                <Textarea
                  id="skill-description"
                  value={description}
                  onChange={(event) => setDescription(event.target.value)}
                  placeholder="描述这个技能条目的用途、输入与注意事项"
                  rows={4}
                  maxLength={2000}
                />
              </Field>
              <Field className="gap-1.5">
                <FieldLabel htmlFor="skill-tags">标签（逗号分隔）</FieldLabel>
                <Input
                  id="skill-tags"
                  value={tagsInput}
                  onChange={(event) => setTagsInput(event.target.value)}
                  placeholder="数据分析, 报告撰写"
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
              <AlertDialogTitle>删除本地技能条目？</AlertDialogTitle>
              <AlertDialogDescription>
                「{pendingDelete?.name}」会从 Studio 本地目录移除，此操作无法撤销。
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
    </div>
  );
}
