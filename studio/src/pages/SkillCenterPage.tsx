import { useEffect, useMemo, useRef, useState } from 'react';
import {
  BadgeCheck,
  BarChart3,
  Bell,
  BookOpen,
  ChevronDown,
  FileText,
  FlaskConical,
  Layout,
  Search,
  Sheet,
  Sparkles,
  Terminal,
} from 'lucide-react';
import { cn } from 'cn';
import type { SkillDto } from '@/api/studio';
import { SKILL_CATEGORIES, SKILLS } from '@/data/mock';
import type { Skill } from '@/data/types';
import { useStudio } from '@/stores/studio';
import { PageContainer, PageHeader } from '@/components/common/Page';
import { UnderlineTabs } from '@/components/common/UnderlineTabs';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { Input } from '@/components/ui/input';
import { Skeleton } from '@/components/ui/skeleton';

const ICONS = {
  chart: BarChart3,
  sheet: Sheet,
  book: BookOpen,
  layout: Layout,
  doc: FileText,
  terminal: Terminal,
  flask: FlaskConical,
  search: Search,
  sparkles: Sparkles,
  bell: Bell,
} as const;

function SkillIcon({ name }: { name: string }) {
  const Icon = ICONS[name as keyof typeof ICONS] ?? Sparkles;
  return <Icon className="size-4 text-muted-foreground" />;
}

function toUiSkill(skill: SkillDto): Skill {
  return {
    id: skill.id,
    name: skill.name,
    description: skill.description,
    tags: skill.tags,
    installs: skill.installsLabel,
    official: skill.official,
    featured: skill.featured,
    mine: skill.mine,
    isNew: skill.isNew,
    verified: skill.verified,
    icon: skill.icon,
  };
}

function SkillCard({
  skill,
  compact = false,
  onClick,
}: {
  skill: Skill;
  compact?: boolean;
  onClick?: () => void;
}) {
  return (
    <button
      type="button"
      onClick={onClick}
      className="surface-card flex w-full flex-col p-4 text-left"
    >
      <span className="flex items-center gap-1.5">
        <span className="truncate text-sm leading-[22px] font-semibold text-foreground">
          {skill.name}
        </span>
        {skill.verified && <BadgeCheck className="size-4 shrink-0 text-[var(--chart-4)]" />}
        {skill.isNew && (
          <Badge variant="secondary" className="border-0 bg-[var(--status-success)]/10 text-[var(--status-success)]">
            NEW
          </Badge>
        )}
      </span>

      <span className="mt-2 flex flex-wrap gap-1.5">
        {skill.tags.map((tag) => (
          <Badge key={tag} variant="secondary">
            {tag}
          </Badge>
        ))}
      </span>

      <span className="mt-2 line-clamp-2 text-xs leading-5 text-muted-foreground">
        {skill.description}
      </span>

      {!compact && (
        <span className="mt-3 flex items-center gap-1.5 text-xs leading-5 text-muted-foreground">
          <SkillIcon name={skill.icon} />
          {skill.installs}
        </span>
      )}
    </button>
  );
}

const PAGE_SIZE = 8;

export function SkillCenterPage() {
  const studio = useStudio();
  const remote = studio.available;

  const [tab, setTab] = useState('all');
  const [category, setCategory] = useState<string>('所有场景');
  const [query, setQuery] = useState('');
  const [count, setCount] = useState(PAGE_SIZE);
  const [loading, setLoading] = useState(false);
  const sentinelRef = useRef<HTMLDivElement>(null);

  // Vela 模式：筛选与分页都交给后端
  useEffect(() => {
    if (!remote) return;
    void useStudio.getState().loadSkills({
      tab,
      category,
      q: query.trim() || undefined,
      limit: PAGE_SIZE,
    });
  }, [remote, tab, category, query]);

  const localFiltered = useMemo(() => {
    return SKILLS.filter((skill) => {
      if (tab === 'official' && !skill.official) return false;
      if (tab === 'featured' && !skill.featured) return false;
      if (tab === 'mine' && !skill.mine) return false;
      if (category !== '所有场景' && !skill.tags.includes(category)) return false;
      if (query.trim()) {
        const q = query.trim().toLowerCase();
        return skill.name.toLowerCase().includes(q) || skill.description.toLowerCase().includes(q);
      }
      return true;
    });
  }, [tab, category, query]);

  useEffect(() => {
    setCount(PAGE_SIZE);
  }, [tab, category, query]);

  const visible: Skill[] = remote ? studio.skills.map(toUiSkill) : localFiltered.slice(0, count);
  const hasMore = remote ? studio.skillsCursor !== null : count < localFiltered.length;
  const categories = remote && studio.categories.length > 0 ? studio.categories : SKILL_CATEGORIES;
  const recommended: Skill[] = remote
    ? studio.recommended.map(toUiSkill)
    : SKILLS.filter((skill) => skill.featured).slice(0, 5);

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
          return;
        }
        setLoading(true);
        setTimeout(() => {
          setCount((value) => value + PAGE_SIZE);
          setLoading(false);
        }, 600);
      },
      { rootMargin: '160px' },
    );
    observer.observe(sentinel);
    return () => observer.disconnect();
  }, [hasMore, remote, tab, category, query, count]);

  const createSkill = async () => {
    if (!remote) return;
    await useStudio.getState().createSkill({
      name: '未命名技能',
      description: '我创建的自定义技能草稿：把常用分析步骤固化为一键技能。',
      tags: [category === '所有场景' ? '数据分析' : category],
    });
    setTab('mine');
  };

  return (
    <div className="grid-bg min-h-full">
      <PageContainer>
        <PageHeader
          title="技能市场"
          subtitle={
            <>
              <span>发现更多好用技能，让你的智能体越来越高效！</span>
              <Badge variant="secondary" className="border-0 bg-[var(--status-success)]/10 text-[var(--status-success)]">
                <BookOpen className="size-3.5" />
                技能使用手册
              </Badge>
            </>
          }
        />

        <section className="flex flex-col gap-3">
          <h2 className="text-base leading-6 font-semibold text-foreground">技能推荐</h2>
          <div className="grid grid-cols-5 gap-4">
            {recommended.map((skill) => (
              <SkillCard key={skill.id} skill={skill} compact />
            ))}
          </div>
        </section>

        <div className="flex h-8 items-center justify-between gap-4">
          <UnderlineTabs
            items={[
              { value: 'all', label: '全部' },
              { value: 'official', label: '官方' },
              { value: 'featured', label: '精选' },
              { value: 'mine', label: '我的' },
            ]}
            value={tab}
            onValueChange={setTab}
          />

          <div className="flex items-center gap-3">
            <div className="relative w-[180px]">
              <Search className="pointer-events-none absolute top-1/2 left-2.5 size-4 -translate-y-1/2 text-muted-foreground" />
              <Input
                value={query}
                onChange={(event) => setQuery(event.target.value)}
                placeholder="搜索技能"
                aria-label="搜索技能"
                className="h-8 rounded-lg pl-8"
              />
            </div>

            <DropdownMenu>
              <DropdownMenuTrigger asChild>
                <Button variant="dark" size="pill">
                  创建技能
                  <ChevronDown className="size-3.5" />
                </Button>
              </DropdownMenuTrigger>
              <DropdownMenuContent align="end">
                <DropdownMenuItem onSelect={() => void createSkill()}>从空白创建</DropdownMenuItem>
                <DropdownMenuItem disabled>从模板创建</DropdownMenuItem>
                <DropdownMenuItem disabled>导入技能包</DropdownMenuItem>
              </DropdownMenuContent>
            </DropdownMenu>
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
              <DropdownMenuItem onSelect={() => setCategory('所有场景')}>重置筛选</DropdownMenuItem>
              <DropdownMenuItem onSelect={() => setCategory('数据分析')}>数据分析</DropdownMenuItem>
              <DropdownMenuItem onSelect={() => setCategory('协同办公')}>协同办公</DropdownMenuItem>
            </DropdownMenuContent>
          </DropdownMenu>
        </div>

        {studio.error && (
          <div className="rounded-lg bg-destructive/10 px-3 py-2 text-[13px] leading-5 text-destructive">
            {studio.error}
          </div>
        )}

        <div className="grid grid-cols-4 gap-4">
          {visible.map((skill) => (
            <SkillCard
              key={skill.id}
              skill={skill}
              onClick={remote ? () => void useStudio.getState().installSkill(skill.id) : undefined}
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
                <Skeleton className="h-4 w-10" />
              </div>
            ))}
        </div>

        {visible.length === 0 && !loading && (
          <div className="py-12 text-center text-sm leading-[22px] text-muted-foreground">
            没有符合条件的技能
          </div>
        )}

        <div ref={sentinelRef} className="h-2" />
      </PageContainer>
    </div>
  );
}
