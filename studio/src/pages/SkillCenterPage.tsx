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
import type { SkillDto } from '@/api/studio';
import { SKILL_CATEGORIES, SKILLS } from '@/data/mock';
import type { Skill } from '@/data/types';
import { useStudio } from '@/stores/studio';
import { PageContainer, PageHeader } from '@/components/common/Page';
import { UnderlineTabs } from '@/components/common/UnderlineTabs';
import { Skeleton } from '@/components/ui/skeleton';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';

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
  return <Icon className="h-4 w-4 text-[#737a87]" />;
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
    <button type="button" onClick={onClick} className="vs-surface-card flex w-full flex-col p-[16px] text-left">
      <span className="flex items-center gap-[6px]">
        <span className="truncate text-[14px] leading-[22px] font-semibold text-[#0c0d0d]">
          {skill.name}
        </span>
        {skill.verified && <BadgeCheck className="h-4 w-4 shrink-0 text-[#0ac2cc]" />}
        {skill.isNew && (
          <span className="rounded-[4px] bg-[#e8fff0] px-[4px] text-[10px] leading-[16px] text-[#07a35a]">
            NEW
          </span>
        )}
      </span>

      <span className="mt-[8px] flex flex-wrap gap-[6px]">
        {skill.tags.map((tag) => (
          <span key={tag} className="vs-tag">
            {tag}
          </span>
        ))}
      </span>

      <span className="mt-[8px] line-clamp-2 text-[12px] leading-[20px] text-[#8c8f8f]">
        {skill.description}
      </span>

      {!compact && (
        <span className="mt-[12px] flex items-center gap-[6px] text-[12px] leading-[20px] text-[#8c8f8f]">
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

  const visible: Skill[] = remote
    ? studio.skills.map(toUiSkill)
    : localFiltered.slice(0, count);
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
          void useStudio.getState().loadSkills(
            { tab, category, q: query.trim() || undefined, limit: PAGE_SIZE },
            { append: true },
          );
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
    <div className="vs-grid-bg min-h-full">
      <PageContainer>
        <PageHeader
          title="技能市场"
          subtitle={
            <>
              <span>发现更多好用技能，让你的智能体越来越高效！</span>
              <span className="inline-flex h-[22px] items-center gap-[4px] rounded-[6px] bg-[#e8fff0] px-[6px] text-[12px] leading-[18px] text-[#07a35a]">
                <BookOpen className="h-3.5 w-3.5" />
                技能使用手册
              </span>
            </>
          }
        />

        <section className="flex flex-col gap-[12px]">
          <h2 className="text-[16px] leading-[24px] font-semibold text-[#0c0d0d]">技能推荐</h2>
          <div className="grid grid-cols-5 gap-[16px]">
            {recommended.map((skill) => (
              <SkillCard key={skill.id} skill={skill} compact />
            ))}
          </div>
        </section>

        <div className="flex h-[32px] items-center justify-between gap-[16px]">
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

          <div className="flex items-center gap-[12px]">
            <div className="relative w-[180px]">
              <Search className="pointer-events-none absolute top-1/2 left-[10px] h-4 w-4 -translate-y-1/2 text-[#b2b7c2]" />
              <input
                value={query}
                onChange={(event) => setQuery(event.target.value)}
                placeholder="搜索技能"
                className="vs-input w-full pl-[32px]"
              />
            </div>

            <DropdownMenu>
              <DropdownMenuTrigger asChild>
                <button
                  type="button"
                  className="flex h-[32px] items-center gap-[6px] rounded-[12px] bg-[#212326] px-[12px] text-[14px] leading-[22px] text-white transition-colors hover:bg-[#2e3034]"
                >
                  创建技能
                  <ChevronDown className="h-3.5 w-3.5" />
                </button>
              </DropdownMenuTrigger>
              <DropdownMenuContent align="end">
                <DropdownMenuItem onSelect={() => void createSkill()}>从空白创建</DropdownMenuItem>
                <DropdownMenuItem disabled>从模板创建</DropdownMenuItem>
                <DropdownMenuItem disabled>导入技能包</DropdownMenuItem>
              </DropdownMenuContent>
            </DropdownMenu>
          </div>
        </div>

        <div className="flex flex-wrap items-center gap-[6px]">
          {categories.map((item) => (
            <button
              key={item}
              type="button"
              onClick={() => setCategory(item)}
              data-active={category === item}
              className="vs-chip"
            >
              {item}
            </button>
          ))}
          <DropdownMenu>
            <DropdownMenuTrigger asChild>
              <button type="button" className="vs-chip gap-[4px]">
                更多
                <ChevronDown className="h-3 w-3" />
              </button>
            </DropdownMenuTrigger>
            <DropdownMenuContent align="start">
              <DropdownMenuItem onSelect={() => setCategory('所有场景')}>重置筛选</DropdownMenuItem>
              <DropdownMenuItem onSelect={() => setCategory('数据分析')}>数据分析</DropdownMenuItem>
              <DropdownMenuItem onSelect={() => setCategory('协同办公')}>协同办公</DropdownMenuItem>
            </DropdownMenuContent>
          </DropdownMenu>
        </div>

        {studio.error && (
          <div className="rounded-[8px] bg-[#fff5f3] px-[12px] py-[8px] text-[13px] leading-[20px] text-[#e33232]">
            {studio.error}
          </div>
        )}

        <div className="grid grid-cols-4 gap-[16px]">
          {visible.map((skill) => (
            <SkillCard
              key={skill.id}
              skill={skill}
              onClick={remote ? () => void useStudio.getState().installSkill(skill.id) : undefined}
            />
          ))}
          {loading &&
            Array.from({ length: 4 }).map((_, index) => (
              <div key={`skeleton-${index}`} className="vs-surface-card flex flex-col gap-[10px] p-[16px]">
                <Skeleton className="h-[22px] w-[60%]" />
                <div className="flex gap-[6px]">
                  <Skeleton className="h-[20px] w-[48px]" />
                  <Skeleton className="h-[20px] w-[56px]" />
                </div>
                <Skeleton className="h-[14px] w-full" />
                <Skeleton className="h-[14px] w-[80%]" />
                <Skeleton className="h-[16px] w-[40px]" />
              </div>
            ))}
        </div>

        {visible.length === 0 && !loading && (
          <div className="py-[48px] text-center text-[14px] leading-[22px] text-[#8c8f8f]">
            没有符合条件的技能
          </div>
        )}

        <div ref={sentinelRef} className="h-[8px]" />
      </PageContainer>
    </div>
  );
}
