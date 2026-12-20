import { useEffect, useState } from 'react';
import { LayoutGrid, List, Plus, Search, Sparkles, Users } from 'lucide-react';
import { cn } from 'cn';
import type { TemplateDto } from '@/api/studio';
import { TEMPLATES } from '@/data/mock';
import type { PromptTemplate } from '@/data/types';
import { useStudio } from '@/stores/studio';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { UnderlineTabs } from '@/components/common/UnderlineTabs';
import { EmptyState } from '@/components/common/EmptyState';

const TABS = [
  { value: 'all', label: '全部模板' },
  {
    value: 'featured',
    label: (
      <span className="flex items-center gap-1">
        精选模板
        <span className="rounded bg-[var(--chart-2)]/10 px-1 text-[10px] leading-4 text-[var(--chart-2)]">
          NEW
        </span>
      </span>
    ),
  },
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
    featured: template.featured,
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

  const [localTemplates, setLocalTemplates] = useState<PromptTemplate[]>(TEMPLATES);
  const [tab, setTab] = useState('all');
  const [query, setQuery] = useState('');
  const [compact, setCompact] = useState(false);

  // Vela 模式：tab / 搜索交给后端
  useEffect(() => {
    if (!remote) return;
    void useStudio.getState().loadTemplates({ tab, q: query.trim() || undefined });
  }, [remote, tab, query]);

  const visible = remote
    ? studio.templates.map(toUiTemplate)
    : localTemplates.filter((template) => {
        if (tab === 'featured' && !template.featured) return false;
        if (tab === 'favorited' && !template.favorited) return false;
        if (tab === 'mine' && !template.mine) return false;
        if (query.trim()) {
          const q = query.trim().toLowerCase();
          return (
            template.title.toLowerCase().includes(q) || template.summary.toLowerCase().includes(q)
          );
        }
        return true;
      });

  const createDraft = async () => {
    if (remote) {
      await useStudio.getState().createTemplate({
        title: '未命名模板',
        summary: '点击填充到输入框后继续编辑',
        category: '数据分析',
      });
      setTab('mine');
      return;
    }
    const draft: PromptTemplate = {
      id: `tpl-${Date.now()}`,
      title: '未命名模板',
      summary: '点击填充到输入框后继续编辑',
      category: '数据分析',
      uses: 0,
      author: '我',
      favorited: false,
      mine: true,
      featured: false,
    };
    setLocalTemplates((prev) => [draft, ...prev]);
    setTab('mine');
  };

  const pick = (template: PromptTemplate) => {
    if (remote) void useStudio.getState().useTemplate(template.id);
    onPick(template);
  };

  return (
    <section className="mt-10 pb-5">
      <div className="flex flex-wrap items-center justify-between gap-2.5 pb-1">
        <UnderlineTabs items={TABS} value={tab} onValueChange={setTab} />

        <div className="flex items-center gap-2">
          <Button variant="ghost" size="icon-sm" aria-label="模板推荐">
            <Sparkles className="size-[18px] text-muted-foreground" />
          </Button>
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
            onClick={() => void createDraft()}
            className="flex h-[158px] w-[240px] flex-col justify-between rounded-2xl border border-dashed border-[var(--line-2)] bg-[var(--fill-1)] p-4 text-left transition-colors hover:border-[var(--text-4)]"
          >
            <span className="text-sm leading-[22px] text-muted-foreground">沉淀可复用的提问模板</span>
            <span className="inline-flex h-7 w-fit items-center gap-1 rounded-lg border border-[var(--line-2)] bg-card px-2 text-xs leading-[18px] text-[var(--text-2)]">
              <Plus className="size-3.5" />
              创建
            </span>
          </button>
        )}

        {visible.map((template) =>
          compact ? (
            <button
              key={template.id}
              type="button"
              onClick={() => pick(template)}
              className="flex h-14 w-full items-center gap-3 rounded-2xl border border-[var(--line-2)] bg-card px-4 text-left transition-shadow hover:shadow-[0_4px_16px_rgba(28,31,36,0.06)]"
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
              <span className="w-12 shrink-0 text-right text-xs text-muted-foreground">
                {template.uses < 100 ? '<100' : template.uses}
              </span>
            </button>
          ) : (
            <button
              key={template.id}
              type="button"
              onClick={() => pick(template)}
              className={CARD_CLASS}
              style={{
                backgroundImage:
                  'radial-gradient(120px 80px at 100% 0%, color-mix(in oklab, var(--chart-4) 14%, transparent), transparent 70%)',
              }}
            >
              <span className="flex items-center gap-1.5 text-xs leading-[18px] text-muted-foreground">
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
                    {template.uses < 100 ? '<100' : template.uses}
                  </span>
                </span>
              </span>
            </button>
          ),
        )}

        {visible.length === 0 && (
          <div className="w-full">
            <EmptyState title="没有符合条件的模板" />
          </div>
        )}
      </div>
    </section>
  );
}
