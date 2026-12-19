import { useEffect, useState } from 'react';
import { LayoutGrid, List, Plus, Search, Sparkles } from 'lucide-react';
import type { TemplateDto } from '@/api/studio';
import { TEMPLATES } from '@/data/mock';
import type { PromptTemplate } from '@/data/types';
import { useStudio } from '@/stores/studio';
import { UnderlineTabs } from '@/components/common/UnderlineTabs';
import { cn } from '@/lib/utils';

const TABS = [
  { value: 'all', label: '全部模板' },
  {
    value: 'featured',
    label: (
      <span className="flex items-center gap-[4px]">
        精选模板
        <span className="rounded-[4px] bg-[#e8fff0] px-[4px] text-[10px] leading-[16px] text-[#046c3c]">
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
    <section className="mt-[40px] pb-[20px]">
      <div className="flex flex-wrap items-center justify-between gap-[10px] pb-[4px]">
        <UnderlineTabs items={TABS} value={tab} onValueChange={setTab} />

        <div className="flex items-center gap-[8px]">
          <button
            type="button"
            aria-label="模板推荐"
            className="group flex h-[32px] w-[32px] items-center justify-center rounded-[10px] border-[0.7px] border-transparent transition-colors hover:bg-[#f6f8fa]"
          >
            <Sparkles className="h-[18px] w-[18px] text-[#5f6672] transition-transform duration-300 group-hover:scale-110" />
          </button>
          <div className="relative w-[180px]">
            <Search className="pointer-events-none absolute top-1/2 left-[10px] h-4 w-4 -translate-y-1/2 text-[#5f6672]" />
            <input
              value={query}
              onChange={(event) => setQuery(event.target.value)}
              placeholder="搜索模板名称或描述"
              className="vs-input w-full pl-[32px]"
            />
          </div>
          <button
            type="button"
            aria-label={compact ? '卡片视图' : '紧凑视图'}
            onClick={() => setCompact((value) => !value)}
            className="vs-icon-btn"
          >
            {compact ? <LayoutGrid className="h-4 w-4" /> : <List className="h-4 w-4" />}
          </button>
        </div>
      </div>

      <div
        className={cn(
          'mt-[12px] flex pb-[20px]',
          compact ? 'flex-col gap-[8px]' : 'flex-wrap gap-x-[12px] gap-y-[20px]',
        )}
      >
        {tab === 'all' && !compact && (
          <button
            type="button"
            onClick={() => void createDraft()}
            className="flex h-[158px] w-[240px] flex-col justify-between rounded-[16px] border border-dashed border-[#dde2e9] bg-[#fafbfc] p-[16px] text-left transition-colors hover:border-[#5f6672] hover:bg-[#f6f8fa]"
          >
            <span className="text-[14px] leading-[22px] text-[#666d77]">沉淀可复用的提问模板</span>
            <span className="inline-flex h-[28px] w-fit items-center gap-[4px] rounded-[8px] border border-[#dde2e9] bg-white px-[8px] text-[12px] leading-[18px] text-[#42464e]">
              <Plus className="h-3.5 w-3.5" />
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
              className="vs-surface-card flex h-[56px] w-full items-center gap-[12px] px-[16px] text-left"
            >
              <Sparkles className="h-4 w-4 shrink-0 text-[#5f6672]" />
              <span className="w-[220px] shrink-0 truncate text-[14px] leading-[22px] font-medium text-[#0c0d0e]">
                {template.title}
              </span>
              <span className="min-w-0 flex-1 truncate text-[12px] leading-[20px] text-[#666d77]">
                {template.summary}
              </span>
              <span className="vs-tag shrink-0">{template.category}</span>
              <span className="w-[48px] shrink-0 text-right text-[12px] text-[#666d77]">
                {template.uses < 100 ? '<100' : template.uses}
              </span>
            </button>
          ) : (
            <button
              key={template.id}
              type="button"
              onClick={() => pick(template)}
              className="vs-surface-card group relative flex h-[158px] w-[240px] flex-col justify-between overflow-hidden p-[16px] text-left"
              style={{
                backgroundImage:
                  'radial-gradient(120px 80px at 100% 0%, rgba(10,194,204,0.12), transparent 70%)',
              }}
            >
              <span className="flex items-center gap-[6px] text-[12px] leading-[18px] text-[#666d77]">
                <Sparkles className="h-3.5 w-3.5 shrink-0" />
                <span className="truncate">{template.title}</span>
              </span>

              <span className="pointer-events-none absolute top-[12px] right-[12px] rounded-[8px] bg-[#212326] px-[8px] py-[3px] text-[12px] leading-[18px] text-white opacity-0 transition-opacity group-hover:opacity-100">
                使用模板
              </span>

              <span className="flex flex-col gap-[6px]">
                <span className="truncate text-[14px] leading-[22px] font-semibold text-[#0c0d0e]">
                  {template.title}
                </span>
                <span className="flex items-center justify-between">
                  <span className="vs-tag">{template.category}</span>
                  <span className="flex items-center gap-[4px] text-[12px] leading-[20px] text-[#666d77]">
                    <span className="h-[16px] w-[16px] rounded-full bg-[#e5ecff]" />
                    {template.uses < 100 ? '<100' : template.uses}
                  </span>
                </span>
              </span>
            </button>
          ),
        )}

        {visible.length === 0 && (
          <div className="w-full py-[32px] text-center text-[14px] leading-[22px] text-[#666d77]">
            没有符合条件的模板
          </div>
        )}
      </div>
    </section>
  );
}
