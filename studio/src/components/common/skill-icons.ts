import {
  BarChart3,
  Bell,
  BookOpen,
  FileText,
  FlaskConical,
  Layout,
  Search,
  Sheet,
  Sparkles,
  Terminal,
  type LucideIcon,
} from 'lucide-react';

/**
 * 统一的技能图标映射（Lucide）。
 * 后端返回的 `icon` 字段是字符串，这里集中解析成组件；
 * 未知值回退到 Sparkles。
 */
export const SKILL_ICONS: Record<string, LucideIcon> = {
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
};

export function skillIcon(name: string | undefined): LucideIcon {
  return SKILL_ICONS[name ?? ''] ?? Sparkles;
}
