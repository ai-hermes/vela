# Vela Studio 前端评审（UI/UX Pro Max）

评审对象：`studio/src`（Vite + React 19 + TS + Tailwind v4 + 手写 shadcn 风格组件 + `vs-*` 样式层）
评审依据：`ui-ux-pro-max` skill（141 条 UX 规则 / shadcn 栈指南 / `--design-system` 建议）+ 代码实测（grep、对比度计算）

---

## 0. 结论

1. **视觉层仍然是 iDA 的像素级复刻**：`vs-*` 样式层（40 个类）+ 组件里 **309 处硬编码色值（29 个文件）**。这层是"独立化"要摆脱的核心。
2. **组件层是手写的 shadcn 风格**（11 个 `components/ui/*`），不是 CLI 生成的，会和上游漂移；shadcn 生态里成熟的 **Sidebar / DataTable / Sheet / Resizable / Sonner / AlertDialog / Field / Empty / Command / Pagination** 都没用上。
3. **可访问性是当前最大风险**：焦点不可见、键盘不可达、对比度不达标、无 `prefers-reduced-motion`、流式无 `aria-live`、危险操作无确认。
4. **没有暗色、没有响应式**（断点只有 2 处），而 skill 给内部工具的建议是 light+dark、mobile-first、App Shell 模式。
5. 建议路径：**先补可访问性（P0，不动结构）→ 组件层换成 shadcn CLI 生成的组件并删掉 `vs-*`（P1）→ App Shell + DataTable（P2）→ 对话体验重做（P3）→ 响应式/i18n/回归测试（P4）**。

---

## 1. 现状盘点

| 维度 | 现状 |
| --- | --- |
| 样式 | `src/index.css`：token（`:root`）+ `@layer components` 里的 40 个 `vs-*` 类 + conic 描边动画 |
| 组件 | `components/ui/`：button / input / badge / card / avatar / skeleton / tabs / dropdown-menu / tooltip / select / dialog（手写，Radix 原语） |
| 业务组件 | `shell/`（AppShell、Sidebar、AgentSelector、HistoryList、UserFooter、AppHeader、AccountDialog）、`chat/`（PromptComposer、Hero、SceneChips、TemplateSection、MessageList、blocks、Markdown）、`common/`（Page、UnderlineTabs） |
| 页面 | `/`、`/session/:id`、`/scheduled`、`/artifacts`、`/skills` |
| 来自 iDA 的版式 | 侧栏 280/60、灰底 + 白卡 r=20、50px header pill、首页列 800 / 聊天列 848 / 列表列 1600、conic 旋转描边、模板卡 240×158… |
| 占位控件（无行为） | 页脚 4 个图标按钮、header 的编辑/协作/会话设置、「保存为模板」（只改文案）、场景胶囊（只存选中值）、技能「更多」 |

---

## 2. 问题清单

### Critical / High

| # | 问题 | 证据 | 规则 | 建议 |
| --- | --- | --- | --- | --- |
| 1 | **焦点不可见**：只有 `ui/button`、`ui/tabs` 有 `focus-visible`；`vs-*` 的按钮/导航/输入/chip/表格行全都没有焦点环 | 全仓 `focus-visible|focus:ring` 仅 2 处 | `focus-states`、`keyboard-nav` | 统一用 shadcn 组件（自带 ring）或给所有可交互元素加 `focus-visible:ring-2 ring-ring` |
| 2 | **键盘不可达**：历史条目的「更多操作」只在 hover 出现；产物表整行 `onClick` 选中 | `HistoryList.tsx:88`（`hidden group-hover:flex`）、`ArtifactCenterPage.tsx:271`（`<tr onClick>`） | `hover-vs-tap`、`keyboard-nav` | 行内动作用 `DropdownMenu` 常驻（hover/focus 都可见）；可点击行改成行内按钮或给 `tr` 加 `tabIndex`+`onKeyDown`+`aria-selected` |
| 3 | **对比度不达标**（正文 4.5:1）：`#737a87` 4.32、`#8c8f8f` 3.26/3.10、占位 `#b2b7c2` 2.01、状态 chip 3.13–3.87、品牌 `#3772ff` 4.19 | 实测计算 | `color-contrast` | 次要文字提到 ≥ `#5b616b` 一档；状态 chip 用深色字（如 `#046c3c` / `#b42318` / `#8a5a00`） |
| 4 | **颜色写死在组件**：309 处 hex / 29 个文件 | `grep -c '#[0-9a-f]\{6\}'` | shadcn：`Use CSS variables for colors`（High） | 全部收敛到语义 token（`--muted-foreground` 等），组件里只写 token 类名 |
| 5 | **没有暗色**：无 `.dark` 语义变量 | `grep '.dark|dark:'` ≈ 1 | `dark-mode-pairing`、shadcn `Support dark mode`（High） | 用 OKLCH 定义 `:root` + `.dark` 两套语义变量 + `@theme inline` |
| 6 | **没有响应式**：断点 2 处；侧栏固定 280、列宽固定 800/848/1600 | `grep 'sm:|md:|lg:'` = 2 | `mobile-first`、`breakpoint-consistency`、`horizontal-scroll`、`container-width` | shadcn `Sidebar`（移动端自动 `Sheet`）+ 表格 `overflow-x-auto`/卡片化 + `max-w-*` 容器 |
| 7 | **危险操作无确认**：删除任务 / 产物 / 会话直接执行 | `ScheduledTaskPage` 删除按钮、`ArtifactCenterPage` 删除按钮、`HistoryList` 删除会话 | `Confirmation Dialogs`（High） | `AlertDialog` 二次确认（任务/产物）；会话删除给 toast + 撤销 |
| 8 | **表单问题**：登录框只有 placeholder 没有 `<label>`；无效时禁用提交按钮；错误提示没有 `role="alert"`/焦点 | `AccountDialog.tsx:109,156` | `form-labels`、`Focusable Error Summary`、`Submit Button Not Pre-Disabled` | `Field` + `Label`；提交按钮保持可用、点击后内联报错；错误块 `role="alert" tabIndex={-1}` 并移动焦点 |
| 9 | **流式内容无 `aria-live`**：屏幕阅读器不会播报生成中的内容 | `grep aria-live` = 0 | `voiceover-sr`、`contextual-live-badge-updates` | 答案容器 `aria-live="polite"` + `aria-busy`；状态变化用完整短句播报 |
| 10 | **状态只靠颜色**：侧栏「进行中」只是一个青色圆点 | `HistoryList` running dot | `color-not-only` | 加图标/`sr-only` 文案（"进行中"） |
| 11 | **无限动画 + 模糊**：conic 描边 `10s linear infinite` + `filter: blur(14px)`，且没有 `prefers-reduced-motion` | `index.css:445` | `reduced-motion`、`main-thread-budget`、`blur-purpose` | 加 `@media (prefers-reduced-motion: reduce)` 关闭；空闲态不动画，只在生成中开；blur 只留给遮罩 |
| 12 | **拖拽无替代**：产物右侧栏只能拖拽调宽 | `ArtifactCenterPage` `startDrag` | `dragging-alternative`（WCAG 2.2 AA） | 用 shadcn `Resizable`，并提供折叠/预设宽度按钮 |
| 13 | **表格能力不足**：无 `overflow-x-auto` 包裹、无排序/分页/批量选择、行动作是三个并排图标 | 三个列表页 | `Table Handling`、`Bulk Actions` | TanStack DataTable（排序、分页、行选择、列显隐、行菜单） |

### Medium / Low

| # | 问题 | 证据 | 建议 |
| --- | --- | --- | --- |
| 14 | 占位控件（无行为）：页脚 4 个按钮、header 3 个 pill、「保存为模板」、场景胶囊 | `UserFooter.tsx:52-58`、`AppHeader.tsx:30-46` | 独立化时逐个决定：删除 / 接真实功能 / 明确标注 TODO |
| 15 | 字号体系偏小：正文 14px、说明 12px，无 16px 基准 | 全局 | 定义 type scale（14/16/20/24/32），移动端正文 ≥16px；行高 1.5–1.75 |
| 16 | 侧栏折叠动画 `width`（布局属性） | `index.css` `.vs-sidebar` transition | 改 `transform` 或用 shadcn Sidebar 的做法 |
| 17 | 无 skip link、无面包屑 | — | 加 "跳到主内容"；列表→详情用 `Breadcrumb` |
| 18 | 图表：单序列折线无 tooltip / legend | `blocks.tsx` `ChartBlock` | 加 tooltip、`role="img"` + `aria-label`（已有 role）、可选 legend |
| 19 | i18n 硬编码中文 | 全仓 | 抽文案表（后续） |
| 20 | 组件层未用 shadcn CLI 生成 | `components/ui/*` 手写 | `npx shadcn@latest add …` 重新生成，避免漂移 |

---

## 3. 独立化 + shadcn 重构方案

### 3.1 设计方向（skill `--design-system` 建议）

- **Pattern**：App Shell（Sidebar + 筛选/搜索条 + 状态条 + 主数据表 + 详情面板），内部工具优先"扫描速度、键盘、密度"，不要营销 hero
- **Style**：Minimalism & Swiss，light + dark
- **建议色板**（可把 primary 换成 Vela 品牌色，但必须过 4.5:1）：
  primary `#1E3A5F` / secondary `#2563EB` / accent `#059669` / bg `#F8FAFC` / fg `#0F172A` / muted `#F1F3F5` / border `#E4E7EB` / destructive `#DC2626`
- **字体**：Outfit + Work Sans（中文仍需 PingFang SC / Noto Sans SC 兜底）
- **动效**：200–250ms hover、克制阴影、尊重 reduced-motion

### 3.2 组件映射（`vs-*` → shadcn）

| 现在 | 换成 | 备注 |
| --- | --- | --- |
| `vs-sidebar` / `vs-nav-item` / `vs-history-item` / `vs-footer-btn` | `Sidebar`（Provider/Content/Group/Menu/MenuButton/MenuAction/Footer/Rail）+ `Sheet` + `Tooltip` | 折叠、移动端抽屉、键盘导航都自带 |
| `vs-header-pill` | `Button variant="outline" size="sm"` / `Breadcrumb` | |
| `vs-agent-pill` | `DropdownMenu` + `Avatar` + `Badge` | 显示 `isolationPolicy` |
| `vs-input` / `vs-select` / `vs-icon-btn` | `Input`（`InputGroup` 放前缀图标）/ `Select` / `Button variant="ghost" size="icon"` | |
| `vs-tab` + `vs-ink` | `Tabs` | 墨条用 Tabs 默认指示器或 `NavigationMenu` |
| `vs-surface-card` / `vs-chip` / `vs-tag` | `Card` / `ToggleGroup` + `Badge` / `Badge` | |
| `vs-table` | `Table` + TanStack DataTable | 排序、分页、行选择、行菜单 |
| `vs-prompt-ring` / `vs-prompt-surface` / `vs-editor` / `vs-send-btn` / `vs-mode-pill` / `vs-toolbar-btn` | `Card` + `Textarea` + `Button` + `DropdownMenu` + `Tooltip` | conic 描边降级为 `focus-within` ring（或保留但只在生成中 + reduced-motion） |
| 对话块（thinking / tools / sql / table / answer） | `Collapsible` + `Table` + 代码块（shiki）+ Markdown + `Badge` + `Spinner` | 答案容器加 `aria-live` |
| 右侧详情栏 | `Resizable`（小屏 `Sheet`） | 拖拽 + 键盘/按钮替代 |
| 弹窗 | `Dialog`（账号）+ `AlertDialog`（删除确认） | |
| 反馈 | `Sonner` | 保存/删除/失败 toast |
| 空态 | `Empty`（或 `Card` + 插画） | |
| 表单 | `Field` + `Label` + `Input`（可选 react-hook-form + zod） | |
| 其它 | `ScrollArea`、`Separator`、`Skeleton`、`Kbd`（⌘J）、`Command`（命令面板）、主题切换 | |

### 3.3 分阶段

| 阶段 | 内容 | 产出 |
| --- | --- | --- |
| **P0**（1–2 天） | 不动结构，先补可访问性：焦点环、对比度、键盘可达、删除确认、`aria-live`、reduced-motion、`label` | axe 无 critical/serious；键盘可完成主流程 |
| **P1**（2–3 天） | 组件层换成 shadcn CLI 生成的组件；删掉 `vs-*` 样式层；颜色全部走语义 token；加 `.dark` | 一套 token + 暗色；`index.css` 只剩 token |
| **P2**（3–5 天） | App Shell（Sidebar + Breadcrumb + ThemeToggle + Command）；四个列表页 DataTable 化 | 排序/分页/筛选/批量/行菜单 |
| **P3**（3–5 天） | 对话体验重做：消息原语、代码块、工具轨迹、`aria-live`、停止/重试、复制反馈；清掉占位控件 | 对话可访问、可持续演进 |
| **P4** | 响应式（Sheet 侧栏、表格滚动/卡片化）、i18n、Playwright 视觉回归 + axe | 375/768/1024/1440 全通过 |

### 3.4 验收清单

- [ ] 无 emoji 图标；可点击元素 `cursor-pointer`；hover 过渡 150–300ms
- [ ] 正文对比度 ≥ 4.5:1（大字/图标 ≥ 3:1）；暗色同样达标
- [ ] 所有可交互元素焦点可见；键盘可完成：新建会话、发送、切换 agent、筛选、排序、分页、行操作、删除确认
- [ ] `prefers-reduced-motion` 生效；无无限装饰动画
- [ ] 375 / 768 / 1024 / 1440 无横向滚动
- [ ] 危险操作有确认或撤销；表单有 `label` 与可聚焦的错误提示
- [ ] 流式内容有 `aria-live`；状态不只靠颜色
- [ ] axe（Playwright）0 critical / serious

---

## 4. 风险 / 说明

- 视觉会明显不再是 iDA 的样子 —— 这正是目标，但信息密度、是否保留 Vela 品牌蓝需要产品侧确认。
- 不要一次性重写：P0 先把可访问性补齐（不改视觉），再按页面迁移，过程中随时可回滚。
- 后端接口（`/api/studio/*`、Vela `/v1/*`）不需要动，迁移只在前端。
