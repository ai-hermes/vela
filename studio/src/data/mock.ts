import type {
  Agent,
  Artifact,
  PromptTemplate,
  RunRecord,
  ScheduledTask,
  ScheduledTemplate,
  Session,
  Skill,
} from './types';

export const AGENTS: Agent[] = [
  {
    id: 'vela-analyst',
    name: 'Vela 数据助手',
    description: '基于 Vela 指标与数据集的官方分析智能体',
    avatarText: 'V',
    accent: '#3772ff',
  },
  {
    id: 'vela-ops',
    name: '运营分析助手',
    description: '围绕留存、转化、渠道 ROI 的运营分析智能体',
    avatarText: '运',
    accent: '#5cb855',
  },
  {
    id: 'vela-docs',
    name: '文档撰写助手',
    description: '把分析结论整理成周报、复盘与汇报材料',
    avatarText: '文',
    accent: '#605db3',
  },
];

export const MODES = [
  { id: 'general', label: '通用', hint: '自动选择合适的技能' },
  { id: 'auto', label: 'Auto', hint: '由模型自行规划步骤' },
  { id: 'knowledge', label: '知识检索', hint: '优先检索知识库与文档' },
  { id: 'analysis', label: '数据分析', hint: '优先查询数据集与指标' },
] as const;

export const SCENE_CHIPS = [
  { id: 'knowledge', label: '知识检索', options: ['全部', '知识库', '会话记录', '文档'] },
  { id: 'analysis', label: '数据分析', options: ['全部', '指标', '数据集', 'SQL'] },
  { id: 'writing', label: '文档撰写', options: ['全部', '周报', '复盘', '汇报'] },
  { id: 'creative', label: '创意生成', options: ['全部', '标题', '脚本', '活动方案'] },
] as const;

export const TEMPLATES: PromptTemplate[] = [
  {
    id: 'tpl-funnel',
    title: '渠道转化漏斗分析',
    summary: '按渠道拆解曝光→点击→注册→付费的转化率与环比变化',
    category: '数据分析',
    uses: 86,
    author: 'Vela',
    favorited: true,
    mine: false,
    featured: true,
  },
  {
    id: 'tpl-retention',
    title: '次周留存归因',
    summary: '对比不同首日行为人群的次周留存，定位关键动作',
    category: '数据分析',
    uses: 64,
    author: 'Vela',
    favorited: false,
    mine: false,
    featured: true,
  },
  {
    id: 'tpl-weekly',
    title: '业务周报生成',
    summary: '汇总本周核心指标、异动与结论，输出可直接发送的周报',
    category: '文档撰写',
    uses: 120,
    author: 'Vela',
    favorited: true,
    mine: false,
    featured: true,
  },
  {
    id: 'tpl-anomaly',
    title: '指标异动排查',
    summary: '给定指标与时间窗口，自动拆维度定位异动来源',
    category: '数据分析',
    uses: 52,
    author: '我',
    favorited: false,
    mine: true,
    featured: false,
  },
  {
    id: 'tpl-ab',
    title: 'AB 实验结论解读',
    summary: '读取实验指标与显著性，输出结论与上线建议',
    category: '数据分析',
    uses: 38,
    author: '我',
    favorited: true,
    mine: true,
    featured: false,
  },
  {
    id: 'tpl-review',
    title: '活动复盘框架',
    summary: '按目标、过程、结果、归因四段式生成活动复盘',
    category: '文档撰写',
    uses: 27,
    author: 'Vela',
    favorited: false,
    mine: false,
    featured: false,
  },
];

const DEMO_ANSWER = `基于对上月渠道数据的分析，结论如下：

## 核心结论

上月整体转化率 **4.12%**，环比提升 0.38pp，主要由搜索渠道贡献。

### 分渠道表现

- 搜索：转化率 5.61%，环比 +0.72pp，贡献最大
- 信息流：转化率 3.28%，环比 -0.15pp，量级最大但效率下滑
- 合作渠道：转化率 4.02%，环比 +0.11pp

### 漏斗拆解

| 环节 | 上月 | 环比 |
| --- | --- | --- |
| 曝光→点击 | 6.8% | +0.4pp |
| 点击→注册 | 21.5% | +0.9pp |
| 注册→付费 | 28.1% | -0.6pp |

### 建议

1. 保持搜索渠道预算，扩量时注意 CPA 抬升
2. 信息流需要拆分素材与人群，重新评估定向
3. 注册→付费环节建议补充新手引导实验

数据来源：[渠道转化明细表-天级](#dataset)`;

export const INITIAL_SESSIONS: Session[] = [
  {
    id: 's-1001',
    agentId: 'vela-analyst',
    title: '上月各渠道转化漏斗怎么样？',
    updatedAt: '01-06 21:03',
    status: 'idle',
    messages: [
      {
        id: 'm-1',
        role: 'user',
        createdAt: '01-06 21:03',
        text: '上月各渠道转化漏斗怎么样？',
      },
      {
        id: 'm-2',
        role: 'assistant',
        createdAt: '01-06 21:03',
        status: 'done',
        expiredNote: '以上会话已超时',
        blocks: [
          {
            type: 'thinking',
            id: 'b-think',
            title: '思考推理',
            steps: [
              {
                id: 's1',
                title: '查找渠道转化相关的数据资产与指标口径',
                detail: '任务已完成：【内部搜索】: 渠道转化、漏斗分析、注册付费明细…',
                done: true,
              },
              {
                id: 's2',
                title: '确认时间窗口与渠道维度枚举',
                detail: '已确认：上月（自然月），渠道维度包含 搜索 / 信息流 / 合作',
                done: true,
              },
              {
                id: 's3',
                title: '生成并执行漏斗查询',
                detail: '已执行 1 条 SQL，返回 3 个渠道 × 3 个环节',
                done: true,
              },
            ],
          },
          {
            type: 'recall',
            id: 'b-recall',
            summary: '本次搜索共召回：',
            items: [
              { label: '数据集', count: 6 },
              { label: '指标', count: 12 },
              { label: '文档', count: 4 },
            ],
            datasets: [
              '渠道转化明细表-天级',
              '注册付费漏斗-分渠道',
              '投放消耗与 ROI-日级',
            ],
          },
          {
            type: 'sql',
            id: 'b-sql',
            label: '实际执行SQL',
            done: true,
            code: `SELECT
  channel,
  SUM(clicks) / SUM(impressions) AS ctr,
  SUM(registers) / SUM(clicks) AS cvr_register,
  SUM(paid) / SUM(registers) AS cvr_paid
FROM dwd_channel_funnel_daily
WHERE dt BETWEEN '2025-12-01' AND '2025-12-31'
GROUP BY channel
ORDER BY cvr_paid DESC`,
          },
          {
            type: 'table',
            id: 'b-table',
            label: '表格',
            columns: ['渠道', '曝光→点击', '点击→注册', '注册→付费'],
            rows: [
              ['搜索', '7.9%', '24.1%', '29.5%'],
              ['合作渠道', '6.1%', '20.4%', '32.3%'],
              ['信息流', '5.4%', '19.8%', '30.7%'],
            ],
            total: '查看全部',
          },
          {
            type: 'chart',
            id: 'b-chart',
            title: '付费转化率趋势',
            unit: '%',
            points: [
              { x: '12-01', y: 3.6 },
              { x: '12-06', y: 3.8 },
              { x: '12-11', y: 3.5 },
              { x: '12-16', y: 3.9 },
              { x: '12-21', y: 4.0 },
              { x: '12-26', y: 3.9 },
              { x: '12-31', y: 4.1 },
            ],
          },
          { type: 'answer', id: 'b-answer', markdown: DEMO_ANSWER, done: true },
          {
            type: 'disclaimer',
            id: 'b-disclaimer',
            text: '基于你有权限的文档、聊天记录等信息来源生成，数据保密。',
            actionLabel: '取消授权',
          },
        ],
      },
    ],
  },
  {
    id: 's-1002',
    agentId: 'vela-analyst',
    title: '次周留存下降的原因',
    updatedAt: '01-05 18:20',
    status: 'idle',
    messages: [],
  },
  {
    id: 's-1003',
    agentId: 'vela-ops',
    title: '信息流渠道 ROI 复盘',
    updatedAt: '01-04 11:02',
    status: 'failed',
    messages: [],
  },
  {
    id: 's-1004',
    agentId: 'vela-analyst',
    title: '指标口径确认：活跃客户数',
    updatedAt: '01-03 09:41',
    status: 'idle',
    messages: [],
  },
  {
    id: 's-1005',
    agentId: 'vela-docs',
    title: '12 月业务周报草稿',
    updatedAt: '12-31 16:55',
    status: 'running',
    messages: [],
  },
  {
    id: 's-1006',
    agentId: 'vela-ops',
    title: '活动复盘：双旦促活',
    updatedAt: '12-28 14:12',
    status: 'idle',
    messages: [],
  },
];

export const SCHEDULED_TEMPLATES: ScheduledTemplate[] = [
  {
    id: 'st-daily',
    title: '每日简报',
    description: '每天自动读取指定数据源，生成一份结构完整、可直接转发的日报/周报/简报，并持续更新到同一份文档或直接输出播报正文。',
    cover: 'report',
  },
  {
    id: 'st-weekly',
    title: 'AI 每周行业动态简报',
    description: '每周自动汇总指定行业最近一周的重要动态、代表性事件、关键数据变化与重点观点，生成一份结构清晰、适合阅读和转发的长文。',
    cover: 'brief',
  },
  {
    id: 'st-sync',
    title: '自动同步数据到表格/文档',
    description: '将多个来源的数据按固定规则清洗、补齐、合并后，持续回写到同一份表格或文档中，适合日报数据、多源汇总与结构更新。',
    cover: 'sync',
  },
  {
    id: 'st-chat',
    title: '总结每日群聊消息',
    description: '定时汇总指定群聊在一个固定时间窗口内的讨论内容，提炼核心结论、重点决策、待跟进事项与关键风险，生成一份结构化纪要。',
    cover: 'chat',
  },
];

export const SCHEDULED_TASKS: ScheduledTask[] = [
  {
    id: 'task-1',
    name: '渠道转化日报',
    agent: 'Vela 数据助手',
    cron: '每天 09:00',
    lastRun: '01-06 09:00',
    status: 'success',
    nextRun: '01-07 09:00',
  },
  {
    id: 'task-2',
    name: '留存异动巡检',
    agent: '运营分析助手',
    cron: '每小时',
    lastRun: '01-06 20:00',
    status: 'failed',
    nextRun: '01-06 21:00',
  },
  {
    id: 'task-3',
    name: '业务周报草稿',
    agent: '文档撰写助手',
    cron: '每周一 08:30',
    lastRun: '01-05 08:30',
    status: 'success',
    nextRun: '01-12 08:30',
  },
  {
    id: 'task-4',
    name: '投放消耗同步',
    agent: 'Vela 数据助手',
    cron: '每天 02:00',
    lastRun: '01-06 02:00',
    status: 'paused',
    nextRun: '—',
  },
];

export const RUN_RECORDS: RunRecord[] = [
  {
    id: 'run-1',
    taskName: '渠道转化日报',
    startedAt: '01-06 09:00',
    duration: '1m 12s',
    status: 'success',
    summary: '生成 1 份日报，指标 12 项，异动 1 项',
  },
  {
    id: 'run-2',
    taskName: '留存异动巡检',
    startedAt: '01-06 20:00',
    duration: '0m 41s',
    status: 'failed',
    summary: '数据集权限不足：dwd_retention_daily',
  },
  {
    id: 'run-3',
    taskName: '业务周报草稿',
    startedAt: '01-05 08:30',
    duration: '2m 05s',
    status: 'success',
    summary: '生成周报草稿，已同步到文档',
  },
];

export const ARTIFACTS: Artifact[] = [
  {
    id: 'art-1',
    name: '渠道转化明细表-12月',
    kind: 'table',
    session: '上月各渠道转化漏斗怎么样？',
    updatedAt: '01-06 21:03',
    favorite: true,
    archived: false,
    size: '1.2 MB',
  },
  {
    id: 'art-2',
    name: '付费转化率趋势图',
    kind: 'chart',
    session: '上月各渠道转化漏斗怎么样？',
    updatedAt: '01-06 21:04',
    favorite: false,
    archived: false,
    size: '86 KB',
  },
  {
    id: 'art-3',
    name: '12 月业务周报',
    kind: 'report',
    session: '12 月业务周报草稿',
    updatedAt: '12-31 16:55',
    favorite: true,
    archived: false,
    size: '320 KB',
  },
  {
    id: 'art-4',
    name: '留存归因明细.csv',
    kind: 'file',
    session: '次周留存下降的原因',
    updatedAt: '01-05 18:21',
    favorite: false,
    archived: false,
    size: '4.8 MB',
  },
  {
    id: 'art-5',
    name: '双旦促活复盘',
    kind: 'report',
    session: '活动复盘：双旦促活',
    updatedAt: '12-28 14:13',
    favorite: false,
    archived: true,
    size: '512 KB',
  },
];

export const SKILL_CATEGORIES = [
  '所有场景',
  '数据分析',
  '知识问答',
  '方案策划',
  '数据处理',
  '运营营销',
  '报告撰写',
  '开发运维',
  '协同办公',
  '应用构建',
  'Libra',
  'TEA',
  '风神',
  '其他',
] as const;

export const SKILLS: Skill[] = [
  {
    id: 'sk-1',
    name: 'funnel-analysis',
    description: '用于漏斗与转化分析。用户提到「热点灵感」「近 7 天热点」等需求时自动调用，输出分环节转化率与环比。',
    tags: ['数据分析', '方案策划', '运营营销'],
    installs: '3.4M',
    official: true,
    featured: true,
    mine: false,
    isNew: true,
    verified: true,
    icon: 'chart',
  },
  {
    id: 'sk-2',
    name: 'spreadsheet-ops',
    description: '创建和操作在线表格，支持创建表格、管理工作表与行列结构（增删/合并/调整尺寸/隐藏/冻结）、读写单元格。',
    tags: ['数据分析', '数据处理', '协同办公'],
    installs: '2.2M',
    official: true,
    featured: true,
    mine: false,
    verified: true,
    icon: 'sheet',
  },
  {
    id: 'sk-3',
    name: 'metric-dictionary',
    description: '查询指标口径与血缘，返回指标定义、计算逻辑、负责人与更新时间，避免口径歧义。',
    tags: ['知识问答', '数据分析'],
    installs: '1.1M',
    official: true,
    featured: true,
    mine: false,
    isNew: true,
    verified: true,
    icon: 'book',
  },
  {
    id: 'sk-4',
    name: 'dashboard-builder',
    description: '基于已有数据集搭建看板：选择图表类型、维度与指标，生成可分享的看板链接。',
    tags: ['数据分析', '应用构建'],
    installs: '875.1k',
    official: true,
    featured: true,
    mine: false,
    verified: true,
    icon: 'layout',
  },
  {
    id: 'sk-5',
    name: 'weekly-report',
    description: '把分析结论整理成周报：自动汇总核心指标、异动与结论，输出可直接发送的文档。',
    tags: ['报告撰写', '协同办公'],
    installs: '727.4k',
    official: true,
    featured: true,
    mine: false,
    verified: true,
    icon: 'doc',
  },
  {
    id: 'sk-6',
    name: 'sql-runner',
    description: '在只读环境执行 SQL 并返回结果表，支持 explain、限制行数与超时控制。',
    tags: ['数据分析', '开发运维'],
    installs: '660.7k',
    official: true,
    featured: false,
    mine: false,
    verified: true,
    icon: 'terminal',
  },
  {
    id: 'sk-7',
    name: 'experiment-readout',
    description: '读取 AB 实验指标与显著性，输出结论、风险与上线建议。',
    tags: ['数据分析', '知识问答'],
    installs: '529.0k',
    official: true,
    featured: false,
    mine: false,
    verified: true,
    icon: 'flask',
  },
  {
    id: 'sk-8',
    name: 'doc-search',
    description: '检索知识库与历史会话，返回带引用来源的答案，支持按时间与空间过滤。',
    tags: ['知识问答'],
    installs: '234.8k',
    official: true,
    featured: false,
    mine: false,
    icon: 'search',
  },
  {
    id: 'sk-9',
    name: 'my-skill-draft',
    description: '我创建的自定义技能草稿：把常用分析步骤固化为一键技能。',
    tags: ['数据分析'],
    installs: '12',
    official: false,
    featured: false,
    mine: true,
    isNew: true,
    icon: 'sparkles',
  },
  {
    id: 'sk-10',
    name: 'alert-triage',
    description: '对告警做初步归因：拉取相关指标、变更记录与依赖，输出可能原因与排查建议。',
    tags: ['开发运维', '数据分析'],
    installs: '149.3k',
    official: true,
    featured: false,
    mine: false,
    icon: 'bell',
  },
];

export const HISTORY_FILTERS = ['全部', '进行中', '失败'] as const;
