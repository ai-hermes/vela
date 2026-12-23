import type { PromptTemplate, RunRecord, ScheduledTask, ScheduledTemplate } from '../../src/data/types.ts';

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
  'Analytics',
  'Events',
  '风神',
  '其他',
] as const;

export interface SeedSkill {
  id: string;
  name: string;
  description: string;
  tags: string[];
  icon: string;
  mine: boolean;
}

export const SKILLS: SeedSkill[] = [
  {
    id: 'sk-1',
    name: 'funnel-analysis',
    description: '用于漏斗与转化分析。用户提到「热点灵感」「近 7 天热点」等需求时自动调用，输出分环节转化率与环比。',
    tags: ['数据分析', '方案策划', '运营营销'],
    mine: false,
    icon: 'chart',
  },
  {
    id: 'sk-2',
    name: 'spreadsheet-ops',
    description: '创建和操作在线表格，支持创建表格、管理工作表与行列结构（增删/合并/调整尺寸/隐藏/冻结）、读写单元格。',
    tags: ['数据分析', '数据处理', '协同办公'],
    mine: false,
    icon: 'sheet',
  },
  {
    id: 'sk-3',
    name: 'metric-dictionary',
    description: '查询指标口径与血缘，返回指标定义、计算逻辑、负责人与更新时间，避免口径歧义。',
    tags: ['知识问答', '数据分析'],
    mine: false,
    icon: 'book',
  },
  {
    id: 'sk-4',
    name: 'dashboard-builder',
    description: '基于已有数据集搭建看板：选择图表类型、维度与指标，生成可分享的看板链接。',
    tags: ['数据分析', '应用构建'],
    mine: false,
    icon: 'layout',
  },
  {
    id: 'sk-5',
    name: 'weekly-report',
    description: '把分析结论整理成周报：自动汇总核心指标、异动与结论，输出可直接发送的文档。',
    tags: ['报告撰写', '协同办公'],
    mine: false,
    icon: 'doc',
  },
  {
    id: 'sk-6',
    name: 'sql-runner',
    description: '在只读环境执行 SQL 并返回结果表，支持 explain、限制行数与超时控制。',
    tags: ['数据分析', '开发运维'],
    mine: false,
    icon: 'terminal',
  },
  {
    id: 'sk-7',
    name: 'experiment-readout',
    description: '读取 AB 实验指标与显著性，输出结论、风险与上线建议。',
    tags: ['数据分析', '知识问答'],
    mine: false,
    icon: 'flask',
  },
  {
    id: 'sk-8',
    name: 'doc-search',
    description: '检索知识库与历史会话，返回带引用来源的答案，支持按时间与空间过滤。',
    tags: ['知识问答'],
    mine: false,
    icon: 'search',
  },
  {
    id: 'sk-9',
    name: 'my-skill-draft',
    description: '我创建的自定义技能草稿：把常用分析步骤固化为一键技能。',
    tags: ['数据分析'],
    mine: true,
    icon: 'sparkles',
  },
  {
    id: 'sk-10',
    name: 'alert-triage',
    description: '对告警做初步归因：拉取相关指标、变更记录与依赖，输出可能原因与排查建议。',
    tags: ['开发运维', '数据分析'],
    mine: false,
    icon: 'bell',
  },
];
