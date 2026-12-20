/** Static labels and navigation options; contains no business records. */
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

export const HISTORY_FILTERS = ['全部', '进行中', '失败'] as const;
