/**
 * 5 字段 cron（分 时 日 月 周）的最小实现。
 * 每个字段支持：通配符、步长（斜杠加数字）、区间 a-b、区间加步长、逗号列表。
 */

const BOUNDS: [number, number][] = [
  [0, 59], // minute
  [0, 23], // hour
  [1, 31], // day of month
  [1, 12], // month
  [0, 6], // day of week（0=周日）
];

export interface CronFields {
  minutes: Set<number>;
  hours: Set<number>;
  daysOfMonth: Set<number>;
  months: Set<number>;
  daysOfWeek: Set<number>;
  /** 日与周同时被限制时的语义：标准 cron 取并集 */
  domRestricted: boolean;
  dowRestricted: boolean;
}

function parseField(field: string, index: number): Set<number> {
  const [min, max] = BOUNDS[index];
  const values = new Set<number>();

  for (const part of field.split(',')) {
    const [rangePart, stepPart] = part.split('/');
    const step = stepPart === undefined ? 1 : Number(stepPart);
    if (!Number.isInteger(step) || step <= 0) throw new Error(`invalid step in "${part}"`);

    let from = min;
    let to = max;
    if (rangePart !== '*') {
      const [a, b] = rangePart.split('-');
      const start = Number(a);
      const end = b === undefined ? start : Number(b);
      if (!Number.isInteger(start) || !Number.isInteger(end)) {
        throw new Error(`invalid value in "${part}"`);
      }
      if (start < min || end > max || start > end) throw new Error(`out of range in "${part}"`);
      from = start;
      to = end;
    }

    for (let value = from; value <= to; value += step) values.add(value);
  }

  if (values.size === 0) throw new Error(`empty field "${field}"`);
  return values;
}

export function parseCron(expression: string): CronFields {
  const parts = expression.trim().split(/\s+/);
  if (parts.length !== 5) throw new Error('cron must have 5 fields: minute hour day month weekday');
  return {
    minutes: parseField(parts[0], 0),
    hours: parseField(parts[1], 1),
    daysOfMonth: parseField(parts[2], 2),
    months: parseField(parts[3], 3),
    daysOfWeek: parseField(parts[4], 4),
    domRestricted: parts[2] !== '*',
    dowRestricted: parts[4] !== '*',
  };
}

export function isValidCron(expression: string): boolean {
  try {
    parseCron(expression);
    return true;
  } catch {
    return false;
  }
}

export function cronMatches(fields: CronFields, date: Date): boolean {
  // 全部用 UTC 取值，容器时区不影响调度（避免同一 cron 在不同副本/本地时区下漂移）。
  if (!fields.minutes.has(date.getUTCMinutes())) return false;
  if (!fields.hours.has(date.getUTCHours())) return false;
  if (!fields.months.has(date.getUTCMonth() + 1)) return false;

  const dom = fields.daysOfMonth.has(date.getUTCDate());
  const dow = fields.daysOfWeek.has(date.getUTCDay());

  if (fields.domRestricted && fields.dowRestricted) return dom || dow;
  if (fields.domRestricted) return dom;
  if (fields.dowRestricted) return dow;
  return true;
}

/** 下一次触发时间（按分钟扫描，最多找 7 天，UTC）；找不到返回 null */
export function nextRun(expression: string, from: Date): Date | null {
  const fields = parseCron(expression);
  const probe = new Date(from.getTime());
  probe.setUTCSeconds(0, 0);
  probe.setUTCMinutes(probe.getUTCMinutes() + 1);
  const limit = 7 * 24 * 60;
  for (let i = 0; i < limit; i += 1) {
    if (cronMatches(fields, probe)) return probe;
    probe.setUTCMinutes(probe.getUTCMinutes() + 1);
  }
  return null;
}

/** 人类可读描述（用于 UI 兜底显示） */
export function describeCron(expression: string): string {
  const parts = expression.trim().split(/\s+/);
  if (parts.length !== 5) return expression;
  const [m, h, dom, mon, dow] = parts;
  if (dom === '*' && mon === '*' && dow === '*') {
    if (m === '*' && h === '*') return '每分钟';
    if (h === '*' && /^\d+$/.test(m)) return `每小时 ${m.padStart(2, '0')} 分`;
    if (/^\d+$/.test(m) && /^\d+$/.test(h)) return `每天 ${h.padStart(2, '0')}:${m.padStart(2, '0')}`;
  }
  if (dom === '*' && mon === '*' && /^\d$/.test(dow) && /^\d+$/.test(m) && /^\d+$/.test(h)) {
    const names = ['日', '一', '二', '三', '四', '五', '六'];
    return `每周${names[Number(dow)]} ${h.padStart(2, '0')}:${m.padStart(2, '0')}`;
  }
  return expression;
}
