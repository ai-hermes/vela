import type { Db } from './db.ts';
import {
  ARTIFACTS,
  RUN_RECORDS,
  SCHEDULED_TASKS,
  SCHEDULED_TEMPLATES,
  SKILLS,
  TEMPLATES,
} from '../src/data/mock.ts';

/**
 * 首次启动时用前端 mock 数据播种，保证页面一上来就有内容。
 * 数据源与前端演示数据同源（src/data/mock.ts），避免两份内容漂移。
 * 全部 INSERT 都带 ON CONFLICT DO NOTHING，重复启动不会重复插入。
 */
export async function seedIfEmpty(db: Db): Promise<void> {
  const count = async (table: string) =>
    Number((await db.one<{ n: number }>(`SELECT count(*)::int AS n FROM ${table}`))?.n ?? 0);

  const [templates, skills, artifacts, tasks] = await Promise.all([
    count('prompt_templates'),
    count('skills'),
    count('artifacts'),
    count('scheduled_tasks'),
  ]);

  if (templates === 0) {
    await db.transaction(async (client) => {
      for (const tpl of TEMPLATES) {
        await client.query(
          `INSERT INTO prompt_templates (id, title, summary, category, uses, author, favorited, mine, featured)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
           ON CONFLICT (id) DO NOTHING`,
          [
            tpl.id,
            tpl.title,
            tpl.summary,
            tpl.category,
            tpl.uses,
            tpl.author,
            tpl.favorited,
            tpl.mine,
            tpl.featured,
          ],
        );
      }
    });
  }

  if (skills === 0) {
    await db.transaction(async (client) => {
      for (const skill of SKILLS) {
        await client.query(
          `INSERT INTO skills (id, name, description, tags, icon, installs, official, featured, mine, is_new, verified)
           VALUES ($1, $2, $3, $4::jsonb, $5, $6, $7, $8, $9, $10, $11)
           ON CONFLICT (id) DO NOTHING`,
          [
            skill.id,
            skill.name,
            skill.description,
            JSON.stringify(skill.tags),
            skill.icon,
            parseInstalls(skill.installs),
            skill.official,
            skill.featured,
            skill.mine,
            Boolean(skill.isNew),
            Boolean(skill.verified),
          ],
        );
      }
    });
  }

  if (artifacts === 0) {
    await db.transaction(async (client) => {
      for (const artifact of ARTIFACTS) {
        await client.query(
          `INSERT INTO artifacts (id, name, kind, session, size, favorite, archived, source)
           VALUES ($1, $2, $3, $4, $5, $6, $7, 'manual')
           ON CONFLICT (id) DO NOTHING`,
          [
            artifact.id,
            artifact.name,
            artifact.kind,
            artifact.session,
            artifact.size,
            artifact.favorite,
            artifact.archived,
          ],
        );
      }
    });
  }

  if (tasks === 0) {
    const agentId = process.env.STUDIO_DEFAULT_AGENT_ID ?? 'default-agent';
    await db.transaction(async (client) => {
      for (const task of SCHEDULED_TASKS) {
        const paused = task.status === 'paused';
        const lastStatus = paused ? null : task.status === 'failed' ? 'failed' : 'success';
        await client.query(
          `INSERT INTO scheduled_tasks
             (id, name, agent_id, agent_name, cron, prompt, aggregate_id, status, last_run_at, last_run_status)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, now(), $9)
           ON CONFLICT (id) DO NOTHING`,
          [
            task.id,
            task.name,
            agentId,
            task.agent,
            cronFor(task.cron),
            `执行定时任务：${task.name}`,
            `scheduled-${task.id}`,
            paused ? 'paused' : 'active',
            lastStatus,
          ],
        );
      }

      for (const run of RUN_RECORDS) {
        const taskId = SCHEDULED_TASKS.find((task) => task.name === run.taskName)?.id ?? 'task-1';
        await client.query(
          `INSERT INTO scheduled_runs (id, task_id, task_name, started_at, finished_at, status, summary)
           VALUES ($1, $2, $3, now(), now(), $4, $5)
           ON CONFLICT (id) DO NOTHING`,
          [run.id, taskId, run.taskName, run.status === 'running' ? 'queued' : run.status, run.summary],
        );
      }
    });
  }
}

/** 把 mock 里的「每天 09:00」这类展示文案还原成 cron */
function cronFor(label: string): string {
  const daily = /^每天\s+(\d{1,2}):(\d{2})$/.exec(label);
  if (daily) return `${Number(daily[2])} ${Number(daily[1])} * * *`;
  if (label === '每小时') return '0 * * * *';
  const weekly = /^每周([一二三四五六日])\s+(\d{1,2}):(\d{2})$/.exec(label);
  if (weekly) {
    const dow = ['日', '一', '二', '三', '四', '五', '六'].indexOf(weekly[1]);
    return `${Number(weekly[3])} ${Number(weekly[2])} * * ${dow}`;
  }
  return '0 9 * * *';
}

/** mock 里的 "3.4M" / "875.1k" / "12" → 整数 */
function parseInstalls(value: string): number {
  const match = /^([\d.]+)\s*([Mk])?$/.exec(value.trim());
  if (!match) return 0;
  const base = Number(match[1]);
  if (match[2] === 'M') return Math.round(base * 1_000_000);
  if (match[2] === 'k') return Math.round(base * 1_000);
  return Math.round(base);
}

export const SCHEDULED_TEMPLATE_SEED = SCHEDULED_TEMPLATES;
