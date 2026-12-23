import { randomBytes } from 'node:crypto';
import type { Db } from './db.ts';

/**
 * 会话归属（仅 OIDC 模式使用）。
 *
 * 控制面仍是共享租户（一个服务端 key），Studio 在这里记录「哪个 OIDC 用户拥有哪个
 * aggregateId」，并在把它提交给控制面之前校验归属。非 OIDC 单租户桥接不经过这里。
 */

export interface OwnershipRow {
  aggregate_id: string;
  owner_subject: string;
  agent_id: string | null;
  title: string;
  request_id: string | null;
  created_at: Date | string;
  updated_at: Date | string;
}

/** 生成 BFF 侧会话 id（DNS-1123 label，`chat-<12 hex>`）。 */
export function newAggregateId(): string {
  return `chat-${randomBytes(6).toString('hex')}`;
}

/**
 * 原子声明归属：
 * - aggregateId 不存在 → 插入并归属 owner，返回 true；
 * - 已存在且属于 owner → 刷新 updated_at，返回 true；
 * - 已存在但不属于 owner → 不写任何行，返回 false（绝不抢走 / 覆盖他人的会话）。
 */
export async function claimAggregate(
  db: Db,
  ownerSubject: string,
  values: { aggregateId: string; agentId?: string; title?: string; requestId?: string },
): Promise<boolean> {
  const row = await db.one<{ owner_subject: string }>(
    `INSERT INTO aggregate_ownership (aggregate_id, owner_subject, agent_id, title, request_id, created_at, updated_at)
     VALUES ($1, $2, $3, $4, $5, now(), now())
     ON CONFLICT (aggregate_id) DO UPDATE
       SET agent_id = COALESCE(EXCLUDED.agent_id, aggregate_ownership.agent_id),
           updated_at = now()
       WHERE aggregate_ownership.owner_subject = EXCLUDED.owner_subject
     RETURNING owner_subject`,
    [
      values.aggregateId,
      ownerSubject,
      values.agentId ?? null,
      values.title ?? '',
      values.requestId ?? null,
    ],
  );
  return row?.owner_subject === ownerSubject;
}

/** 当前用户是否拥有该 aggregateId。 */
export async function ownsAggregate(
  db: Db,
  ownerSubject: string,
  aggregateId: string,
): Promise<boolean> {
  const row = await db.one<{ aggregate_id: string }>(
    'SELECT aggregate_id FROM aggregate_ownership WHERE aggregate_id = $1 AND owner_subject = $2',
    [aggregateId, ownerSubject],
  );
  return row !== null;
}

/** 当前用户拥有的全部 aggregateId 集合（列表过滤用）。 */
export async function ownedAggregateIds(db: Db, ownerSubject: string): Promise<Set<string>> {
  const rows = await db.query<{ aggregate_id: string }>(
    'SELECT aggregate_id FROM aggregate_ownership WHERE owner_subject = $1',
    [ownerSubject],
  );
  return new Set(rows.map((row) => row.aggregate_id));
}

/**
 * 登记控制面 5.3 产物的 Studio 归属（仅 OIDC 模式使用）。
 * artifact_id 只能属于一个用户：重复登记同一用户幂等，不覆盖他人归属。
 */
export async function claimArtifact(
  db: Db,
  ownerSubject: string,
  artifactId: string,
): Promise<boolean> {
  const row = await db.one<{ owner_subject: string }>(
    `INSERT INTO artifact_ownership (artifact_id, owner_subject, created_at)
     VALUES ($1, $2, now())
     ON CONFLICT (artifact_id) DO UPDATE
       SET owner_subject = artifact_ownership.owner_subject
       WHERE artifact_ownership.owner_subject = EXCLUDED.owner_subject
     RETURNING owner_subject`,
    [artifactId, ownerSubject],
  );
  return row?.owner_subject === ownerSubject;
}

/** 当前用户是否拥有该控制面产物。 */
export async function ownsArtifact(
  db: Db,
  ownerSubject: string,
  artifactId: string,
): Promise<boolean> {
  const row = await db.one<{ artifact_id: string }>(
    'SELECT artifact_id FROM artifact_ownership WHERE artifact_id = $1 AND owner_subject = $2',
    [artifactId, ownerSubject],
  );
  return row !== null;
}

/** 当前用户拥有的全部控制面产物 id 集合（列表过滤用）。 */
export async function ownedArtifactIds(db: Db, ownerSubject: string): Promise<Set<string>> {
  const rows = await db.query<{ artifact_id: string }>(
    'SELECT artifact_id FROM artifact_ownership WHERE owner_subject = $1',
    [ownerSubject],
  );
  return new Set(rows.map((row) => row.artifact_id));
}

/** 删除归属映射（仅删除自己拥有的映射）。 */
export async function releaseArtifact(
  db: Db,
  ownerSubject: string,
  artifactId: string,
): Promise<void> {
  await db.query('DELETE FROM artifact_ownership WHERE artifact_id = $1 AND owner_subject = $2', [
    artifactId,
    ownerSubject,
  ]);
}