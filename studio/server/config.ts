import { readFileSync } from 'node:fs';
import { isAbsolute } from 'node:path';

/**
 * 配置 bundle（第三方配置注入）。
 *
 * 集群里 operator 可以把 OIDC/Dex、tenant、控制面地址等写进一份挂载的
 * ConfigMap/Secret JSON，而不是散装几十个 env。约定：
 *
 * - `STUDIO_CONFIG_FILE`：单个 JSON 文件的绝对路径；
 * - `STUDIO_CONFIG_FILES`：逗号分隔的多个 JSON 文件绝对路径，按顺序合并；
 * - 两者同时存在时先读 `STUDIO_CONFIG_FILE`，再按顺序读 `STUDIO_CONFIG_FILES`，
 *   后读的覆盖先读的；
 * - 文件内容必须是**扁平 JSON 对象**：key 为 env 名，value 为 string/number/boolean；
 * - **优先级：进程已有的显式 env > bundle 文件**（bundle 只补缺省），写回 `process.env`；
 * - 只有设置了 `STUDIO_CONFIG_FILE(S)` 才生效，否则完全不介入（行为不变）；
 * - 不打印任何 value（尤其 `VELA_TENANT_KEY` / OIDC secret），错误信息也不泄漏内容。
 */

const ENV_KEY_PATTERN = /^[A-Za-z_][A-Za-z0-9_]*$/;

export interface ConfigBundleResult {
  /** 实际读取的文件（绝对路径，按读取顺序） */
  files: string[];
  /** 从 bundle 写入的 env 名 */
  applied: string[];
  /** 进程已有显式 env、被 bundle 跳过的 env 名 */
  skipped: string[];
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

/** 解析出要读取的文件列表（绝对路径）；未配置时返回空数组。 */
function resolveFiles(env: NodeJS.ProcessEnv): string[] {
  const files: string[] = [];
  const single = env.STUDIO_CONFIG_FILE?.trim();
  if (single) files.push(single);
  const many = (env.STUDIO_CONFIG_FILES ?? '')
    .split(',')
    .map((value) => value.trim())
    .filter(Boolean);
  files.push(...many);
  for (const file of files) {
    if (!isAbsolute(file)) {
      throw new Error(`config bundle: path must be absolute: ${file}`);
    }
  }
  return files;
}

/** 读取单个 bundle，校验扁平对象与标量 value，返回 env 名 -> 字符串值。 */
function readBundle(file: string): Record<string, string> {
  let raw: string;
  try {
    raw = readFileSync(file, 'utf8');
  } catch (error) {
    throw new Error(`config bundle: cannot read ${file}: ${errorMessage(error)}`);
  }

  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    throw new Error(`config bundle: invalid JSON in ${file}`);
  }
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
    throw new Error(`config bundle: ${file} must be a flat JSON object`);
  }

  const out: Record<string, string> = {};
  for (const [key, value] of Object.entries(parsed as Record<string, unknown>)) {
    if (!ENV_KEY_PATTERN.test(key)) {
      throw new Error(`config bundle: invalid env key in ${file}`);
    }
    if (typeof value === 'string') {
      out[key] = value;
    } else if (typeof value === 'number' || typeof value === 'boolean') {
      out[key] = String(value);
    } else {
      // 不回显 value，避免把 secret 带进日志/异常。
      throw new Error(`config bundle: key ${key} in ${file} must be a string, number or boolean`);
    }
  }
  return out;
}

/**
 * 应用配置 bundle：把文件里的值补进 `env`（默认 `process.env`）。
 * 进程已有的显式 env 优先，bundle 不覆盖。
 */
export function applyConfigBundle(env: NodeJS.ProcessEnv = process.env): ConfigBundleResult {
  const files = resolveFiles(env);
  const result: ConfigBundleResult = { files, applied: [], skipped: [] };
  if (files.length === 0) return result;

  const merged = new Map<string, string>();
  for (const file of files) {
    for (const [key, value] of Object.entries(readBundle(file))) {
      merged.set(key, value); // 后读的覆盖先读的
    }
  }

  for (const [key, value] of merged) {
    if (env[key] !== undefined) {
      result.skipped.push(key);
      continue;
    }
    env[key] = value;
    result.applied.push(key);
  }
  return result;
}
