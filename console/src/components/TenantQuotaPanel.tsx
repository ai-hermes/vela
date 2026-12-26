import { useEffect, useRef, useState } from 'react';
import { RefreshCw, Save } from 'lucide-react';
import { ApiError, getTenantQuota, updateTenantQuota } from '../api/client';
import type { TenantQuotaResponse } from '../api/types';
import {
  formatQuotaNumber,
  MAX_DAILY_TOKENS,
  MAX_INT_QUOTA,
  parseQuotaOverride,
  quotaUsagePercent,
} from '../lib/tenantQuota';
import { errorMessage } from '../lib/utils';
import { Button } from './ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from './ui/card';
import { Input } from './ui/input';
import { Label } from './ui/label';

function quotaError(prefix: string, error: unknown): string {
  if (error instanceof ApiError) {
    if (error.status === 401) return `${prefix}：管理员会话无效或已过期（401）`;
    if (error.status === 404) return `${prefix}：租户不存在（404）`;
    if (error.status === 400) return `${prefix}：请求参数无效（400）：${error.message}`;
    return `${prefix}（HTTP ${error.status}）：${error.message}`;
  }
  return `${prefix}：${errorMessage(error)}`;
}

function UsageRow({
  label,
  used,
  limit,
  hint,
}: {
  label: string;
  used: number;
  limit: number;
  hint?: string;
}) {
  const percent = quotaUsagePercent(used, limit);
  return (
    <div className="space-y-1.5">
      <div className="flex items-baseline justify-between gap-2 text-sm">
        <span className="text-muted-foreground">{label}</span>
        <span className="font-medium">
          {formatQuotaNumber(used)}
          <span className="text-muted-foreground">
            {' '}
            / {limit > 0 ? formatQuotaNumber(limit) : '不限'}
          </span>
        </span>
      </div>
      <div className="h-1.5 w-full overflow-hidden rounded-full bg-muted">
        <div
          className="h-full rounded-full bg-primary transition-all"
          style={{ width: percent === null ? '0%' : `${percent}%` }}
        />
      </div>
      {hint && <div className="text-xs text-muted-foreground">{hint}</div>}
    </div>
  );
}

export function TenantQuotaPanel({ tenantId }: { tenantId: string }) {
  const [quota, setQuota] = useState<TenantQuotaResponse | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState('');
  const [message, setMessage] = useState('');
  const [saving, setSaving] = useState(false);
  const [maxConcurrent, setMaxConcurrent] = useState('');
  const [rpm, setRpm] = useState('');
  const [dailyTokens, setDailyTokens] = useState('');
  const requestRef = useRef(0);

  const load = async () => {
    const request = ++requestRef.current;
    setLoading(true);
    setError('');
    setMessage('');
    try {
      const response = await getTenantQuota(tenantId);
      if (request !== requestRef.current) return;
      setQuota(response);
      setMaxConcurrent(response.overrides.maxConcurrent?.toString() ?? '');
      setRpm(response.overrides.rpm?.toString() ?? '');
      setDailyTokens(response.overrides.dailyTokens?.toString() ?? '');
    } catch (loadError) {
      if (request !== requestRef.current) return;
      setQuota(null);
      setError(quotaError('加载租户配额失败', loadError));
    } finally {
      if (request === requestRef.current) setLoading(false);
    }
  };

  useEffect(() => {
    void load();
  }, [tenantId]);

  const onSave = async () => {
    setError('');
    setMessage('');
    const parsedConcurrent = parseQuotaOverride(maxConcurrent, MAX_INT_QUOTA);
    const parsedRPM = parseQuotaOverride(rpm, MAX_INT_QUOTA);
    const parsedDaily = parseQuotaOverride(dailyTokens, MAX_DAILY_TOKENS);
    if (!parsedConcurrent.ok) {
      setError(parsedConcurrent.error);
      return;
    }
    if (!parsedRPM.ok) {
      setError(parsedRPM.error);
      return;
    }
    if (!parsedDaily.ok) {
      setError(parsedDaily.error);
      return;
    }
    setSaving(true);
    try {
      const response = await updateTenantQuota(tenantId, {
        maxConcurrent: parsedConcurrent.value,
        rpm: parsedRPM.value,
        dailyTokens: parsedDaily.value,
      });
      setQuota(response);
      setMaxConcurrent(response.overrides.maxConcurrent?.toString() ?? '');
      setRpm(response.overrides.rpm?.toString() ?? '');
      setDailyTokens(response.overrides.dailyTokens?.toString() ?? '');
      setMessage('租户配额已更新');
    } catch (saveError) {
      setError(quotaError('更新租户配额失败', saveError));
    } finally {
      setSaving(false);
    }
  };

  return (
    <Card>
      <CardHeader className="flex-row items-start justify-between gap-4">
        <div className="space-y-1.5">
          <CardTitle>租户配额</CardTitle>
          <CardDescription>
            <code>GET/PUT /admin/v1/tenants/:tenantId/quota</code>。用量按 UTC 自然日结算；留空恢复全局默认。
          </CardDescription>
        </div>
        <Button variant="outline" size="sm" onClick={() => void load()} disabled={loading}>
          <RefreshCw className={`h-4 w-4 ${loading ? 'animate-spin' : ''}`} />
          刷新
        </Button>
      </CardHeader>
      <CardContent className="space-y-5">
        {error && (
          <div className="rounded-md border border-red-200 bg-red-50 p-3 text-sm text-red-800">{error}</div>
        )}
        {message && (
          <div className="rounded-md border border-emerald-200 bg-emerald-50 p-3 text-sm text-emerald-800">
            {message}
          </div>
        )}
        {loading && !quota && (
          <p className="text-sm text-muted-foreground">正在加载配额…</p>
        )}
        {!loading && !error && !quota && (
          <p className="text-sm text-muted-foreground">暂无配额数据</p>
        )}
        {quota && (
          <>
            <div className="grid gap-4 sm:grid-cols-3">
              <UsageRow label="并发" used={quota.usage.concurrent} limit={quota.effective.maxConcurrent} />
              <UsageRow
                label="每分钟请求数"
                used={quota.usage.rpm}
                limit={quota.effective.rpm}
              />
              <UsageRow
                label="每日 token"
                used={quota.usage.dailyTokens}
                limit={quota.effective.dailyTokens}
                hint={`UTC 日 ${quota.usage.day}`}
              />
            </div>

            <div className="grid gap-3 sm:grid-cols-3">
              <div className="space-y-1.5">
                <Label htmlFor="quota-max-concurrent">最大并发覆盖</Label>
                <Input
                  id="quota-max-concurrent"
                  inputMode="numeric"
                  placeholder={`默认 ${quota.effective.maxConcurrent}`}
                  value={maxConcurrent}
                  onChange={(event) => setMaxConcurrent(event.target.value)}
                />
              </div>
              <div className="space-y-1.5">
                <Label htmlFor="quota-rpm">RPM 覆盖</Label>
                <Input
                  id="quota-rpm"
                  inputMode="numeric"
                  placeholder={`默认 ${quota.effective.rpm}`}
                  value={rpm}
                  onChange={(event) => setRpm(event.target.value)}
                />
              </div>
              <div className="space-y-1.5">
                <Label htmlFor="quota-daily-tokens">每日 token 覆盖</Label>
                <Input
                  id="quota-daily-tokens"
                  inputMode="numeric"
                  placeholder={`默认 ${formatQuotaNumber(quota.effective.dailyTokens)}`}
                  value={dailyTokens}
                  onChange={(event) => setDailyTokens(event.target.value)}
                />
              </div>
            </div>
            <div className="flex flex-wrap items-center gap-2">
              <Button onClick={() => void onSave()} disabled={saving}>
                <Save className="h-4 w-4" />
                {saving ? '保存中…' : '保存覆盖'}
              </Button>
              <span className="text-xs text-muted-foreground">
                0 表示关闭该维度限制；留空使用全局默认值。
              </span>
            </div>
          </>
        )}
      </CardContent>
    </Card>
  );
}
