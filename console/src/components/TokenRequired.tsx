import { useState, type FormEvent } from 'react';
import { Loader2 } from 'lucide-react';
import { ApiError } from '../api/client';
import { useAuthStore } from '../stores/auth';
import { errorMessage } from '../lib/utils';
import { Button } from './ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from './ui/card';
import { Input } from './ui/input';
import { Label } from './ui/label';

function loginError(error: unknown): string {
  if (error instanceof ApiError && error.status === 401) {
    return 'tenant API key 无效或已撤销（401）';
  }
  return `登录失败：${errorMessage(error)}`;
}

export function TokenRequired({ hint }: { hint?: string }) {
  const loginTenant = useAuthStore((s) => s.loginTenant);
  const [apiKey, setApiKey] = useState('');
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState('');

  const onSubmit = async (event: FormEvent) => {
    event.preventDefault();
    setError('');
    if (!apiKey.trim()) {
      setError('请输入 tenant API key');
      return;
    }
    setSubmitting(true);
    try {
      await loginTenant(apiKey);
      setApiKey('');
    } catch (err) {
      setError(loginError(err));
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <Card className="max-w-xl">
      <CardHeader>
        <CardTitle>需要登录 Tenant</CardTitle>
        <CardDescription>
          输入 tenant API key 登录以创建服务端会话。凭据只通过 HttpOnly cookie 使用，不会写入
          sessionStorage / localStorage，刷新页面后保持登录。
        </CardDescription>
      </CardHeader>
      <CardContent className="space-y-3">
        <form className="space-y-3" onSubmit={onSubmit}>
          <div className="space-y-1.5">
            <Label htmlFor="tenant-api-key">Tenant API key</Label>
            <Input
              id="tenant-api-key"
              type="password"
              placeholder="粘贴 tenant API key"
              value={apiKey}
              onChange={(e) => setApiKey(e.target.value)}
              autoComplete="off"
            />
          </div>
          {error && (
            <div className="rounded-md border border-red-200 bg-red-50 p-3 text-sm text-red-800">
              {error}
            </div>
          )}
          <Button type="submit" disabled={submitting}>
            {submitting && <Loader2 className="h-4 w-4 animate-spin" />}
            {submitting ? '登录中…' : '登录'}
          </Button>
        </form>
        {hint && <p className="text-sm text-muted-foreground">{hint}</p>}
      </CardContent>
    </Card>
  );
}
