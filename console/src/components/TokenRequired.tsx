import { Card, CardContent, CardDescription, CardHeader, CardTitle } from './ui/card';

export function TokenRequired({ hint }: { hint?: string }) {
  return (
    <Card className="max-w-xl">
      <CardHeader>
        <CardTitle>需要 Tenant token</CardTitle>
        <CardDescription>
          请在右上角填写 tenant API key 并点击“保存”。token 只保存在浏览器 sessionStorage 中，不会写入
          localStorage 或提交到仓库。
        </CardDescription>
      </CardHeader>
      {hint && (
        <CardContent>
          <p className="text-sm text-muted-foreground">{hint}</p>
        </CardContent>
      )}
    </Card>
  );
}
