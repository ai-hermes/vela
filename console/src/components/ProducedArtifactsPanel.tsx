import { useState } from 'react';
import { Download, Loader2 } from 'lucide-react';
import { getArtifactDownloadURL } from '../api/client';
import type { ProducedArtifact } from '../api/types';
import {
  artifactDisplayName,
  artifactExpired,
  formatArtifactSize,
  isArtifactDownloadable,
  resolveArtifactDownloadURL,
} from '../lib/artifacts';
import { errorMessage, formatTimestamp } from '../lib/utils';
import { Badge } from './ui/badge';
import { Button } from './ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from './ui/card';

export function ProducedArtifactsPanel({ artifacts }: { artifacts: ProducedArtifact[] }) {
  const [downloadingId, setDownloadingId] = useState<string | null>(null);
  const [downloadError, setDownloadError] = useState('');

  const onDownload = async (item: ProducedArtifact) => {
    if (downloadingId) return;
    setDownloadingId(item.artifact.id);
    setDownloadError('');
    try {
      const intent = await getArtifactDownloadURL(item.artifact.id);
      const url = resolveArtifactDownloadURL(intent.download.url);
      window.open(url, '_blank', 'noopener,noreferrer');
    } catch (error) {
      setDownloadError(errorMessage(error));
    } finally {
      setDownloadingId(null);
    }
  };

  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-base">产出文件</CardTitle>
        <CardDescription>
          请求结算时导入的 Agent 产出。下载使用租户会话签发的短期地址；文件过期或删除后下载会失败。
        </CardDescription>
      </CardHeader>
      <CardContent className="space-y-3">
        {downloadError && (
          <div
            role="alert"
            aria-live="assertive"
            className="rounded-md border border-red-200 bg-red-50 p-3 text-sm text-red-800"
          >
            下载失败：{downloadError}
          </div>
        )}
        <ul className="divide-y rounded-md border">
          {artifacts.map((item) => {
            const name = artifactDisplayName(item);
            const expired = artifactExpired(item);
            return (
              <li
                key={item.artifact.id}
                className="flex flex-wrap items-center justify-between gap-2 p-3"
              >
                <div className="min-w-0 space-y-1">
                  <div className="truncate text-sm font-medium" title={name}>
                    {name}
                  </div>
                  <div className="flex flex-wrap items-center gap-1.5 text-xs text-muted-foreground">
                    {item.artifact.mediaType && (
                      <span className="rounded bg-muted px-1.5 py-0.5">{item.artifact.mediaType}</span>
                    )}
                    <span>{formatArtifactSize(item.artifact.size)}</span>
                    <Badge variant={item.artifact.state === 'uploaded' && !expired ? 'secondary' : 'outline'}>
                      {expired ? '已过期' : item.artifact.state}
                    </Badge>
                    {item.artifact.expiresAt && (
                      <span>过期时间：{formatTimestamp(item.artifact.expiresAt)}</span>
                    )}
                  </div>
                </div>
                <Button
                  type="button"
                  size="sm"
                  variant="outline"
                  onClick={() => void onDownload(item)}
                  disabled={expired || !isArtifactDownloadable(item) || downloadingId !== null}
                >
                  {downloadingId === item.artifact.id ? (
                    <Loader2 className="h-4 w-4 animate-spin" />
                  ) : (
                    <Download className="h-4 w-4" />
                  )}
                  下载
                </Button>
              </li>
            );
          })}
        </ul>
      </CardContent>
    </Card>
  );
}
