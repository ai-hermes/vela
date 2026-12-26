import { API_BASE } from '../api/client.ts';
import type { ProducedArtifact } from '../api/types.ts';

const DOWNLOAD_PATH_PREFIX = '/v1/artifacts/download/';

/** Human-readable byte size for artifact metadata. */
export function formatArtifactSize(size?: number): string {
  if (size === undefined || size === null || !Number.isFinite(size) || size < 0) return '—';
  if (size < 1024) return `${size} B`;
  const units = ['KiB', 'MiB', 'GiB', 'TiB'];
  let value = size;
  let unit = 'B';
  for (const next of units) {
    if (value < 1024) break;
    value /= 1024;
    unit = next;
  }
  return `${value >= 10 || unit === 'B' ? value.toFixed(0) : value.toFixed(1)} ${unit}`;
}

/**
 * Resolve a control-plane-origin-relative presigned download path against the
 * console `/api` proxy. Only the presigned download path is accepted; the
 * server never returns absolute URLs or other paths.
 */
export function resolveArtifactDownloadURL(url: string): string {
  if (
    !url.startsWith(DOWNLOAD_PATH_PREFIX) ||
    url.includes('://') ||
    url.includes('..') ||
    url.includes('?') ||
    url.includes('#')
  ) {
    throw new Error('artifact download URL is invalid');
  }
  return `${API_BASE}${url}`;
}

export interface ArtifactDownloadAnchor {
  href: string;
  download: string;
  rel: string;
  click(): void;
  remove(): void;
}

export type ArtifactDownloadAnchorFactory = () => ArtifactDownloadAnchor;

function createDownloadAnchor(): ArtifactDownloadAnchor {
  const anchor = document.createElement('a');
  anchor.hidden = true;
  document.body.appendChild(anchor);
  return anchor;
}

function downloadFilename(disposition: string | null, fallback: string): string {
  // The artifact endpoint sends an RFC 5987 UTF-8 name and a quoted ASCII fallback.
  const encoded = disposition?.match(/;\s*filename\*=UTF-8''([^;]+)/i)?.[1];
  if (encoded) {
    try {
      return decodeURIComponent(encoded);
    } catch {
      // Use the ASCII filename if the extended value is malformed.
    }
  }
  return disposition?.match(/;\s*filename="([^"]+)"/i)?.[1] || fallback || 'artifact';
}

/** Save only after the presigned GET and its body have both completed successfully. */
export async function triggerArtifactDownload(
  url: string,
  filename: string,
  createAnchor: ArtifactDownloadAnchorFactory = createDownloadAnchor,
): Promise<void> {
  const response = await fetch(resolveArtifactDownloadURL(url), { cache: 'no-store' });
  if (!response.ok) {
    const payload: unknown = await response.json().catch(() => null);
    const message =
      payload && typeof payload === 'object' && 'error' in payload && typeof payload.error === 'string'
        ? payload.error
        : '';
    throw new Error(message ? `HTTP ${response.status}（${message}）` : `HTTP ${response.status}`);
  }

  const name = downloadFilename(response.headers.get('Content-Disposition'), filename);
  const href = URL.createObjectURL(await response.blob());
  try {
    const anchor = createAnchor();
    try {
      anchor.href = href;
      anchor.download = name;
      anchor.rel = 'noopener noreferrer';
      anchor.click();
    } finally {
      anchor.remove();
    }
  } finally {
    // Give the browser time to start reading the blob after the click.
    setTimeout(() => URL.revokeObjectURL(href), 1000);
  }
}

/** Display name for a produced artifact, preferring stored metadata. */
export function artifactDisplayName(item: ProducedArtifact): string {
  return item.artifact.name || item.ref.name || item.artifact.id;
}

/** A snapshot item is expired once its known control-plane TTL is past. */
export function artifactExpired(item: ProducedArtifact, now = Date.now()): boolean {
  if (!item.artifact.expiresAt) return false;
  const expiresAt = Date.parse(item.artifact.expiresAt);
  return Number.isFinite(expiresAt) && expiresAt <= now;
}

/** A snapshot item is downloadable only while uploaded and not past its TTL. */
export function isArtifactDownloadable(item: ProducedArtifact, now = Date.now()): boolean {
  return item.artifact.state === 'uploaded' && !artifactExpired(item, now);
}
