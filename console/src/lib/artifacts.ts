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
  return `/api${url}`;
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

/**
 * Download through a temporary same-origin anchor. The presigned path is
 * validated before any DOM action, and no browsing context is opened, so an
 * async intent lookup cannot lose user activation or expose an opener.
 */
export function triggerArtifactDownload(
  url: string,
  filename: string,
  createAnchor: ArtifactDownloadAnchorFactory = createDownloadAnchor,
): void {
  const href = resolveArtifactDownloadURL(url);
  const anchor = createAnchor();
  anchor.href = href;
  anchor.download = filename || 'artifact';
  anchor.rel = 'noopener noreferrer';
  try {
    anchor.click();
  } finally {
    anchor.remove();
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
