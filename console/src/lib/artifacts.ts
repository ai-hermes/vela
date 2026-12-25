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

/** Display name for a produced artifact, preferring stored metadata. */
export function artifactDisplayName(item: ProducedArtifact): string {
  return item.artifact.name || item.ref.name || item.artifact.id;
}

/** A snapshot item is downloadable only while its settlement-time state is uploaded. */
export function isArtifactDownloadable(item: ProducedArtifact): boolean {
  return item.artifact.state === 'uploaded';
}
