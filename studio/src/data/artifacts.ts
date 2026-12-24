/** Whether the artifact list should offer a "load more" control for the current view. */
export function shouldShowArtifactLoadMore(nextCursor: string | null, query: string): boolean {
  return Boolean(nextCursor) && !query.trim();
}

/** Empty-state copy distinguishes a truly empty catalog from a page that needs more scanning. */
export function artifactEmptyTitle(options: { query: string; nextCursor: string | null; loadedCount: number }): string {
  if (options.query.trim()) return '没有符合筛选条件的产物';
  if (options.nextCursor && options.loadedCount === 0) {
    return '当前页没有 Studio 上传的产物，可继续加载扫描更多';
  }
  return '还没有 Studio 上传的产物，上传一个文件开始吧';
}
