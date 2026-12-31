import type { Request } from '../api/types';

export function RequestFailure({ request }: { request: Pick<Request, 'status' | 'failure' | 'lastError'> }) {
  if (request.status !== 'failed') return null;
  const { failure } = request;
  const budgetReason = failure?.reason === 'budget_exhausted'
    ? '本次运行预算已耗尽。'
    : failure?.reason === 'budget_unsupported'
      ? '运行所需的预算能力或计价快照不可用。'
      : null;

  return (
    <div className="space-y-2">
      <div className="text-sm font-medium">Failure</div>
      <div className="space-y-2 rounded-md border border-red-200 bg-red-50 p-4 text-sm text-red-900">
        {budgetReason && <div>{budgetReason}</div>}
        {failure ? (
          <>
            <div>
              kind：<code className="rounded bg-red-100 px-1">{failure.kind}</code>
            </div>
            {failure.reason && (
              <div>
                reason：
                <code className="rounded bg-red-100 px-1">{failure.reason}</code>
              </div>
            )}
          </>
        ) : (
          <div>服务端未返回 failure 详情</div>
        )}
        {request.lastError && <div className="break-words">lastError：{request.lastError}</div>}
      </div>
    </div>
  );
}
