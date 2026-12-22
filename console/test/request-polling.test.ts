import assert from 'node:assert/strict';
import test from 'node:test';
import {
  REQUEST_POLL_INTERVAL_MS,
  createPollController,
  createRequestLoadGuard,
  shouldPollRequest,
} from '../src/lib/requestPolling.ts';

function createFakeTimers() {
  let nextId = 1;
  const active = new Map<number, { callback: () => void; intervalMs: number }>();
  const setCalls: number[] = [];
  return {
    timers: {
      setInterval(callback: () => void, intervalMs: number) {
        const handle = nextId++;
        active.set(handle, { callback, intervalMs });
        setCalls.push(intervalMs);
        return handle;
      },
      clearInterval(handle: unknown) {
        active.delete(handle as number);
      },
    },
    setCalls,
    activeCount: () => active.size,
    tick: () => {
      for (const entry of [...active.values()]) entry.callback();
    },
  };
}

const flush = () => new Promise<void>((resolve) => setImmediate(resolve));

test('shouldPollRequest polls only non-terminal waiting/pending requests', () => {
  assert.equal(shouldPollRequest(null), false);
  assert.equal(shouldPollRequest({ status: 'admitted', waiting: false }), false);
  assert.equal(shouldPollRequest({ status: 'admitted', waiting: true }), true);
  assert.equal(
    shouldPollRequest({
      status: 'admitted',
      waiting: false,
      pendingInputs: [
        {
          id: 'pi_1',
          kind: 'tool_approval',
        },
      ],
    }),
    true,
  );
  assert.equal(
    shouldPollRequest({ status: 'admitted', waiting: true, pendingInputs: [] }),
    true,
  );
  assert.equal(
    shouldPollRequest({ status: 'completed', waiting: true, pendingInputs: [{ id: 'pi_2', kind: 'event' }] }),
    false,
  );
  assert.equal(shouldPollRequest({ status: 'failed', waiting: true }), false);
  assert.equal(shouldPollRequest({ status: 'queued', waiting: false }), false);
});

test('shouldPollRequest keeps polling after a decision is queued until terminal', () => {
  const admitted = { status: 'admitted' as const, waiting: false, pendingInputs: [] };
  assert.equal(shouldPollRequest(admitted), false);
  assert.equal(shouldPollRequest(admitted, { awaitingQueuedDelivery: true }), true);
  assert.equal(
    shouldPollRequest({ status: 'completed', waiting: false }, { awaitingQueuedDelivery: true }),
    false,
  );
  assert.equal(
    shouldPollRequest({ status: 'failed', waiting: false }, { awaitingQueuedDelivery: true }),
    false,
  );
});

test('createRequestLoadGuard rejects stale sequences and stale request ids', () => {
  const guard = createRequestLoadGuard();
  guard.setActiveId('req-a');
  const firstPoll = guard.next('req-a');
  assert.equal(guard.isCurrent(firstPoll), true);

  const actionRefresh = guard.next('req-a');
  assert.equal(guard.isCurrent(actionRefresh), true);
  assert.equal(guard.isCurrent(firstPoll), false, 'late poll must not overwrite newer action refresh');

  guard.setActiveId('req-b');
  assert.equal(guard.isCurrent(actionRefresh), false, 'old request refresh must not apply after navigation');
  assert.equal(guard.isActive('req-a'), false);
  assert.equal(guard.isActive('req-b'), true);

  const newRequestLoad = guard.next('req-b');
  assert.equal(guard.isCurrent(newRequestLoad), true);
  assert.equal(guard.isCurrent(actionRefresh), false);
});

test('createPollController avoids overlapping polls and clears its timer when stopped/inactive', async () => {
  const fake = createFakeTimers();
  let active = true;
  let polls = 0;
  const pending: { resolve: (() => void) | null } = { resolve: null };
  const poller = createPollController({
    intervalMs: REQUEST_POLL_INTERVAL_MS,
    isActive: () => active,
    poll: () => {
      polls += 1;
      return new Promise<void>((resolve) => {
        pending.resolve = resolve;
      });
    },
    timers: fake.timers,
  });

  assert.equal(poller.isRunning(), false);
  poller.start();
  assert.equal(poller.isRunning(), true);
  assert.deepEqual(fake.setCalls, [2000]);
  poller.start(); // idempotent
  assert.equal(fake.setCalls.length, 1);

  fake.tick();
  await flush();
  assert.equal(polls, 1);

  fake.tick(); // previous poll still in flight: skipped
  await flush();
  assert.equal(polls, 1);

  assert.ok(pending.resolve);
  pending.resolve();
  await flush();

  fake.tick();
  await flush();
  assert.equal(polls, 2);

  assert.ok(pending.resolve);
  pending.resolve();
  await flush();

  active = false;
  fake.tick();
  assert.equal(fake.activeCount(), 0);
  assert.equal(poller.isRunning(), false);
  fake.tick();
  await flush();
  assert.equal(polls, 2);
});

test('createPollController stop clears the interval before the next tick', async () => {
  const fake = createFakeTimers();
  let polls = 0;
  const poller = createPollController({
    isActive: () => true,
    poll: () => {
      polls += 1;
    },
    timers: fake.timers,
  });

  poller.start();
  assert.equal(fake.activeCount(), 1);
  poller.stop();
  assert.equal(fake.activeCount(), 0);
  assert.equal(poller.isRunning(), false);
  fake.tick();
  await flush();
  assert.equal(polls, 0);

  // A stopped controller can be restarted cleanly (e.g. effect re-run).
  poller.start();
  assert.equal(fake.activeCount(), 1);
  fake.tick();
  await flush();
  assert.equal(polls, 1);
  poller.stop();
});
