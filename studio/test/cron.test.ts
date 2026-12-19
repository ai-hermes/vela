import assert from 'node:assert/strict';
import { test } from 'node:test';
import { cronMatches, describeCron, isValidCron, nextRun, parseCron } from '../server/cron.ts';

test('validates cron expressions', () => {
  assert.equal(isValidCron('0 9 * * *'), true);
  assert.equal(isValidCron('*/5 * * * *'), true);
  assert.equal(isValidCron('0 8 * * 1'), true);
  assert.equal(isValidCron('0 9 * *'), false);
  assert.equal(isValidCron('60 * * * *'), false);
  assert.equal(isValidCron('a b c d e'), false);
});

test('matches a specific minute', () => {
  const fields = parseCron('30 9 * * *');
  assert.equal(cronMatches(fields, new Date(2026, 0, 6, 9, 30)), true);
  assert.equal(cronMatches(fields, new Date(2026, 0, 6, 9, 31)), false);
  assert.equal(cronMatches(fields, new Date(2026, 0, 6, 10, 30)), false);
});

test('matches weekday and step fields', () => {
  const monday = parseCron('0 8 * * 1');
  // 2026-01-05 是周一
  assert.equal(cronMatches(monday, new Date(2026, 0, 5, 8, 0)), true);
  assert.equal(cronMatches(monday, new Date(2026, 0, 6, 8, 0)), false);

  const every5 = parseCron('*/5 * * * *');
  assert.equal(cronMatches(every5, new Date(2026, 0, 6, 8, 10)), true);
  assert.equal(cronMatches(every5, new Date(2026, 0, 6, 8, 11)), false);
});

test('day-of-month and day-of-week are unioned when both restricted', () => {
  const fields = parseCron('0 0 1 * 1');
  assert.equal(cronMatches(fields, new Date(2026, 0, 1, 0, 0)), true); // 1 号
  assert.equal(cronMatches(fields, new Date(2026, 0, 5, 0, 0)), true); // 周一
  assert.equal(cronMatches(fields, new Date(2026, 0, 6, 0, 0)), false);
});

test('nextRun finds the following matching minute', () => {
  const next = nextRun('0 9 * * *', new Date(2026, 0, 6, 8, 59, 30));
  assert.ok(next);
  assert.equal(next.getHours(), 9);
  assert.equal(next.getMinutes(), 0);
  assert.equal(next.getDate(), 6);
});

test('describeCron renders common schedules', () => {
  assert.equal(describeCron('0 9 * * *'), '每天 09:00');
  assert.equal(describeCron('0 * * * *'), '每小时 00 分');
  assert.equal(describeCron('30 8 * * 1'), '每周一 08:30');
  assert.equal(describeCron('*/5 * * * *'), '*/5 * * * *');
});
