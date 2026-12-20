import assert from 'node:assert/strict';
import { test } from 'node:test';
import { parseSSE } from '../src/api/sse-parser.ts';

async function* chunks(list: string[]) {
  for (const chunk of list) yield chunk;
}

async function collect(list: string[]) {
  const events = [];
  for await (const event of parseSSE(chunks(list))) events.push(event);
  return events;
}

test('parses request + progress frames with ids', async () => {
  const events = await collect([
    'id: 173-queued\nevent: request\ndata: {"status":"queued"}\n\n',
    ': keepalive\n\n',
    'event: progress\ndata: {"seq":1}\n\n',
  ]);
  assert.equal(events.length, 2);
  assert.deepEqual(events[0], {
    event: 'request',
    data: '{"status":"queued"}',
    id: '173-queued',
  });
  assert.equal(events[1].event, 'progress');
  assert.equal(events[1].data, '{"seq":1}');
});

test('handles frames split across chunk boundaries and CRLF', async () => {
  const events = await collect([
    'event: requ',
    'est\r\ndata: {"a":',
    '1}\r\n\r\n',
    'event: progress\ndata: {"b"',
    ':2}\n\n',
  ]);
  assert.equal(events.length, 2);
  assert.equal(events[0].event, 'request');
  assert.equal(events[0].data, '{"a":1}');
  assert.equal(events[1].data, '{"b":2}');
});

test('joins multi-line data and keeps the last id', async () => {
  const events = await collect(['id: 7\nevent: progress\ndata: line1\ndata: line2\n\n']);
  assert.equal(events.length, 1);
  assert.equal(events[0].data, 'line1\nline2');
  assert.equal(events[0].id, '7');
});

test('flushes a trailing frame without a blank line', async () => {
  const events = await collect(['event: request\ndata: {"status":"completed"}']);
  assert.equal(events.length, 1);
  assert.equal(events[0].data, '{"status":"completed"}');
});
