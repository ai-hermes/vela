import assert from 'node:assert/strict';
import { test } from 'node:test';
import { parseInline, parseMarkdown } from '../src/components/chat/markdown-parser.ts';

const SAMPLE = `基于对「渠道 ROI」的分析，结论如下：

## 核心结论

整体表现稳定，**头部**贡献最大。

### 主要发现

- 头部维度贡献 62%
- 长尾效率下滑

| 维度 | 本期 | 环比 |
| --- | --- | --- |
| 头部 | 62.0% | +3.1pp |
| 长尾 | 13.5% | -1.4pp |

### 建议

1. 保持头部预算
2. 补充口径对齐

数据来源：[指标口径字典](#dataset)`;

test('parses headings, lists, table and paragraph', () => {
  const nodes = parseMarkdown(SAMPLE);
  const kinds = nodes.map((node) => node.kind);
  assert.deepEqual(kinds, ['p', 'h2', 'p', 'h3', 'ul', 'table', 'h3', 'ol', 'p']);

  const table = nodes.find((node) => node.kind === 'table');
  assert.ok(table && table.kind === 'table');
  assert.equal(table.header.length, 3);
  assert.equal(table.rows.length, 2);
});

test('parses inline bold / code / link', () => {
  const tokens = parseInline('a **b** `c` [d](e)');
  assert.deepEqual(
    tokens.map((token) => [token.text, token.bold ?? false, token.code ?? false, token.href]),
    [
      ['a ', false, false, undefined],
      ['b', true, false, undefined],
      [' ', false, false, undefined],
      ['c', false, true, undefined],
      [' ', false, false, undefined],
      ['d', false, false, 'e'],
    ],
  );
});

test('terminates on every streaming prefix', () => {
  for (let i = 0; i <= SAMPLE.length; i += 1) {
    const nodes = parseMarkdown(SAMPLE.slice(0, i));
    assert.ok(Array.isArray(nodes), `prefix ${i} should parse`);
  }
});

test('half-written table row does not hang', () => {
  const nodes = parseMarkdown('| 维度 | 本期 |');
  assert.equal(nodes.length, 1);
  assert.equal(nodes[0].kind, 'p');
});
