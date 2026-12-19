/**
 * 极简 Markdown 解析器（纯函数，无 JSX），供流式渲染使用。
 * 约束：对任意「半截」输入都必须终止并返回结果 —— 流式场景下每次 delta 都会重新解析。
 */

export interface InlineToken {
  text: string;
  bold?: boolean;
  code?: boolean;
  href?: string;
}

export type MarkdownNode =
  | { kind: 'h2' | 'h3' | 'p'; inlines: InlineToken[] }
  | { kind: 'ul' | 'ol'; items: InlineToken[][] }
  | { kind: 'table'; header: InlineToken[][]; rows: InlineToken[][][] };

export function parseInline(text: string): InlineToken[] {
  const tokens: InlineToken[] = [];
  const pattern = /(\*\*[^*]+\*\*|`[^`]+`|\[[^\]]+\]\([^)]+\))/g;
  let last = 0;
  let match: RegExpExecArray | null;
  while ((match = pattern.exec(text)) !== null) {
    if (match.index > last) tokens.push({ text: text.slice(last, match.index) });
    const token = match[0];
    if (token.startsWith('**')) {
      tokens.push({ text: token.slice(2, -2), bold: true });
    } else if (token.startsWith('`')) {
      tokens.push({ text: token.slice(1, -1), code: true });
    } else {
      const link = /\[([^\]]+)\]\(([^)]+)\)/.exec(token);
      tokens.push({ text: link?.[1] ?? token, href: link?.[2] });
    }
    last = match.index + token.length;
  }
  if (last < text.length) tokens.push({ text: text.slice(last) });
  return tokens;
}

function splitRow(line: string): string[] {
  return line
    .replace(/^\|/, '')
    .replace(/\|$/, '')
    .split('|')
    .map((cell) => cell.trim());
}

const isTableSeparator = (line: string | undefined) =>
  !!line && /^\|?[\s:-]+\|[\s|:-]*$/.test(line);

const isUnordered = (line: string) => line.trimStart().startsWith('- ');
const isOrdered = (line: string) => /^\d+\.\s/.test(line.trimStart());
const isTableRow = (line: string) => line.trimStart().startsWith('|');

export function parseMarkdown(source: string): MarkdownNode[] {
  const lines = source.split('\n');
  const nodes: MarkdownNode[] = [];
  let i = 0;

  while (i < lines.length) {
    const line = lines[i];

    if (line.trim() === '') {
      i += 1;
      continue;
    }

    if (line.startsWith('### ')) {
      nodes.push({ kind: 'h3', inlines: parseInline(line.slice(4)) });
      i += 1;
      continue;
    }
    if (line.startsWith('## ')) {
      nodes.push({ kind: 'h2', inlines: parseInline(line.slice(3)) });
      i += 1;
      continue;
    }

    if (isUnordered(line)) {
      const items: InlineToken[][] = [];
      while (i < lines.length && isUnordered(lines[i])) {
        items.push(parseInline(lines[i].trimStart().slice(2)));
        i += 1;
      }
      nodes.push({ kind: 'ul', items });
      continue;
    }

    if (isOrdered(line)) {
      const items: InlineToken[][] = [];
      while (i < lines.length && isOrdered(lines[i])) {
        items.push(parseInline(lines[i].trimStart().replace(/^\d+\.\s/, '')));
        i += 1;
      }
      nodes.push({ kind: 'ol', items });
      continue;
    }

    if (isTableRow(line) && isTableSeparator(lines[i + 1])) {
      const header = splitRow(line).map(parseInline);
      i += 2;
      const rows: InlineToken[][][] = [];
      while (i < lines.length && isTableRow(lines[i])) {
        rows.push(splitRow(lines[i]).map(parseInline));
        i += 1;
      }
      nodes.push({ kind: 'table', header, rows });
      continue;
    }

    const paragraph: string[] = [];
    while (
      i < lines.length &&
      lines[i].trim() !== '' &&
      !lines[i].startsWith('## ') &&
      !lines[i].startsWith('### ') &&
      !isUnordered(lines[i]) &&
      !isOrdered(lines[i]) &&
      !isTableRow(lines[i])
    ) {
      paragraph.push(lines[i]);
      i += 1;
    }
    // 保证进度：流式输入可能出现「以 | 开头但分隔行尚未到达」的半张表格，
    // 此时按段落处理，避免外层 while 不推进导致死循环。
    if (paragraph.length === 0) {
      paragraph.push(lines[i]);
      i += 1;
    }
    nodes.push({ kind: 'p', inlines: parseInline(paragraph.join(' ')) });
  }

  return nodes;
}
