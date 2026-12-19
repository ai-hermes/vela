import type { ReactNode } from 'react';
import { parseMarkdown, type InlineToken, type MarkdownNode } from './markdown-parser';
import { cn } from '@/lib/utils';

function renderInlines(tokens: InlineToken[]): ReactNode {
  return tokens.map((token, index) => {
    if (token.bold) return <strong key={index}>{token.text}</strong>;
    if (token.code) {
      return (
        <code
          key={index}
          className="rounded-[4px] bg-[#f1f3f5] px-1 py-0.5 font-mono text-[12px] text-[#42464e]"
        >
          {token.text}
        </code>
      );
    }
    if (token.href) {
      return (
        <a key={index} href={token.href} className="text-[#3772ff] hover:underline">
          {token.text}
        </a>
      );
    }
    return <span key={index}>{token.text}</span>;
  });
}

function renderNode(node: MarkdownNode, key: number): ReactNode {
  switch (node.kind) {
    case 'h2':
      return <h2 key={key}>{renderInlines(node.inlines)}</h2>;
    case 'h3':
      return <h3 key={key}>{renderInlines(node.inlines)}</h3>;
    case 'p':
      return <p key={key}>{renderInlines(node.inlines)}</p>;
    case 'ul':
      return (
        <ul key={key}>
          {node.items.map((item, index) => (
            <li key={index}>{renderInlines(item)}</li>
          ))}
        </ul>
      );
    case 'ol':
      return (
        <ol key={key}>
          {node.items.map((item, index) => (
            <li key={index}>{renderInlines(item)}</li>
          ))}
        </ol>
      );
    case 'table':
      return (
        <div key={key} className="my-[8px] overflow-x-auto rounded-[8px] border border-[#e3e5eb]">
          <table className="w-full border-collapse text-[15px] leading-[24px]">
            <thead>
              <tr className="border-b border-[#e3e5eb] bg-[#fafbfc]">
                {node.header.map((cell, index) => (
                  <th key={index} className="px-[12px] py-[8px] text-left font-medium text-black">
                    {renderInlines(cell)}
                  </th>
                ))}
              </tr>
            </thead>
            <tbody>
              {node.rows.map((row, rowIndex) => (
                <tr key={rowIndex} className="border-b border-[#e3e5eb] last:border-b-0">
                  {row.map((cell, cellIndex) => (
                    <td key={cellIndex} className="px-[12px] py-[8px] text-black/85">
                      {renderInlines(cell)}
                    </td>
                  ))}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      );
    default:
      return null;
  }
}

export function Markdown({ source, className }: { source: string; className?: string }) {
  const nodes = parseMarkdown(source);
  return (
    <div className={cn('vs-markdown', className)}>{nodes.map((node, index) => renderNode(node, index))}</div>
  );
}
