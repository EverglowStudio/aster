import { Children, isValidElement, memo, useMemo, type ReactNode } from "react";
import Markdown, { type Components } from "react-markdown";
import remarkGfm from "remark-gfm";
import type { DisplayAction } from "./protocol.ts";
import { safeLink } from "./links.ts";

interface ContentActions {
  sourceId: string;
  blockId: string;
  onAction: (action: DisplayAction) => void;
}

export function CodeBlock({ text, language, sourceId, blockId, onAction }: ContentActions & { text: string; language: string }) {
  return (
    <section className="code-block" aria-label={language ? `${language} code` : "Code"}>
      <header className="flex items-center justify-between gap-3">
        <span className="truncate font-mono">{language || "Plain text"}</span>
        <button className="copy-button" type="button" aria-label="Copy code" onClick={() => onAction({ kind: "copyCode", sourceId, blockId, text })}>
          <svg viewBox="0 0 16 16" width="14" height="14" fill="none" stroke="currentColor" aria-hidden="true">
            <rect x="5.5" y="5.5" width="8" height="8" rx="1.5" />
            <path d="M10.5 3.5v-1a1 1 0 0 0-1-1h-7a1 1 0 0 0-1 1v7a1 1 0 0 0 1 1h1" />
          </svg>
          Copy
        </button>
      </header>
      <pre tabIndex={0}><code>{text}</code></pre>
    </section>
  );
}

const ALLOWED = ["p", "br", "em", "strong", "del", "a", "img", "code", "pre", "blockquote", "ul", "ol", "li", "hr",
  "h1", "h2", "h3", "h4", "h5", "h6", "table", "thead", "tbody", "tr", "th", "td", "input", "section", "sup"];

export const SafeMarkdown = memo(function SafeMarkdown({ text, sourceId, blockId, onAction }: ContentActions & { text: string }) {
  const components = useMemo<Components>(() => ({
    a: ({ href, children }) => {
      const link = href ? safeLink(href) : null;
      return link ? (
        <button type="button" role="link" className="markdown-link" onClick={() => onAction({ kind: "openLink", sourceId, href: link })}>
          {children}
        </button>
      ) : <span>{children}</span>;
    },
    // Images are not part of the text publisher and must not fetch remote bytes.
    img: ({ alt }) => <span className="image-description">[Image{alt ? `: ${alt}` : ""}]</span>,
    pre: ({ children }) => {
      const child = Children.toArray(children)[0];
      if (!isValidElement<{ children?: ReactNode; className?: string }>(child)) return <pre>{children}</pre>;
      const code = typeof child.props.children === "string" ? child.props.children : "";
      const language = /(?:^|\s)language-([^\s]+)/.exec(child.props.className ?? "")?.[1] ?? "";
      return <CodeBlock text={code} language={language} sourceId={sourceId} blockId={blockId} onAction={onAction} />;
    },
    input: ({ checked }) => <span role="checkbox" aria-checked={Boolean(checked)} aria-disabled="true" className="task-marker">{checked ? "✓" : "○"}</span>,
    table: ({ children }) => <div className="table-scroll" tabIndex={0}><table>{children}</table></div>,
  }), [sourceId, blockId, onAction]);

  return (
    <div className="markdown">
      <Markdown skipHtml allowedElements={ALLOWED} remarkPlugins={[remarkGfm]} components={components}
        urlTransform={(url) => safeLink(url) ?? ""}>
        {text}
      </Markdown>
    </div>
  );
});
