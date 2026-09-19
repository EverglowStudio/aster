import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vitest";
import { SafeMarkdown } from "../src/Markdown.tsx";
import { safeLink } from "../src/links.ts";

describe("untrusted Markdown", () => {
  it("renders rich text with no raw HTML, remote resources, executable links, or input controls", () => {
    const html = renderToStaticMarkup(<SafeMarkdown sourceId="source" blockId="body" onAction={() => { throw new Error("Rendering must not trigger host actions"); }} text={[
      "# A heading\n\n**Bold** and _emphasis_ and `inline code`.",
      '<script>alert(1)</script>\n<iframe src="https://bad.invalid"></iframe>\n<img src=x onerror=alert(1)>',
      '[bad](javascript:alert%281%29) [data](data:text/html,test) [allowed](https://example.org) [relative](../document.md)',
      '![An image](https://bad.invalid/track.png)',
      '- [x] Complete\n- [ ] Pending',
      '| Key | Value |\n| --- | --- |\n| One | Two |',
      '```text\n</script><script>alert("escaped")</script>\n```',
    ].join("\n\n")} />);
    expect(html).toContain("<h1>A heading</h1>");
    expect(html).toContain("<strong>Bold</strong>");
    expect(html).toContain("<table>");
    expect(html).toContain('role="checkbox"');
    expect(html).toContain("&lt;/script&gt;&lt;script&gt;");
    expect(html).toContain("Copy code");
    expect(html).not.toMatch(/<(script|iframe|img|input)\b/i);
    expect(html).not.toMatch(/\b(href|src|onclick|onerror)=/i);
    expect(html.match(/role="link"/g)).toHaveLength(2);
  });

  it.each(["javascript:alert(1)", "JaVaScRiPt:evil", "data:text/html,test", "file:///private/file", "vbscript:evil", "//host/path", "\\host\\file", "https://host/\npath", "https://name:secret@host/path"])("rejects unsafe host link %s", (href) => {
    expect(safeLink(href)).toBeNull();
  });

  it.each(["https://example.org/path?q=one#part", "mailto:person@example.org", "../notes.md", "./目录.md", "#section"])("forwards a display reference for host validation: %s", (href) => {
    expect(safeLink(href)).toBe(href);
  });
});
