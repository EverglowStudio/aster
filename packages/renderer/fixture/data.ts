import type { Appearance, Body, ConversationView, DisplayView, DocumentView, Turn } from "../src/protocol.ts";

export type Scenario = "conversation" | "document" | "history" | "large" | "unsafe" | "pending" | "empty";
export const APPEARANCE: Appearance = { theme: "light", font: "system", scale: 1 };
const ready = (id: string, text: string): Body => ({ state: "ready", blocks: [{ id, kind: "markdown", text }] });

export function conversation(): ConversationView {
  return {
    kind: "conversation", id: "conversation-field-notes", title: "A quieter place to think",
    subtitle: "Field notes / Aster", appearance: APPEARANCE,
    window: { start: 0, total: 4, before: null, after: null },
    turns: [
      { id: "turn-1", role: "user", label: "You", timestamp: "10:24", state: "complete", body: ready("question", "Let’s make the reading experience feel calm. What should we focus on first?") },
      { id: "turn-2", role: "assistant", label: "Aster", timestamp: "10:24", state: "complete", body: {
        state: "ready", blocks: [
          { id: "response", kind: "markdown", text: "Start with the content. Give it room, keep the controls close, and make every update feel predictable.\n\n### Three things that matter\n\n1. **A comfortable measure.** Shorter lines are easier to follow, especially across long conversations.\n2. **A stable reading position.** New text should wait patiently when you’re reading earlier messages.\n3. **Details on demand.** Keep tool output nearby without letting it overwhelm the conversation." },
          { id: "tool", kind: "tool", title: "Read notes/reading-experience.md", state: "complete", text: "# Reading experience\n\n- Preserve the reader’s place.\n- Keep input in native controls.\n- Show only the current window.\n\n4 sections · 28 lines" },
          { id: "code", kind: "code", language: "swift", text: 'let reader = WKWebView(frame: .zero)\nreader.loadFileURL(indexURL, allowingReadAccessTo: assetsURL)\n' },
          { id: "summary", kind: "markdown", text: "The result should feel like a well-kept notebook: **clear, quiet, and always where you left it.**\n\nRead the [design notes](notes/design.md) or the [Markdown guide](https://commonmark.org/help/)." },
        ],
      } },
      { id: "turn-3", role: "user", label: "You", timestamp: "10:26", state: "complete", body: ready("follow-up", "Good. Keep the input native, and let me read without losing my place. 中文和 emoji 也要自然。🌿") },
      { id: "turn-4", role: "assistant", label: "Aster", timestamp: "10:26", state: "streaming", body: ready("live", "Absolutely. The reading surface follows new text only when you’re already at the end.") },
    ],
  };
}

export function history(start = 9_936, count = 64): ConversationView {
  const end = Math.min(10_000, start + count);
  const turns: Turn[] = Array.from({ length: end - start }, (_, offset) => {
    const number = start + offset;
    return { id: `history-${number}`, role: number % 2 === 0 ? "user" : "assistant", label: number % 2 === 0 ? "You" : "Aster",
      timestamp: null, state: "complete", body: ready(`block-${number}`, `Message **${number + 1}**\n\nA bounded view into a longer conversation. Only the requested window is constructed. 阅读位置会在新的内容到来时保留。\n\nA little space to pause, notice, and continue.`) };
  });
  return { kind: "conversation", id: "history", title: "Notes along the way", subtitle: "10,000 synthetic turns · windowed fixture", appearance: APPEARANCE,
    window: { start, total: 10_000, before: start > 0 ? String(Math.max(0, start - 32)) : null, after: end < 10_000 ? String(start + 32) : null }, turns };
}

function documentView(): DocumentView {
  return { kind: "document", id: "document-reading", title: "The reading room", subtitle: "notes/reading-room.md · Read only", appearance: APPEARANCE,
    body: ready("document", "A small set of principles for a thoughtful workspace.\n\n## Make room for attention\n\nThe best interface gets out of the way of an idea. Space, rhythm, and a little restraint help a page feel easy to return to.\n\n> A good reading surface remembers where you are.\n\n### A few details\n\n- [x] A considered light and dark palette\n- [x] Clear code blocks and useful tables\n- [x] Native text selection\n- [ ] A real cup of tea\n\n| Element | Intention |\n| :--- | :--- |\n| Typography | Comfortable at every scale |\n| Motion | Only when it helps |\n| Updates | Preserve your place |\n\n### Small, explicit contracts\n\n```ts\nconst appearance = {\n  theme: \"system\",\n  font: \"serif\",\n  scale: 1.15,\n};\n```\n\n中文、English、そして日本語。A shared space for many kinds of thinking. 🌿\n\nContinue with the [field notes](./field-notes.md).") };
}

export function largeDocument(): DocumentView {
  // About 3 MiB of UTF-8 text. This deliberately exceeds the retired 2 MiB bridge.
  const paragraph = "阅读是一种缓慢的探索。🌿 Each page keeps its place as the conversation grows. ";
  return { kind: "document", id: "large-document", title: "A long afternoon", subtitle: "Large Unicode document · more than 2 MiB", appearance: APPEARANCE,
    body: { state: "ready", blocks: Array.from({ length: 48 }, (_, index) => ({ id: `chapter-${index}`, kind: "markdown" as const,
      text: `## Chapter ${index + 1}\n\n` + Array.from({ length: 12 }, (_, line) => `${index + 1}.${line + 1} — ${paragraph.repeat(48)}\n\n`).join("")
        + (index === 47 ? "**End of long document · 全文完整。🌿**" : "") })) } };
}

export function scenarioView(scenario: Scenario): DisplayView {
  if (scenario === "conversation") return conversation();
  if (scenario === "history") return history();
  if (scenario === "large") return largeDocument();
  if (scenario === "empty") return { ...conversation(), turns: [], window: { start: 0, total: 0, before: null, after: null } };
  if (scenario === "pending") return { ...documentView(), body: { state: "pending", message: "This document’s content has not arrived on this device yet." } };
  if (scenario === "unsafe") return { ...documentView(), id: "unsafe-document", title: "Untrusted Markdown", body: ready("unsafe", [
    "Ordinary **Markdown** remains readable.",
    '<script>window.__asterInjected = true</script>',
    '<img src="https://example.invalid/tracker" onerror="window.__asterInjected = true">',
    '<iframe srcdoc="<script>alert(1)</script>"></iframe>',
    '[script link](javascript:alert%281%29) · [data link](data:text/html,test) · [local file](file:///etc/passwd)',
    '![Remote illustration](https://example.invalid/tracker.png)',
    '[Allowed external link](https://commonmark.org/help/) · [Published relative document](../notes.md)',
    '```text\n</script><script>window.__asterInjected = true</script>\nquotes: " \' \\ · Unicode: 中文 🌿\n```',
  ].join("\n\n")) };
  return documentView();
}
