import { expect, test, type Page } from "playwright/test";

async function settled(page: Page) {
  await expect.poll(() => page.evaluate(() => window.AsterFixture.getSnapshot().sender.unacknowledged)).toBe(0);
}

async function firstAnchor(page: Page) {
  return page.locator(".reader-viewport").evaluate((viewport) => {
    const bounds = viewport.getBoundingClientRect();
    const anchor = Array.from(viewport.querySelectorAll<HTMLElement>("[data-scroll-anchor]"))
      .find((item) => item.getBoundingClientRect().top >= bounds.top && item.getBoundingClientRect().top < bounds.bottom);
    if (!anchor) throw new Error("No visible reading anchor");
    return { id: anchor.dataset.scrollAnchor!, top: anchor.getBoundingClientRect().top - bounds.top };
  });
}

async function anchorTop(page: Page, id: string) {
  return page.locator(".reader-viewport").evaluate((viewport, anchorId) => {
    const anchor = Array.from(viewport.querySelectorAll<HTMLElement>("[data-scroll-anchor]"))
      .find((item) => item.dataset.scrollAnchor === anchorId);
    if (!anchor) throw new Error("Reading anchor was lost");
    return anchor.getBoundingClientRect().top - viewport.getBoundingClientRect().top;
  }, id);
}

test.beforeEach(async ({ page }) => { await page.goto("/"); await settled(page); });

test("renders rich content and forwards exact copy/link actions to the host", async ({ page }, info) => {
  await expect(page.getByText("Display fixture · No Rust, Agent, or sync connection")).toBeVisible();
  await expect(page.locator("[data-turn-id]")).toHaveCount(4);
  await expect(page.locator(".aster-renderer textarea, .aster-renderer input, .aster-renderer [contenteditable=true]")).toHaveCount(0);
  const code = page.locator('.content-block[data-block-id="code"]');
  const expectedCode = await code.locator("code").textContent();
  await code.getByRole("button", { name: "Copy code" }).click();
  await expect.poll(() => page.evaluate(() => window.AsterFixture.getSnapshot().lastAction)).toEqual({ kind: "copyCode", sourceId: "turn-2", blockId: "code", text: expectedCode });
  await page.getByRole("link", { name: "design notes" }).click();
  await expect.poll(() => page.evaluate(() => window.AsterFixture.getSnapshot().lastAction)).toEqual({ kind: "openLink", sourceId: "turn-2", href: "notes/design.md" });
  await expect(page).toHaveURL("http://127.0.0.1:4178/");
  await page.locator(".tool-block summary").click();
  await expect(page.locator(".tool-block pre")).toBeVisible();
  await page.locator(".reader-viewport").evaluate((element) => { element.scrollTop = 0; });
  await page.screenshot({ path: info.outputPath("conversation-light.png") });
});

test("preserves a history anchor through append and prepend, and renders at most 128 turns", async ({ page }) => {
  await page.getByRole("button", { name: "10,000 turns", exact: true }).click();
  await settled(page);
  await expect(page.locator("[data-turn-id]")).toHaveCount(64);
  const viewport = page.locator(".reader-viewport");
  await viewport.evaluate((element) => { element.scrollTop = 1_000; });
  const anchor = await firstAnchor(page);
  await page.evaluate(() => window.AsterFixture.append("\n\nThe live tail changed."));
  await settled(page);
  expect(Math.abs(await anchorTop(page, anchor.id) - anchor.top)).toBeLessThan(2);
  await expect(page.getByRole("button", { name: "Latest messages", exact: false })).toBeVisible();
  await viewport.evaluate((element) => { element.scrollTop = 0; });
  const topAnchor = await firstAnchor(page);
  await page.getByRole("button", { name: "Earlier messages", exact: false }).click();
  await settled(page);
  expect(Math.abs(await anchorTop(page, topAnchor.id) - topAnchor.top)).toBeLessThan(2);
  expect(await page.locator("[data-turn-id]").count()).toBeLessThanOrEqual(128);
  await page.getByRole("button", { name: "Latest messages", exact: false }).click();
  await settled(page);
  await expect.poll(() => viewport.evaluate((element) => element.scrollHeight - element.clientHeight - element.scrollTop)).toBeLessThan(2);
});

test("follows the live tail only while pinned and keeps text selection on unchanged blocks", async ({ page }) => {
  const viewport = page.locator(".reader-viewport");
  await page.evaluate(() => window.AsterFixture.append("\n\nFollow this new paragraph."));
  await settled(page);
  await expect.poll(() => viewport.evaluate((element) => element.scrollHeight - element.clientHeight - element.scrollTop)).toBeLessThan(2);
  await viewport.evaluate((element) => { element.scrollTop = 0; });
  const selected = await page.locator('[data-turn-id="turn-1"] .markdown p').evaluate((element) => {
    const range = document.createRange();
    range.selectNodeContents(element);
    window.getSelection()?.removeAllRanges();
    window.getSelection()?.addRange(range);
    return range.toString();
  });
  await page.evaluate(() => window.AsterFixture.append(" Another tail update."));
  await settled(page);
  expect(await page.evaluate(() => window.getSelection()?.toString())).toBe(selected);
  expect(await viewport.evaluate((element) => element.scrollTop)).toBeLessThan(2);
});

test("rejects active HTML and remote image loads, and routes links without WebView navigation", async ({ page }) => {
  const requests: string[] = [];
  const dialogs: string[] = [];
  page.on("request", (request) => { if (request.url().includes("example.invalid")) requests.push(request.url()); });
  page.on("dialog", (dialog) => { dialogs.push(dialog.message()); void dialog.dismiss(); });
  await page.getByRole("button", { name: "Untrusted Markdown", exact: true }).click();
  await settled(page);
  await expect(page.locator(".aster-renderer script, .aster-renderer iframe, .aster-renderer img, .aster-renderer a[href]")).toHaveCount(0);
  expect(await page.evaluate(() => (window as Window & { __asterInjected?: boolean }).__asterInjected)).toBeUndefined();
  expect(requests).toEqual([]);
  expect(dialogs).toEqual([]);
  await expect(page.getByRole("link", { name: "script link" })).toHaveCount(0);
  await page.getByRole("link", { name: "Allowed external link" }).click();
  await expect.poll(() => page.evaluate(() => window.AsterFixture.getSnapshot().lastAction?.kind)).toBe("openLink");
  await expect(page).toHaveURL("http://127.0.0.1:4178/");
  const exact = await page.locator(".code-block code").textContent();
  await page.getByRole("button", { name: "Copy code" }).click();
  const action = await page.evaluate(() => window.AsterFixture.getSnapshot().lastAction);
  expect(action?.kind === "copyCode" ? action.text : null).toBe(exact);
});

test("coalesces 100 updates behind one held ACK, then recovers and rebuilds", async ({ page }) => {
  await page.getByRole("button", { name: "Pause ACKs", exact: true }).click();
  const oldText = await page.locator('[data-block-id="live"]').textContent();
  await page.getByRole("button", { name: "Burst 100 updates", exact: false }).click();
  await expect(page.getByTestId("unacknowledged")).toHaveText("1");
  await expect(page.locator('[data-block-id="live"]')).toHaveText(oldText!);
  const paused = await page.evaluate(() => window.AsterFixture.getSnapshot().sender);
  expect(paused.coalesced).toBeGreaterThanOrEqual(99);
  const oldSession = paused.session;
  await page.getByRole("button", { name: "Resume ACKs", exact: true }).click();
  await settled(page);
  await expect(page.locator('[data-block-id="live"]')).toContainText(" · 100");
  const exact = await page.locator('[data-block-id="live"]').textContent();
  await page.getByRole("button", { name: "Rebuild WebView", exact: false }).click();
  await settled(page);
  expect(await page.evaluate(() => window.AsterFixture.getSnapshot().sender.session)).not.toBe(oldSession);
  await expect(page.locator('[data-block-id="live"]')).toHaveText(exact!);
});

test("keeps the old page during an incomplete large transfer and renders all Unicode content after commit", async ({ page }, info) => {
  await page.evaluate(() => window.AsterFixture.holdAcknowledgements(true));
  await page.getByRole("button", { name: "Large document", exact: true }).click();
  await expect(page.locator(".view-heading h1")).toHaveText("A quieter place to think");
  await page.evaluate(() => window.AsterFixture.holdAcknowledgements(false));
  await settled(page);
  await expect(page.locator(".view-heading h1")).toHaveText("A long afternoon");
  await expect(page.locator(".document-body .content-block")).toHaveCount(48);
  await page.locator(".reader-viewport").evaluate((element) => { element.scrollTop = element.scrollHeight; });
  await expect(page.getByText("End of long document · 全文完整。🌿", { exact: true })).toBeVisible();
  await page.screenshot({ path: info.outputPath("large-unicode-tail.png") });
  await page.evaluate(() => window.AsterFixture.rebuild());
  await settled(page);
  await expect(page.locator(".document-body .content-block")).toHaveCount(48);
  await expect(page.getByText("End of long document · 全文完整。🌿", { exact: true })).toHaveCount(1);
});

test("supports system, light, dark, text scale, and narrow reading layouts", async ({ page }, info) => {
  await page.getByRole("button", { name: "Document", exact: true }).click();
  await settled(page);
  const reader = page.locator(".aster-renderer");
  const originalSize = await reader.evaluate((element) => parseFloat(getComputedStyle(element).fontSize));
  await page.getByRole("button", { name: "Larger text", exact: true }).click();
  await settled(page);
  expect(await reader.evaluate((element) => parseFloat(getComputedStyle(element).fontSize))).toBeGreaterThan(originalSize);
  await page.getByRole("button", { name: "Serif font", exact: true }).click();
  await page.getByRole("button", { name: "dark theme", exact: true }).click();
  await settled(page);
  await expect(reader).toHaveAttribute("data-font", "serif");
  expect(await reader.evaluate((element) => getComputedStyle(element).colorScheme)).toBe("dark");
  await page.screenshot({ path: info.outputPath("document-dark-serif.png") });
  await page.getByRole("button", { name: "system theme", exact: true }).click();
  await page.emulateMedia({ colorScheme: "light" });
  await settled(page);
  expect(await reader.evaluate((element) => getComputedStyle(element).colorScheme)).toBe("light");
  await page.setViewportSize({ width: 390, height: 844 });
  await page.locator(".reader-viewport").evaluate((element) => { element.scrollTop = 0; });
  await expect(page.getByRole("heading", { name: "The reading room", exact: true })).toBeVisible();
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(390);
  await page.screenshot({ path: info.outputPath("document-mobile-light.png") });
});

test("separates pending body content from an empty conversation", async ({ page }) => {
  await page.getByRole("button", { name: "Content pending", exact: true }).click();
  await settled(page);
  await expect(page.getByText("This document’s content has not arrived on this device yet.")).toBeVisible();
  await expect(page.getByText("This content is empty.")).toHaveCount(0);
  await page.getByRole("button", { name: "Empty", exact: true }).click();
  await settled(page);
  await expect(page.getByText("No messages yet.")).toBeVisible();
});
