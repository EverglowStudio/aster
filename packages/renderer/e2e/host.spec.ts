import { readFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import { expect, test } from "playwright/test";
import { conversation } from "../fixture/data.ts";
import { PROTOCOL, type RendererEvent } from "../src/protocol.ts";
import { Transfer } from "../src/transfer.ts";

declare global {
  interface Window { nativeEvents?: RendererEvent[] }
}

test("the bundled WKWebView resource runs from file URLs without the fixture or a network service", async ({ page }) => {
  const html = await readFile(fileURLToPath(new URL("../dist/index.html", import.meta.url)), "utf8");
  const javascript = await readFile(fileURLToPath(new URL("../dist/renderer.js", import.meta.url)), "utf8");
  expect(html).not.toContain('type="module"');
  expect(html).toContain("connect-src 'none'");
  expect(javascript).not.toContain("AsterFixture");
  const externalRequests: string[] = [];
  const errors: string[] = [];
  page.on("request", (request) => { if (/^https?:/.test(request.url())) externalRequests.push(request.url()); });
  page.on("pageerror", (error) => errors.push(error.message));
  await page.addInitScript(() => {
    const nativeEvents: RendererEvent[] = [];
    window.nativeEvents = nativeEvents;
    Object.defineProperty(window, "webkit", { value: { messageHandlers: { asterRenderer: { postMessage: (event: RendererEvent) => { nativeEvents.push(event); } } } } });
  });
  await page.goto(new URL("../dist/index.html", import.meta.url).href);
  await expect.poll(() => page.evaluate(() => window.AsterRenderer?.session)).toBeTruthy();
  const session = await page.evaluate(() => window.AsterRenderer!.session);
  expect(session).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
  const view = conversation();
  const transfer = new Transfer({ protocol: PROTOCOL, session, generation: 1, sequence: 1, kind: "snapshot", view });
  for (let ordinal = 0; ordinal <= transfer.chunkCount + 1; ordinal += 1) {
    const frame = transfer.frame(ordinal);
    expect(await page.evaluate((payload) => window.AsterRenderer!.receive(payload), JSON.stringify(frame))).toBe("accepted");
    await expect.poll(() => page.evaluate(() => window.nativeEvents?.filter((event) => event.kind === "ack").length ?? 0)).toBe(ordinal + 1);
  }
  await expect(page.locator("[data-turn-id]")).toHaveCount(view.turns.length);
  await expect(page.locator(".view-heading h1")).toHaveText(view.title);
  expect(externalRequests).toEqual([]);
  expect(errors).toEqual([]);
  expect(await page.evaluate(() => "AsterFixture" in window)).toBe(false);
  await page.reload();
  await expect.poll(() => page.evaluate(() => window.AsterRenderer?.session)).toBeTruthy();
  await expect.poll(() => page.evaluate(() => window.AsterRenderer?.session)).not.toBe(session);
  expect(await page.evaluate((payload) => window.AsterRenderer!.receive(payload), JSON.stringify(transfer.frame(0)))).toBe("stale");
  await expect(page.locator("[data-turn-id]")).toHaveCount(0);
});
