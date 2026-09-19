import { describe, expect, it } from "vitest";
import { RendererStore } from "../src/bridge.ts";
import { FixtureSender } from "../fixture/sender.ts";
import { conversation, largeDocument } from "../fixture/data.ts";
import type { Ack } from "../src/protocol.ts";

const settle = () => new Promise<void>((resolve) => setTimeout(resolve, 0));

describe("executable Swift sender contract reference", () => {
  it("keeps one unacknowledged frame and coalesces updates to the newest snapshot", async () => {
    let paused = true;
    let held: Ack | null = null;
    const received: string[] = [];
    const sender = new FixtureSender((json) => {
      received.push(JSON.parse(json).kind as string);
      store.receive(json);
      const frame = store.getSnapshot().frame;
      if (frame) store.didCommit(frame);
    });
    const store = new RendererStore("view", (event) => {
      if (event.kind !== "ack") return;
      if (paused) held = event;
      else sender.acknowledge(event);
    });
    sender.publish(conversation());
    sender.bind(store.session);
    await settle();
    for (let i = 0; i < 100; i += 1) sender.publish({ ...conversation(), title: `Revision ${i}` });
    await settle();
    expect(received).toEqual(["begin"]);
    expect(sender.diagnostics()).toMatchObject({ unacknowledged: 1, dirty: true, coalesced: 100 });
    paused = false;
    sender.acknowledge(held!);
    await settle();
    expect(store.getSnapshot().frame?.view.title).toBe("Revision 99");
    expect(received.filter((kind) => kind === "begin")).toHaveLength(2);
    expect(sender.diagnostics().unacknowledged).toBe(0);
    expect(sender.diagnostics().pendingBytes).toBe(0);
  });

  it("rebuilds a WebView with a fresh session and sends the full latest large document", async () => {
    const view = largeDocument();
    let target: RendererStore;
    const sender = new FixtureSender((json) => {
      target.receive(json);
      if (target.getSnapshot().frame) target.didCommit(target.getSnapshot().frame!);
    });
    const makeStore = (session: string) => new RendererStore(session, (event) => { if (event.kind === "ack") sender.acknowledge(event); });
    target = makeStore("first");
    sender.publish(view);
    sender.bind("first");
    await settle();
    expect(target.getSnapshot().frame?.view).toEqual(view);
    target.close();
    target = makeStore("rebuilt");
    sender.bind("rebuilt");
    await settle();
    expect(target.getSnapshot().frame?.session).toBe("rebuilt");
    expect(target.getSnapshot().frame?.view).toEqual(view);
    expect(sender.diagnostics().unacknowledged).toBe(0);
  });
});
