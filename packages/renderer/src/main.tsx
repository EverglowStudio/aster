import { uuidv7 } from "./uuid.ts";
import { createRoot } from "react-dom/client";
import { RendererStore, type ReceiveResult } from "./bridge.ts";
import { Renderer } from "./Renderer.tsx";
import { PROTOCOL, type RendererEvent } from "./protocol.ts";
import "./styles.css";

declare global {
  interface Window {
    AsterRenderer?: Readonly<{ protocol: typeof PROTOCOL; session: string; receive: (input: unknown) => ReceiveResult; ready: () => void }>;
    webkit?: { messageHandlers?: { asterRenderer?: { postMessage: (message: RendererEvent) => void } } };
  }
}

const store = new RendererStore(uuidv7(), (event) => {
  const handler = window.webkit?.messageHandlers?.asterRenderer;
  if (!handler) throw new Error("Native display bridge unavailable");
  handler.postMessage(event);
});
Object.defineProperty(window, "AsterRenderer", { value: Object.freeze({ protocol: PROTOCOL, session: store.session, receive: store.receive, ready: () => store.announceReady() }), configurable: false });
const root = createRoot(document.getElementById("root")!);
root.render(<Renderer store={store} />);
window.addEventListener("pagehide", () => { root.unmount(); store.close(); }, { once: true });
