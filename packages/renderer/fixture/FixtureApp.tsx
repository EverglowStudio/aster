import { useSyncExternalStore } from "react";
import { Renderer } from "../src/Renderer.tsx";
import type { FixtureController } from "./controller.ts";
import type { Scenario } from "./data.ts";

const SCENARIOS: { value: Scenario; label: string }[] = [
  { value: "conversation", label: "Conversation" }, { value: "document", label: "Document" },
  { value: "history", label: "10,000 turns" }, { value: "large", label: "Large document" },
  { value: "unsafe", label: "Untrusted Markdown" }, { value: "pending", label: "Content pending" }, { value: "empty", label: "Empty" },
];

export function FixtureApp({ controller }: { controller: FixtureController }) {
  const state = useSyncExternalStore(controller.subscribe, controller.getSnapshot, controller.getSnapshot);
  const action = state.lastAction;
  return (
    <main className="fixture-shell">
      <header className="fixture-header">
        <div className="fixture-brand"><span className="fixture-mark">✳</span><span>Aster <span className="fixture-tag">Renderer lab</span></span></div>
        <p>Display fixture · No Rust, Agent, or sync connection</p>
      </header>
      <div className="fixture-workspace">
        <aside className="fixture-sidebar" aria-label="Fixture controls">
          <p className="fixture-label">Scenes</p>
          <nav aria-label="Fixture scenes">{SCENARIOS.map(({ value, label }) => <button type="button" key={value} aria-pressed={state.scenario === value}
            onClick={() => controller.select(value)}>{label}<span aria-hidden="true">{state.scenario === value ? "•" : ""}</span></button>)}</nav>
          <div className="fixture-section">
            <p className="fixture-label">Reading</p>
            <div className="fixture-segment" aria-label="Theme">{(["light", "dark", "system"] as const).map((theme) => <button type="button" key={theme}
              aria-label={`${theme} theme`} aria-pressed={state.appearance.theme === theme} onClick={() => controller.setAppearance({ theme })}>{theme}</button>)}</div>
            <div className="fixture-row"><button type="button" aria-pressed={state.appearance.font === "serif"} onClick={() => controller.setAppearance({ font: state.appearance.font === "serif" ? "system" : "serif" })}>Serif font</button>
              <span className="fixture-scale"><button type="button" aria-label="Smaller text" disabled={state.appearance.scale <= .85} onClick={() => controller.setAppearance({ scale: Math.max(.85, +(state.appearance.scale - .15).toFixed(2)) })}>A−</button>
                <button type="button" aria-label="Larger text" disabled={state.appearance.scale >= 2} onClick={() => controller.setAppearance({ scale: Math.min(2, +(state.appearance.scale + .15).toFixed(2)) })}>A+</button></span></div>
          </div>
          <div className="fixture-section">
            <p className="fixture-label">Bridge</p>
            <div className="fixture-buttons">
              <button type="button" onClick={() => controller.append()}>Append text <span aria-hidden="true">↗</span></button>
              <button type="button" onClick={controller.burst}>Burst 100 updates <span aria-hidden="true">↗</span></button>
              <button type="button" aria-pressed={state.hold} onClick={() => controller.holdAcknowledgements(!state.hold)}>{state.hold ? "Resume ACKs" : "Pause ACKs"}<span aria-hidden="true">Ⅱ</span></button>
              <button type="button" onClick={controller.recover}>Recover transfer <span aria-hidden="true">↻</span></button>
              <button type="button" onClick={controller.rebuild}>Rebuild WebView <span aria-hidden="true">↻</span></button>
            </div>
          </div>
          <dl className="fixture-diagnostics" aria-label="Bridge diagnostics">
            <div><dt>Unacknowledged</dt><dd data-testid="unacknowledged">{state.sender.unacknowledged}</dd></div>
            <div><dt>Coalesced updates</dt><dd data-testid="coalesced">{state.sender.coalesced}</dd></div>
            <div><dt>Transfer</dt><dd>{state.sender.generation}.{state.sender.sequence}</dd></div>
            <div><dt>Assembling</dt><dd>{(state.receiver.assemblingBytes / 1024).toFixed(0)} KiB</dd></div>
          </dl>
          <p className="fixture-footnote">ACK confirms a DOM commit.<br />Screenshots verify visible output.</p>
        </aside>
        <div className="fixture-stage">
          <div className="fixture-frame"><Renderer key={state.store.session} store={state.store} /></div>
          <footer className="fixture-status" aria-live="polite">
            <span className="fixture-status-dot" />
            <span>{action ? action.kind === "copyCode" ? `Host copy request · ${new TextEncoder().encode(action.text).length} bytes`
              : action.kind === "openLink" ? `Host link request · ${action.href}` : `Host window request · ${action.direction}`
              : "Display actions are forwarded to the host. Input stays native."}</span>
          </footer>
        </div>
      </div>
    </main>
  );
}
