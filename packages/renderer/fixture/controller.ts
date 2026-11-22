import { uuidv7 } from "../src/uuid.ts";
import { RendererStore } from "../src/bridge.ts";
import { applyPatch } from "../src/patch.ts";
import { PROTOCOL, utf8Bytes, type Ack, type Appearance, type DisplayAction, type DisplayView, type PatchOperation, type RendererEvent } from "../src/protocol.ts";
import { APPEARANCE, history, scenarioView, type Scenario } from "./data.ts";
import { FixtureSender } from "./sender.ts";

export class FixtureController {
  private listeners = new Set<() => void>();
  private view: DisplayView = scenarioView("conversation");
  private scenario: Scenario = "conversation";
  private appearance: Appearance = APPEARANCE;
  private hold = false;
  private held: Ack | null = null;
  private lastAction: DisplayAction | null = null;
  private recoveries = 0;
  private store = this.makeStore();
  readonly sender = new FixtureSender((json) => { this.store.receive(json); }, () => this.changed());
  private snapshot = this.readState();

  constructor() { this.sender.publish(this.view); }

  private makeStore() { return new RendererStore(uuidv7(), (event) => this.onEvent(event)); }
  private readState() {
    return { store: this.store, scenario: this.scenario, appearance: this.appearance, hold: this.hold, lastAction: this.lastAction,
      recoveries: this.recoveries, sender: this.sender.diagnostics(), receiver: this.store.diagnostics() };
  }
  private changed = () => {
    this.snapshot = this.readState();
    this.listeners.forEach((listener) => listener());
  };
  getSnapshot = () => this.snapshot;
  subscribe = (listener: () => void): (() => void) => { this.listeners.add(listener); return () => { this.listeners.delete(listener); }; };

  private onEvent(event: RendererEvent): void {
    if (event.session !== this.store.session) return;
    switch (event.kind) {
      case "ready": this.sender.bind(event.session); break;
      case "ack":
        if (this.hold) this.held = event;
        else this.sender.acknowledge(event);
        break;
      case "requestSnapshot":
        // One automatic recovery attempt per scenario, so a broken renderer cannot loop.
        if (this.recoveries === 0) { this.recoveries += 1; this.sender.resync(); }
        break;
      case "action":
        this.lastAction = event.action;
        if (event.action.kind === "window" && this.scenario === "history") {
          const start = event.action.direction === "latest" ? 9_936 : Number(event.action.cursor);
          this.publish({ ...history(start, event.action.direction === "latest" ? 64 : 128), appearance: this.appearance });
        }
        break;
    }
    this.changed();
  }

  private publish(view: DisplayView, operations?: readonly PatchOperation[]): void {
    this.view = view;
    this.sender.publish(view, operations);
    this.changed();
  }

  select = (scenario: Scenario): void => {
    this.scenario = scenario;
    this.recoveries = 0;
    this.lastAction = null;
    this.publish({ ...scenarioView(scenario), appearance: this.appearance });
  };

  setAppearance = (change: Partial<Appearance>): void => {
    this.appearance = { ...this.appearance, ...change };
    this.publish({ ...this.view, appearance: this.appearance }, [{ kind: "appearance", appearance: this.appearance }]);
  };

  append = (text = "\n\nA new thought, without losing your place. 新的内容。🌿"): void => {
    const view = this.view;
    const turn = view.kind === "conversation" ? view.turns.at(-1) : null;
    const body = view.kind === "document" ? view.body : turn?.body;
    const block = body?.state === "ready" ? body.blocks.at(-1) : null;
    if (!block) return;
    const operation: PatchOperation = { kind: "appendText", turnId: turn?.id ?? null, blockId: block.id, expectedBytes: utf8Bytes(block.text), text };
    const candidate = applyPatch(view, { protocol: PROTOCOL, session: "fixture", generation: 1, sequence: 2, kind: "patch", baseSequence: 1, operations: [operation] });
    this.publish(candidate, [operation]);
  };

  burst = (): void => { for (let i = 0; i < 100; i += 1) this.append(` · ${i + 1}`); };

  holdAcknowledgements = (hold: boolean): void => {
    this.hold = hold;
    if (!hold && this.held) {
      const ack = this.held;
      this.held = null;
      this.sender.acknowledge(ack);
    }
    this.changed();
  };

  rebuild = (): void => {
    this.store.close();
    this.held = null;
    this.hold = false;
    this.recoveries = 0;
    this.store = this.makeStore();
    this.changed();
  };

  recover = (): void => { this.held = null; this.hold = false; this.sender.resync(); this.changed(); };
  inject = (json: string) => this.store.receive(json);
  close = (): void => { this.sender.close(); this.store.close(); this.listeners.clear(); };
}
