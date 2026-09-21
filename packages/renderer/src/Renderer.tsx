import { Component, memo, useCallback, useEffect, useSyncExternalStore, type CSSProperties, type ReactNode } from "react";
import { RendererStore, type RenderFrame } from "./bridge.ts";
import { CodeBlock, SafeMarkdown } from "./Markdown.tsx";
import type { Block, Body, ConversationView, DisplayAction, Turn } from "./protocol.ts";
import { useScrollRetention } from "./scroll.ts";

const STATE_LABELS = { pending: "Body pending", streaming: "Writing", complete: "Complete", interrupted: "Stopped", error: "Needs attention" };

function AsterMark() {
  return <svg viewBox="0 0 24 24" fill="none" aria-hidden="true"><path d="M12 2v20M3.34 7l17.32 10M3.34 17 20.66 7" stroke="currentColor" strokeWidth="2" strokeLinecap="round" /></svg>;
}

const ContentBlock = memo(function ContentBlock({ block, sourceId, onAction }: { block: Block; sourceId: string; onAction: (action: DisplayAction) => void }) {
  const actions = { sourceId, blockId: block.id, onAction };
  return (
    <div className="content-block" data-block-id={block.id} data-scroll-anchor={JSON.stringify([sourceId, block.id])}>
      {block.kind === "markdown" ? <SafeMarkdown text={block.text} {...actions} />
        : block.kind === "code" ? <CodeBlock text={block.text} language={block.language} {...actions} />
        : block.kind === "tool" ? (
          <details className="tool-block">
            <summary>
              <span className={`state-dot ${block.state}`} aria-hidden="true" />
              <span className="min-w-0 flex-1 truncate">{block.title}</span>
              <span className="tool-state">{block.state === "running" ? "Running" : block.state === "error" ? "Failed" : block.state === "interrupted" ? "Stopped" : "Done"}</span>
              <span className="tool-chevron" aria-hidden="true">›</span>
            </summary>
            <pre tabIndex={0}>{block.text || "No output."}</pre>
          </details>
        ) : <p className="plain-text">{block.text}</p>}
    </div>
  );
});

function BodyContent({ body, sourceId, onAction }: { body: Body; sourceId: string; onAction: (action: DisplayAction) => void }) {
  if (body.state !== "ready") return (
    <div className="body-status" role="status" data-scroll-anchor={JSON.stringify([sourceId, "availability"])}>
      <span className={`state-dot ${body.state}`} aria-hidden="true" />
      <p>{body.message || (body.state === "pending" ? "Waiting for content…" : "Content is not available on this device.")}</p>
    </div>
  );
  if (body.blocks.length === 0) return <p className="empty-body">This content is empty.</p>;
  return <>{body.blocks.map((block) => <ContentBlock key={block.id} block={block} sourceId={sourceId} onAction={onAction} />)}</>;
}

const TurnContent = memo(function TurnContent({ turn, onAction }: { turn: Turn; onAction: (action: DisplayAction) => void }) {
  return (
    <article className={`turn turn-${turn.role}`} data-turn-id={turn.id} aria-label={`${turn.label} · ${STATE_LABELS[turn.state]}`}>
      <header className="turn-header" data-scroll-anchor={JSON.stringify([turn.id, "heading"])}>
        <span className="turn-avatar" aria-hidden="true">{turn.role === "assistant" ? <AsterMark /> : turn.role === "user" ? "Y" : "·"}</span>
        <span className="font-semibold">{turn.label}</span>
        {turn.timestamp ? <span className="turn-time">{turn.timestamp}</span> : null}
        {turn.state !== "complete" ? <span className={`turn-state ${turn.state}`}><span className={`state-dot ${turn.state}`} />{STATE_LABELS[turn.state]}</span> : null}
      </header>
      <div className="turn-body"><BodyContent body={turn.body} sourceId={turn.id} onAction={onAction} /></div>
    </article>
  );
});

function WindowButton({ view, direction, onAction }: { view: ConversationView; direction: "before" | "after"; onAction: (action: DisplayAction) => void }) {
  const cursor = view.window[direction];
  return cursor === null ? null : <button className="window-button" type="button" onClick={() => onAction({ kind: "window", sourceId: view.id, direction, cursor })}>
    {direction === "before" ? "↑ Earlier messages" : "↓ Later messages"}
  </button>;
}

class ContentBoundary extends Component<{ frame: RenderFrame | null; store: RendererStore; children: ReactNode }, { failed: boolean }> {
  state = { failed: false };
  static getDerivedStateFromError() { return { failed: true }; }
  componentDidCatch() { this.props.store.renderFailed(); }
  componentDidUpdate(previous: Readonly<{ frame: RenderFrame | null }>) {
    if (this.state.failed && previous.frame !== this.props.frame) this.setState({ failed: false });
  }
  render() { return this.state.failed ? <p role="alert" className="empty-state">This view could not be displayed. Waiting for the host to reload it.</p> : this.props.children; }
}

export function Renderer({ store }: { store: RendererStore }) {
  const state = useSyncExternalStore(store.subscribe, store.getSnapshot, store.getSnapshot);
  const { frame } = state;
  const view = frame?.view;
  const { viewportRef, contentRef, following, scrollToLatest } = useScrollRetention(store, frame);
  const onAction = useCallback((action: DisplayAction) => store.action(action), [store]);
  useEffect(() => { store.announceReady(); }, [store]);
  const style = { "--text-scale": view?.appearance.scale ?? 1 } as CSSProperties;

  return (
    <section className="aster-renderer" data-theme={view?.appearance.theme ?? "system"} data-font={view?.appearance.font ?? "system"} style={style}
      data-generation={frame?.generation ?? 0} data-sequence={frame?.sequence ?? 0} aria-label="Aster content">
      {state.error ? <div className="bridge-notice" role="status">{state.error === "host-unavailable" ? "Waiting for the native host." : "This view needs to reconnect. Keeping the last available content."}</div> : null}
      <div className="reader-viewport" ref={viewportRef} tabIndex={0} aria-label={view?.kind === "document" ? "Document content" : "Messages"}>
        <div className="reader-content" ref={contentRef}>
          <ContentBoundary frame={frame} store={store}>
            {!view ? <div className="empty-state"><span className="empty-mark"><AsterMark /></span><h1>Ready when you are.</h1><p>Your content will appear here.</p></div> : (
              <>
                <header className={`view-heading ${view.kind === "document" ? "document-heading" : ""}`}>
                  <p className="eyebrow">{view.kind === "document" ? "Document" : "Conversation"}</p>
                  <h1>{view.title}</h1>
                  {view.subtitle ? <p className="view-subtitle">{view.subtitle}</p> : null}
                </header>
                {view.kind === "document" ? <article className="document-body" aria-label={view.title}><BodyContent body={view.body} sourceId={view.id} onAction={onAction} /></article> : (
                  <>
                    <WindowButton view={view} direction="before" onAction={onAction} />
                    {view.turns.length ? <div className="turn-list">{view.turns.map((turn) => <TurnContent key={turn.id} turn={turn} onAction={onAction} />)}</div>
                      : <p className="empty-state">No messages yet.</p>}
                    <WindowButton view={view} direction="after" onAction={onAction} />
                    {view.turns.length ? <p className="window-caption">{view.window.total === null
                      ? `${view.turns.length} messages in this window · use native controls for more`
                      : `${view.window.start + 1}–${view.window.start + view.turns.length} of ${view.window.total} messages`}</p> : null}
                  </>
                )}
              </>
            )}
          </ContentBoundary>
        </div>
      </div>
      {view?.kind === "conversation" && !following ? <button className="latest-button" type="button" onClick={() => {
        if (view.window.after !== null) onAction({ kind: "window", sourceId: view.id, direction: "latest", cursor: null });
        else scrollToLatest();
      }}><span aria-hidden="true">↓</span> Latest messages</button> : null}
    </section>
  );
}
