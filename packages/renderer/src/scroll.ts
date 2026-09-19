import { useLayoutEffect, useRef, useState } from "react";
import type { RenderFrame, RendererStore } from "./bridge.ts";

interface Anchor { id: string; top: number }
interface SelectionPoint { anchor: string; start: number; end: number }
interface Checkpoint { identity: string; bottom: boolean; scrollTop: number; anchors: Anchor[]; selection: SelectionPoint | null }

function identity(frame: RenderFrame | null): string { return frame ? JSON.stringify([frame.view.kind, frame.view.id]) : ""; }
function atNewest(frame: RenderFrame | null): boolean { return frame?.view.kind === "conversation" && frame.view.window.after === null; }

function selectionWithin(viewport: HTMLElement): SelectionPoint | null {
  const selection = window.getSelection();
  if (!selection || selection.isCollapsed || selection.rangeCount !== 1) return null;
  const range = selection.getRangeAt(0);
  const element = range.startContainer.parentElement?.closest<HTMLElement>("[data-scroll-anchor]");
  if (!element || !viewport.contains(element) || !element.contains(range.endContainer)) return null;
  const prefix = range.cloneRange();
  prefix.selectNodeContents(element);
  prefix.setEnd(range.startContainer, range.startOffset);
  const start = prefix.toString().length;
  return { anchor: element.dataset.scrollAnchor!, start, end: start + range.toString().length };
}

function restoreSelection(viewport: HTMLElement, selected: SelectionPoint | null): void {
  if (!selected) return;
  const element = Array.from(viewport.querySelectorAll<HTMLElement>("[data-scroll-anchor]"))
    .find((item) => item.dataset.scrollAnchor === selected.anchor);
  if (!element) return;
  const walker = document.createTreeWalker(element, NodeFilter.SHOW_TEXT);
  let node: Node | null;
  let consumed = 0;
  let start: { node: Node; offset: number } | null = null;
  while ((node = walker.nextNode())) {
    const length = node.textContent?.length ?? 0;
    if (!start && consumed + length >= selected.start) start = { node, offset: selected.start - consumed };
    if (start && consumed + length >= selected.end) {
      const range = document.createRange();
      range.setStart(start.node, start.offset);
      range.setEnd(node, selected.end - consumed);
      const selection = window.getSelection();
      selection?.removeAllRanges();
      selection?.addRange(range);
      return;
    }
    consumed += length;
  }
}

export function useScrollRetention(store: RendererStore, frame: RenderFrame | null) {
  const viewportRef = useRef<HTMLDivElement>(null);
  const contentRef = useRef<HTMLDivElement>(null);
  const frameRef = useRef(frame);
  const checkpoint = useRef<Checkpoint | null>(null);
  const [following, setFollowing] = useState(true);

  const capture = () => {
    const viewport = viewportRef.current;
    if (!viewport) return;
    const bounds = viewport.getBoundingClientRect();
    const anchors = Array.from(viewport.querySelectorAll<HTMLElement>("[data-scroll-anchor]"))
      .filter((item) => item.getBoundingClientRect().bottom > bounds.top && item.getBoundingClientRect().top < bounds.bottom)
      .slice(0, 8).map((item) => ({ id: item.dataset.scrollAnchor!, top: item.getBoundingClientRect().top - bounds.top }));
    const bottom = atNewest(frameRef.current) && viewport.scrollHeight - viewport.clientHeight - viewport.scrollTop < 48;
    checkpoint.current = { identity: identity(frameRef.current), bottom, scrollTop: viewport.scrollTop, anchors, selection: selectionWithin(viewport) };
    setFollowing(bottom);
  };

  const restore = () => {
    const viewport = viewportRef.current;
    if (!viewport) return;
    const saved = checkpoint.current;
    if (!saved || saved.identity !== identity(frameRef.current)) {
      viewport.scrollTop = atNewest(frameRef.current) ? viewport.scrollHeight : 0;
    } else if (saved.bottom && atNewest(frameRef.current)) {
      viewport.scrollTop = viewport.scrollHeight;
    } else {
      const elements = Array.from(viewport.querySelectorAll<HTMLElement>("[data-scroll-anchor]"));
      const anchor = saved.anchors.map((item) => ({ saved: item, node: elements.find((element) => element.dataset.scrollAnchor === item.id) }))
        .find((item) => item.node);
      if (anchor?.node) viewport.scrollTop += anchor.node.getBoundingClientRect().top - viewport.getBoundingClientRect().top - anchor.saved.top;
      else viewport.scrollTop = saved.scrollTop;
    }
    restoreSelection(viewport, saved?.identity === identity(frameRef.current) ? saved.selection : null);
    capture();
  };

  useLayoutEffect(() => store.beforeUpdate(capture), [store]);
  useLayoutEffect(() => {
    frameRef.current = frame;
    restore();
    if (frame) store.didCommit(frame);
  }, [store, frame]);

  useLayoutEffect(() => {
    const viewport = viewportRef.current;
    const content = contentRef.current;
    if (!viewport || !content) return;
    viewport.addEventListener("scroll", capture, { passive: true });
    const observer = new ResizeObserver(() => restore());
    observer.observe(viewport);
    observer.observe(content);
    return () => { viewport.removeEventListener("scroll", capture); observer.disconnect(); };
  }, [store]);

  return {
    viewportRef, contentRef, following,
    scrollToLatest: () => {
      if (viewportRef.current) viewportRef.current.scrollTop = viewportRef.current.scrollHeight;
      capture();
    },
  };
}
