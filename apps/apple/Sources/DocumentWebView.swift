import AsterFfiApple
import SwiftUI
import WebKit

struct DocumentDisplay {
    let state: DocumentState
    let markdown: Bool
    let subtitle: String?
    let theme: String
    let scale: Double

    struct Fingerprint: Equatable {
        let identity: DocumentIdentity
        let metadata: DocumentMetadata?
        let availability: DocumentBodyAvailability?
        let bodyVersion: [DocumentPeerVersion]?
        let hasText: Bool
        let markdown: Bool
        let subtitle: String?
        let theme: String
        let scale: Double
    }

    var fingerprint: Fingerprint {
        // Health heartbeats advance the session sequence without changing display content.
        Fingerprint(identity: state.identity, metadata: state.metadata,
            availability: state.body?.availability, bodyVersion: state.body?.version,
            hasText: state.body?.text != nil, markdown: markdown, subtitle: subtitle,
            theme: theme, scale: scale)
    }

    var view: [String: Any] {
        let body: [String: Any]
        if state.metadata?.alive == false {
            body = ["state": "unavailable", "message": "This document is no longer available."]
        } else if let value = state.body, value.availability == .ready, let text = value.text {
            body = ["state": "ready", "blocks": [["id": "body", "kind": markdown ? "markdown" : "text", "text": text]]]
        } else {
            body = ["state": "pending", "message": "The document body has not arrived on this device yet."]
        }
        return ["kind": "document", "id": state.identity.itemId,
                "title": state.metadata?.title ?? "Document", "subtitle": subtitle.map { $0 as Any } ?? NSNull(),
                "appearance": ["theme": theme, "font": "system", "scale": scale], "body": body]
    }
}

/// The local page receives data arguments, never executable document strings.
struct DocumentWebView: UIViewRepresentable {
    let display: DocumentDisplay
    let onLink: (String) -> Void
    let onError: (String?) -> Void

    func makeCoordinator() -> Coordinator { Coordinator(onLink: onLink, onError: onError) }

    func makeUIView(context: Context) -> WKWebView {
        let configuration = WKWebViewConfiguration()
        configuration.websiteDataStore = .nonPersistent()
        configuration.preferences.javaScriptCanOpenWindowsAutomatically = false
        configuration.userContentController.add(context.coordinator, name: "asterRenderer")
        #if targetEnvironment(macCatalyst)
        let webView = DocumentKeyboardWebView(frame: .zero, configuration: configuration)
        webView.documentID = display.state.identity.itemId
        webView.onKeyboardScrollFailure = { [weak coordinator = context.coordinator] in
            coordinator?.onError("The document could not scroll to its boundary. Reload the reader.")
        }
        #else
        let webView = WKWebView(frame: .zero, configuration: configuration)
        #endif
        webView.navigationDelegate = context.coordinator
        webView.isOpaque = false
        webView.backgroundColor = .clear
        context.coordinator.attach(webView)
        context.coordinator.publish(display)
        return webView
    }

    func updateUIView(_ webView: WKWebView, context: Context) {
        #if targetEnvironment(macCatalyst)
        (webView as? DocumentKeyboardWebView)?.documentID = display.state.identity.itemId
        #endif
        context.coordinator.onLink = onLink
        context.coordinator.onError = onError
        context.coordinator.publish(display)
    }

    static func dismantleUIView(_ webView: WKWebView, coordinator: Coordinator) {
        #if targetEnvironment(macCatalyst)
        (webView as? DocumentKeyboardWebView)?.deactivateDocumentKeys()
        #endif
        coordinator.close()
    }

    @MainActor
    final class Coordinator: NSObject, WKScriptMessageHandler, WKNavigationDelegate {
        var onLink: (String) -> Void
        var onError: (String?) -> Void
        private weak var webView: WKWebView?
        private var page: URL?
        private var session = ""
        private var generation = 1
        private var sequence = 0
        private var current: [String: Any]?
        private var fingerprint: DocumentDisplay.Fingerprint?
        private var conversationFingerprint: ConversationDisplay.Fingerprint?
        private var pendingSources: Set<String> = []
        private var pending: RendererTransfer?
        private var ordinal = 0
        private var dirty = false
        private var committed: (session: String, generation: Int, sequence: Int, sources: Set<String>)?
        private var timeout: Task<Void, Never>?
        private var retryCount = 0
        private var recoveries = 0
        private var delivery = makeUUIDv7()

        init(onLink: @escaping (String) -> Void, onError: @escaping (String?) -> Void) {
            self.onLink = onLink
            self.onError = onError
        }

        func attach(_ webView: WKWebView) {
            self.webView = webView
            guard let page = Bundle.main.url(forResource: "index", withExtension: "html", subdirectory: "Renderer")
            else { fail(.unavailable); return }
            self.page = page.standardizedFileURL
            webView.loadFileURL(page, allowingReadAccessTo: page.deletingLastPathComponent())
        }

        func publish(_ display: DocumentDisplay) {
            guard fingerprint != display.fingerprint else { return }
            do {
                // Bound the newest coalesced window even while another transfer awaits ACK.
                _ = try RendererTransfer(view: display.view, session: session.isEmpty ? "unbound" : session,
                                         generation: generation, sequence: sequence + 1)
                let scopeChanged = current?["id"] as? String != display.state.identity.itemId
                current = display.view
                fingerprint = display.fingerprint
                if scopeChanged { resync() }
                else if pending != nil { dirty = true }
                else { start() }
            } catch { fail(.tooLarge) }
        }

        private func start() {
            guard !session.isEmpty, let current, webView != nil else { return }
            do {
                sequence += 1
                pending = try RendererTransfer(view: current, session: session, generation: generation, sequence: sequence)
                pendingSources = Set((current["turns"] as? [[String: Any]])?.compactMap { $0["id"] as? String }
                    ?? [current["id"] as? String ?? ""])
                ordinal = 0
                dirty = false
                retryCount = 0
                send()
            } catch { fail(.tooLarge) }
        }

        func publish(_ display: ConversationDisplay) {
            guard conversationFingerprint != display.fingerprint else { return }
            do {
                let value = display.view
                _ = try RendererTransfer(view: value, session: session.isEmpty ? "unbound" : session,
                                         generation: generation, sequence: sequence + 1)
                let scopeChanged = current?["id"] as? String != display.conversation.itemId
                current = value
                conversationFingerprint = display.fingerprint
                if scopeChanged { resync() }
                else if pending != nil { dirty = true }
                else { start() }
            } catch { fail(.tooLarge) }
        }

        private func send() {
            guard let webView, let pending else { return }
            timeout?.cancel()
            let deliveryID = makeUUIDv7()
            delivery = deliveryID
            do {
                let frame = try pending.frame(ordinal)
                webView.callAsyncJavaScript("return window.AsterRenderer.receive(frame)",
                    arguments: ["frame": frame], in: nil, in: .page, completionHandler: { [weak self] result in
                    guard let self, self.delivery == deliveryID else { return }
                    if case .failure = result { self.fail(.unavailable) }
                })
                timeout = Task { [weak self] in
                    do { try await Task.sleep(for: .seconds(5)) } catch { return }
                    guard let self, self.delivery == deliveryID, self.pending != nil else { return }
                    if self.retryCount < 1 { self.retryCount += 1; self.send() }
                    else if self.recoveries < 1 { self.recoveries += 1; self.resync() }
                    else { self.fail(.timedOut) }
                }
            } catch { fail(.invalidFrame) }
        }

        private func resync() {
            timeout?.cancel()
            delivery = makeUUIDv7()
            generation += 1
            sequence = 0
            pending = nil
            committed = nil
            dirty = false
            start()
        }

        private func fail(_ error: RendererFailure) {
            timeout?.cancel()
            delivery = makeUUIDv7()
            pending = nil
            committed = nil
            session = ""
            let message = error.localizedDescription
            Task { [weak self] in
                guard let self, self.webView != nil else { return }
                self.onError(message)
            }
        }

        func userContentController(_ userContentController: WKUserContentController, didReceive message: WKScriptMessage) {
            guard message.webView === webView, message.frameInfo.isMainFrame,
                  message.frameInfo.request.url?.standardizedFileURL == page,
                  let event = message.body as? [String: Any], event["protocol"] as? Int == 1,
                  let kind = event["kind"] as? String else { return }
            if kind == "ready" {
                guard let value = event["session"] as? String, UUID(uuidString: value) != nil else { return }
                if session != value {
                    session = value
                    recoveries = 0
                    resync()
                } else if pending != nil { send() }
                return
            }
            guard event["session"] as? String == session else { return }
            if kind == "ack", let pending, pending.acknowledges(event, ordinal: ordinal) {
                timeout?.cancel()
                delivery = makeUUIDv7()
                if ordinal == pending.chunkCount + 1 {
                    // ACK proves React commit, not that a screen frame has been painted.
                    committed = (session, generation, sequence, pendingSources)
                    self.pending = nil
                    recoveries = 0
                    onError(nil)
                    if dirty { start() }
                } else { ordinal += 1; retryCount = 0; send() }
            } else if kind == "requestSnapshot", event["generation"] as? Int == generation,
                      let rejectedSequence = event["sequence"] as? Int,
                      rejectedSequence >= 0, rejectedSequence <= sequence {
                if recoveries < 1 { recoveries += 1; resync() }
                else { fail(.invalidFrame) }
            } else if kind == "action", pending == nil, let committed,
                      event["generation"] as? Int == committed.generation,
                      event["sequence"] as? Int == committed.sequence,
                      let action = event["action"] as? [String: Any],
                      let source = action["sourceId"] as? String, committed.sources.contains(source) {
                if action["kind"] as? String == "copyCode",
                   let block = action["blockId"] as? String, block.utf8.count <= 256,
                   let text = action["text"] as? String, text.utf8.count <= RendererTransfer.payloadLimit {
                    UIPasteboard.general.string = text
                } else if action["kind"] as? String == "openLink", let href = action["href"] as? String,
                          href.utf8.count <= 4096 { onLink(href) }
            }
        }

        func webView(_ webView: WKWebView, decidePolicyFor navigationAction: WKNavigationAction,
                     decisionHandler: @escaping (WKNavigationActionPolicy) -> Void) {
            let allowed = navigationAction.targetFrame?.isMainFrame == true
                && navigationAction.request.url?.standardizedFileURL == page
                && navigationAction.navigationType == .other
            decisionHandler(allowed ? .allow : .cancel)
        }

        func webViewWebContentProcessDidTerminate(_ webView: WKWebView) {
            timeout?.cancel()
            delivery = makeUUIDv7()
            pending = nil
            committed = nil
            session = ""
            guard let page else { fail(.unavailable); return }
            webView.loadFileURL(page, allowingReadAccessTo: page.deletingLastPathComponent())
        }

        func webView(_ webView: WKWebView, didFail navigation: WKNavigation!, withError error: Error) { fail(.unavailable) }
        func webView(_ webView: WKWebView, didFailProvisionalNavigation navigation: WKNavigation!, withError error: Error) { fail(.unavailable) }

        func close() {
            timeout?.cancel()
            timeout = nil
            delivery = makeUUIDv7()
            pending = nil
            current = nil
            committed = nil
            webView?.configuration.userContentController.removeScriptMessageHandler(forName: "asterRenderer")
            webView?.navigationDelegate = nil
            webView?.stopLoading()
            webView = nil
        }
    }
}
