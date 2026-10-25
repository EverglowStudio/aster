import SwiftUI
import WebKit

/// Reuses the document renderer bounded transfer, generation, ACK and WebContent recovery owner.
@MainActor
struct ConversationWebView: UIViewRepresentable {
    let display: ConversationDisplay
    let onLink: (String) -> Void
    let onError: (String?) -> Void

    func makeCoordinator() -> DocumentWebView.Coordinator {
        DocumentWebView.Coordinator(onLink: onLink, onError: onError)
    }

    func makeUIView(context: Context) -> WKWebView {
        let configuration = WKWebViewConfiguration()
        configuration.websiteDataStore = .nonPersistent()
        configuration.preferences.javaScriptCanOpenWindowsAutomatically = false
        configuration.userContentController.add(context.coordinator, name: "asterRenderer")
        let webView = WKWebView(frame: .zero, configuration: configuration)
        webView.navigationDelegate = context.coordinator
        webView.isOpaque = false
        webView.backgroundColor = .clear
        context.coordinator.attach(webView)
        context.coordinator.publish(display)
        return webView
    }

    func updateUIView(_ webView: WKWebView, context: Context) {
        context.coordinator.onLink = onLink
        context.coordinator.onError = onError
        context.coordinator.publish(display)
    }

    static func dismantleUIView(_ webView: WKWebView, coordinator: DocumentWebView.Coordinator) { coordinator.close() }
}
