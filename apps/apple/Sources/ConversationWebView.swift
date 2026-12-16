import SwiftUI
import WebKit

/// Reuses the document renderer bounded transfer, generation, ACK and WebContent recovery owner.
@MainActor
struct ConversationWebView: UIViewRepresentable {
    let display: ConversationDisplay
    let onLink: (String) -> Void
    let onError: (String?) -> Void

    func makeCoordinator() -> RendererCoordinator {
        RendererCoordinator(onLink: onLink, onError: onError) { UIPasteboard.general.string = $0 }
    }

    func makeUIView(context: Context) -> WKWebView {
        let configuration = context.coordinator.configuration()
        let webView = WKWebView(frame: .zero, configuration: configuration)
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

    static func dismantleUIView(_ webView: WKWebView, coordinator: RendererCoordinator) { coordinator.close() }
}
