import AsterFfiApple
import SwiftUI
import WebKit

/// The local page receives data arguments, never executable document strings.
struct DocumentWebView: UIViewRepresentable {
    let display: DocumentDisplay
    let onLink: (String) -> Void
    let onError: (String?) -> Void

    func makeCoordinator() -> RendererCoordinator {
        RendererCoordinator(onLink: onLink, onError: onError) { UIPasteboard.general.string = $0 }
    }

    func makeUIView(context: Context) -> WKWebView {
        let configuration = context.coordinator.configuration()
        #if targetEnvironment(macCatalyst)
        let webView = DocumentKeyboardWebView(frame: .zero, configuration: configuration)
        webView.documentID = display.state.identity.itemId
        webView.onKeyboardScrollFailure = { [weak coordinator = context.coordinator] in
            coordinator?.onError("The document could not scroll to its boundary. Reload the reader.")
        }
        #else
        let webView = WKWebView(frame: .zero, configuration: configuration)
        #endif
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

    static func dismantleUIView(_ webView: WKWebView, coordinator: RendererCoordinator) {
        #if targetEnvironment(macCatalyst)
        (webView as? DocumentKeyboardWebView)?.deactivateDocumentKeys()
        #endif
        coordinator.close()
    }
}
