import UIKit
import WebKit

#if targetEnvironment(macCatalyst)
/// Plain Home/End scroll this read-only reader without forwarding a second key event.
@MainActor
final class DocumentKeyboardWebView: WKWebView {
    var documentID = ""
    var onKeyboardScrollFailure: (() -> Void)?
    private var acceptsDocumentKeys = true

    private lazy var boundaryCommands: [UIKeyCommand] = [
        UIKeyCommand(input: UIKeyCommand.inputHome, modifierFlags: [],
                     action: #selector(asterScrollDocumentHome(_:))),
        UIKeyCommand(input: UIKeyCommand.inputEnd, modifierFlags: [],
                     action: #selector(asterScrollDocumentEnd(_:))),
    ].map { command in
        command.wantsPriorityOverSystemBehavior = true
        command.allowsAutomaticLocalization = false
        command.allowsAutomaticMirroring = false
        return command
    }

    override var keyCommands: [UIKeyCommand]? {
        let inherited = super.keyCommands
        return ownsReaderResponder ? (inherited ?? []) + boundaryCommands : inherited
    }

    override func canPerformAction(_ action: Selector, withSender sender: Any?) -> Bool {
        if action == #selector(asterScrollDocumentHome(_:)) || action == #selector(asterScrollDocumentEnd(_:)) {
            return ownsReaderResponder
        }
        return super.canPerformAction(action, withSender: sender)
    }

    private var ownsReaderResponder: Bool {
        guard acceptsDocumentKeys, !documentID.isEmpty, !isLoading, window?.isKeyWindow == true,
              let responder = firstResponder(in: self) else { return false }
        // WKContentView also implements UITextInput for selection; do not exclude that protocol.
        // A native text control can own the responder through one of its descendants.
        var ancestor: UIView? = responder
        while let view = ancestor, view !== self {
            if view is UITextField || view is UITextView { return false }
            ancestor = view.superview
        }
        return true
    }

    private func firstResponder(in view: UIView) -> UIView? {
        for child in view.subviews {
            if let responder = firstResponder(in: child) { return responder }
        }
        return view.isFirstResponder ? view : nil
    }

    @objc private func asterScrollDocumentHome(_ command: UIKeyCommand) { scrollDocument(toEnd: false) }
    @objc private func asterScrollDocumentEnd(_ command: UIKeyCommand) { scrollDocument(toEnd: true) }

    func scrollDocument(toEnd: Bool,
                        completionHandler: (@MainActor @Sendable (Result<Any, any Error>) -> Void)? = nil) {
        let requestedDocument = documentID
        callAsyncJavaScript(Self.boundaryScrollJavaScript,
            arguments: ["toEnd": toEnd, "documentID": requestedDocument], in: nil, in: .page,
            completionHandler: { [weak self] result in
                if let self, self.acceptsDocumentKeys, self.documentID == requestedDocument,
                   case .failure = result {
                    self.onKeyboardScrollFailure?()
                }
                completionHandler?(result)
            })
    }

    func deactivateDocumentKeys() {
        acceptsDocumentKeys = false
        onKeyboardScrollFailure = nil
    }

    // Existing scroll events update useScrollRetention; focus and DOM selection are untouched.
    private static let boundaryScrollJavaScript = """
    const viewport = document.querySelector(".reader-viewport");
    const anchor = viewport?.querySelector(".document-body [data-scroll-anchor]");
    if (!viewport || !anchor) throw new Error("Document viewport unavailable");
    if (JSON.parse(anchor.dataset.scrollAnchor)[0] !== documentID)
        throw new Error("Document changed before scrolling");
    const maximum = Math.max(0, viewport.scrollHeight - viewport.clientHeight);
    const target = toEnd ? maximum : 0;
    viewport.scrollTop = target;
    if (Math.abs(viewport.scrollTop - target) > 1)
        throw new Error("Document boundary not reached");
    return { top: viewport.scrollTop, maximum };
    """
}
#endif
