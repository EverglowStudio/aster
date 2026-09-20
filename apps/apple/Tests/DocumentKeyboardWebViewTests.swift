import UIKit
import WebKit
import XCTest
@testable import Aster

#if targetEnvironment(macCatalyst)
/// Local responder and DOM contracts; hardware event routing still requires the real Catalyst run.
final class DocumentKeyboardWebViewTests: XCTestCase {
    @MainActor private final class FocusableView: UIView {
        override var canBecomeFirstResponder: Bool { true }
    }

    @MainActor private final class ScriptResult {
        var value: Any?
        var error: (any Error)?
    }

    @MainActor private final class PageLoad: NSObject, WKNavigationDelegate {
        let finished: XCTestExpectation
        var error: (any Error)?
        init(_ finished: XCTestExpectation) { self.finished = finished }
        func webView(_ webView: WKWebView, didFinish navigation: WKNavigation!) { finished.fulfill() }
        func webView(_ webView: WKWebView, didFail navigation: WKNavigation!, withError error: any Error) {
            self.error = error
            finished.fulfill()
        }
        func webView(_ webView: WKWebView, didFailProvisionalNavigation navigation: WKNavigation!,
                     withError error: any Error) {
            self.error = error
            finished.fulfill()
        }
    }

    @MainActor func testCommandsStayWithTheReaderAndLeaveTextInputsAlone() throws {
        let hostWindows = UIApplication.shared.connectedScenes.compactMap { ($0 as? UIWindowScene)?.keyWindow }
        let hostWindow = try XCTUnwrap(hostWindows.count == 1 ? hostWindows.first : nil,
                                      "The fixture requires exactly one existing scene key window.")
        let scene = try XCTUnwrap(hostWindow.windowScene)
        let window = UIWindow(windowScene: scene)
        let controller = UIViewController()
        window.rootViewController = controller
        let reader = DocumentKeyboardWebView(frame: window.bounds, configuration: WKWebViewConfiguration())
        reader.documentID = "document-A"
        controller.view.addSubview(reader)
        let bodyResponder = FocusableView(frame: CGRect(x: 0, y: 0, width: 100, height: 40))
        reader.addSubview(bodyResponder)
        let nestedField = UITextField(frame: bodyResponder.frame)
        reader.addSubview(nestedField)
        let siblingField = UITextField(frame: bodyResponder.frame)
        controller.view.addSubview(siblingField)
        window.makeKeyAndVisible()
        defer {
            window.endEditing(true)
            window.isHidden = true
            hostWindow.makeKey()
            window.windowScene = nil
            XCTAssertTrue(hostWindow.isKeyWindow)
        }
        XCTAssertTrue(window.isKeyWindow)

        XCTAssertTrue(bodyResponder.becomeFirstResponder())
        let actions = [NSSelectorFromString("asterScrollDocumentHome:"), NSSelectorFromString("asterScrollDocumentEnd:")]
        let commands = (reader.keyCommands ?? []).filter { command in
            command.action.map { actions.contains($0) } ?? false
        }
        XCTAssertEqual(commands.count, 2)
        XCTAssertEqual(Set(commands.compactMap(\.input)), [UIKeyCommand.inputHome, UIKeyCommand.inputEnd])
        XCTAssertTrue(commands.allSatisfy { $0.wantsPriorityOverSystemBehavior })
        XCTAssertTrue(commands.allSatisfy { $0.modifierFlags.isEmpty })
        let action = commands.first?.action
        XCTAssertNotNil(action)

        XCTAssertTrue(nestedField.becomeFirstResponder())
        let nestedResponderState = responderPaths(in: reader).joined(separator: "; ")
        print("Nested text field isEditing=\(nestedField.isEditing); reader responder paths: \(nestedResponderState)")
        XCTAssertFalse(bodyResponder.isFirstResponder, nestedResponderState)
        XCTAssertTrue(nestedField.isEditing, nestedResponderState)
        XCTAssertFalse((reader.keyCommands ?? []).contains { $0.action == action }, nestedResponderState)
        if let action { XCTAssertFalse(reader.canPerformAction(action, withSender: nil), nestedResponderState) }
        XCTAssertTrue(siblingField.becomeFirstResponder())
        XCTAssertFalse((reader.keyCommands ?? []).contains { $0.action == action })

        XCTAssertTrue(bodyResponder.becomeFirstResponder())
        XCTAssertEqual(Set((reader.keyCommands ?? []).filter { command in
            command.action.map { actions.contains($0) } ?? false
        }.compactMap(\.input)), [UIKeyCommand.inputHome, UIKeyCommand.inputEnd])
        if let action { XCTAssertTrue(reader.canPerformAction(action, withSender: nil)) }
        reader.deactivateDocumentKeys()
        XCTAssertFalse((reader.keyCommands ?? []).contains { $0.action == action })
    }

    @MainActor private func responderPaths(in view: UIView) -> [String] {
        var paths = view.subviews.flatMap { responderPaths(in: $0) }
        if view.isFirstResponder { paths.append("first responder") }
        return paths.map { "\(String(describing: type(of: view))) -> \($0)" }
    }

    @MainActor func testHomeEndReachDOMBoundariesWithoutChangingSelectionFocusOrHorizontalScroll() throws {
        let reader = try loadedReader()
        let before = try evaluate(reader, """
        const viewport = document.querySelector('.reader-viewport');
        viewport.focus();
        viewport.scrollLeft = 20;
        const text = document.getElementById('selected').firstChild;
        const range = document.createRange();
        range.setStart(text, 0); range.setEnd(text, 10);
        window.getSelection().removeAllRanges(); window.getSelection().addRange(range);
        \(Self.selectionSnapshot)
        """)
        XCTAssertEqual(before["text"] as? String, "selectable")

        for toEnd in [true, true, false, false] {
            let position = try scroll(reader, toEnd: toEnd)
            let maximum = try XCTUnwrap(position["maximum"] as? Double)
            XCTAssertGreaterThan(maximum, 1_000)
            XCTAssertEqual(try XCTUnwrap(position["top"] as? Double), toEnd ? maximum : 0, accuracy: 1)
            let after = try evaluate(reader, Self.selectionSnapshot)
            XCTAssertEqual(after["text"] as? String, before["text"] as? String)
            XCTAssertEqual(after["start"] as? Int, before["start"] as? Int)
            XCTAssertEqual(after["end"] as? Int, before["end"] as? Int)
            XCTAssertEqual(after["focused"] as? Bool, true)
            XCTAssertEqual(after["left"] as? Double, 20)
        }
    }

    @MainActor func testWrongDocumentAndMissingViewportFailVisiblyWithoutScrolling() throws {
        let reader = try loadedReader()
        var failures = 0
        reader.onKeyboardScrollFailure = { failures += 1 }
        reader.documentID = "document-B"
        XCTAssertThrowsError(try scroll(reader, toEnd: true))
        XCTAssertEqual(failures, 1)
        let unchanged = try evaluate(reader, "({top: document.querySelector('.reader-viewport').scrollTop})")
        XCTAssertEqual(unchanged["top"] as? Double, 0)

        reader.documentID = "document-A"
        _ = try evaluate(reader, "document.querySelector('.reader-viewport').remove(); ({removed: true})")
        XCTAssertThrowsError(try scroll(reader, toEnd: true))
        XCTAssertEqual(failures, 2)
        reader.deactivateDocumentKeys()
        XCTAssertThrowsError(try scroll(reader, toEnd: true))
        XCTAssertEqual(failures, 2)
    }

    @MainActor private func loadedReader() throws -> DocumentKeyboardWebView {
        let reader = DocumentKeyboardWebView(frame: CGRect(x: 0, y: 0, width: 640, height: 480),
                                            configuration: WKWebViewConfiguration())
        reader.documentID = "document-A"
        let finished = expectation(description: "Fixture page loaded")
        let loader = PageLoad(finished)
        reader.navigationDelegate = loader
        reader.loadHTMLString("""
        <!doctype html><meta charset="utf-8">
        <style>html,body { margin:0; overflow:hidden; }
        .reader-viewport { width:200px; height:200px; overflow:auto; }
        .document-body { width:600px; height:4000px; }</style>
        <div class="reader-viewport" tabindex="0"><article class="document-body">
        <p id="selected" data-scroll-anchor='["document-A","body"]'>selectable text</p>
        </article></div>
        """, baseURL: nil)
        wait(for: [finished], timeout: 5)
        if let error = loader.error { throw error }
        reader.navigationDelegate = nil
        return reader
    }

    @MainActor private func scroll(_ reader: DocumentKeyboardWebView, toEnd: Bool) throws -> [String: Any] {
        let finished = expectation(description: "Document boundary scroll completed")
        let result = ScriptResult()
        reader.scrollDocument(toEnd: toEnd) { outcome in
            switch outcome {
            case .success(let value): result.value = value
            case .failure(let error): result.error = error
            }
            finished.fulfill()
        }
        wait(for: [finished], timeout: 5)
        if let error = result.error { throw error }
        return try XCTUnwrap(result.value as? [String: Any])
    }

    @MainActor private func evaluate(_ reader: WKWebView, _ script: String) throws -> [String: Any] {
        let finished = expectation(description: "DOM state read")
        let result = ScriptResult()
        reader.evaluateJavaScript(script) { value, error in
            result.value = value
            result.error = error
            finished.fulfill()
        }
        wait(for: [finished], timeout: 5)
        if let error = result.error { throw error }
        return try XCTUnwrap(result.value as? [String: Any])
    }

    private static let selectionSnapshot = """
    ({text: window.getSelection().toString(), start: window.getSelection().anchorOffset,
      end: window.getSelection().focusOffset,
      focused: document.activeElement === document.querySelector('.reader-viewport'),
      left: document.querySelector('.reader-viewport').scrollLeft})
    """
}
#endif
