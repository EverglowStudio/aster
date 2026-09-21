import SwiftUI
import UIKit
import XCTest
@testable import Aster

/// UIKit composition contracts. Actual Chinese keyboard/focus validation remains a device run.
final class ConversationInputTests: XCTestCase {
    @MainActor func testMarkedTextBlocksSubmissionAndExternalReplacement() throws {
        let window = UIWindow(frame: CGRect(x: 0, y: 0, width: 400, height: 400))
        let controller = UIViewController()
        window.rootViewController = controller
        let text = ConversationTextView(frame: window.bounds, textContainer: nil)
        controller.view.addSubview(text)
        window.makeKeyAndVisible()
        text.becomeFirstResponder()
        defer { text.resignFirstResponder(); window.isHidden = true }
        var submitted = 0
        text.submit = { submitted += 1 }
        text.setMarkedText("zhong", selectedRange: NSRange(location: 5, length: 0))
        XCTAssertNotNil(text.markedTextRange)
        let before = text.text
        NativeConversationInput.synchronize("incoming snapshot", with: text)
        XCTAssertEqual(text.text, before)
        XCTAssertNotNil(text.markedTextRange)
        text.submitDraft()
        XCTAssertEqual(submitted, 0)
        text.unmarkText()
        text.submitDraft()
        XCTAssertEqual(submitted, 1)
        XCTAssertTrue(text.isFirstResponder)
    }

    @MainActor func testEqualDraftKeepsSelectionAndNewDraftUsesUTF16Bounds() {
        let text = ConversationTextView()
        text.text = "中文🙂 draft"
        text.selectedRange = NSRange(location: 2, length: 2)
        NativeConversationInput.synchronize(text.text, with: text)
        XCTAssertEqual(text.selectedRange, NSRange(location: 2, length: 2))
        NativeConversationInput.synchronize("🙂", with: text)
        XCTAssertEqual(text.text, "🙂")
        XCTAssertLessThanOrEqual(text.selectedRange.location, "🙂".utf16.count)
    }
}
