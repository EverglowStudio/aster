import AsterFfiApple
import Foundation
import XCTest
@testable import Aster

/// Typed presentation fixtures only; these do not establish transport or execution behavior.
final class ConversationDurablePresentationTests: XCTestCase {
    func testAcceptedSendWaitingAndUnacceptedSteerWaitingHaveDifferentMeaning() {
        XCTAssertEqual(commandStatusLabel(.waitingForInput), "Accepted by execution owner; waiting for the exact input body")
        XCTAssertEqual(outboxDeliveryLabel(.inputNotReady), "Control not accepted yet; waiting for its exact input body")
        XCTAssertNotEqual(commandStatusLabel(.waitingForInput), outboxDeliveryLabel(.inputNotReady))
        XCTAssertTrue(outboxPayloadLabel(.notRetained).contains("not an execution result"))
        XCTAssertNotEqual(outboxDeliveryLabel(.uncertain), commandStatusLabel(.failed))
        XCTAssertNotEqual(outboxDeliveryLabel(.pending), commandStatusLabel(.queued))
    }

}
