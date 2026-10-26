import AsterFfiApple
import XCTest
@testable import Aster

/// Typed projection fixtures test display semantics, not execution or model output.
final class ConversationPresentationTests: XCTestCase {
    private let conversation = ChatConversation(itemId: "conversation", title: "中文 task", projectId: "project", executionNodeId: "node")

    private func row() -> ChatTurnRow {
        ChatTurnRow(turn: ChatTurn(identity: DocumentIdentity(workspaceId: "workspace", itemId: "turn-item"),
            conversationId: "conversation", role: .assistant, executionNodeId: "node", causeItemId: "input-item",
            threadId: "thread", turnId: "turn"), edgeId: "edge", position: "position",
            body: ChatBodyHeader(availability: .awaitingInitialization, version: [], head: 0, pending: 0, selected: true))
    }

    func testPendingIsNeitherAnEmptyBodyNorCompletedOutputAndTotalIsUnknown() throws {
        let display = ConversationDisplay(conversation: conversation, rows: [row()], states: [:], theme: "light", scale: 1)
        let window = try XCTUnwrap(display.view["window"] as? [String: Any])
        XCTAssertTrue(window["total"] is NSNull)
        let turns = try XCTUnwrap(display.view["turns"] as? [[String: Any]])
        XCTAssertEqual(turns.count, 1)
        XCTAssertEqual(turns[0]["id"] as? String, "turn-item")
        XCTAssertEqual(display.view["kind"] as? String, "conversation")
        XCTAssertNil(turns[0]["relation"])
        XCTAssertNil(turns[0]["types"])
        XCTAssertNil(display.view["body"])
        XCTAssertEqual(turns[0]["state"] as? String, "pending")
        let body = try XCTUnwrap(turns[0]["body"] as? [String: Any])
        XCTAssertEqual(body["state"] as? String, "pending")
        XCTAssertNil(body["blocks"])
    }

    func testOneTurnKeepsEntryBlockIdentitiesAndUnicodeAcrossDisplayTransfer() throws {
        let row = row()
        let text = "中文🙂</script>\n```swift\nlet value = 1\n```"
        let entries = ["entry-a", "entry-b"].map { entry in
            ChatEntry(entryId: entry, sourceItemId: nil, role: .assistant, toolCallId: nil, status: .completed,
                blocks: [ChatBlock(blockId: "same-local-block", content: .text(text: text))])
        }
        let state = ChatTurnState(sequence: 9, phase: .ready, turn: row.turn, body: row.body,
            content: .page(status: .completed, error: nil, entries: entries, next: nil), error: nil)
        let display = ConversationDisplay(conversation: conversation, rows: [row], states: ["turn-item": state], theme: "dark", scale: 1.5)
        let transfer = try RendererTransfer(view: display.view, session: "test", generation: 1, sequence: 1)
        let envelope = try XCTUnwrap(JSONSerialization.jsonObject(with: transfer.payload) as? [String: Any])
        let view = try XCTUnwrap(envelope["view"] as? [String: Any])
        let turns = try XCTUnwrap(view["turns"] as? [[String: Any]])
        XCTAssertEqual(turns.count, 1)
        let body = try XCTUnwrap(turns[0]["body"] as? [String: Any])
        let blocks = try XCTUnwrap(body["blocks"] as? [[String: Any]])
        XCTAssertEqual(blocks.count, 2)
        XCTAssertNotEqual(blocks[0]["id"] as? String, blocks[1]["id"] as? String)
        XCTAssertEqual(blocks[0]["text"] as? String, text)
        XCTAssertEqual(blocks[1]["text"] as? String, text)

        let stopped = ChatEntry(entryId: "tool-entry", sourceItemId: nil, role: .tool, toolCallId: "call", status: .interrupted,
            blocks: [ChatBlock(blockId: "tool-block", content: .tool(name: "Read", status: .interrupted, input: .null, output: "partial", result: .null))])
        var stoppedState = state
        stoppedState.content = .page(status: .interrupted, error: nil, entries: [stopped], next: nil)
        let stoppedDisplay = ConversationDisplay(conversation: conversation, rows: [row], states: ["turn-item": stoppedState], theme: "dark", scale: 1)
        let stoppedTurns = try XCTUnwrap(stoppedDisplay.view["turns"] as? [[String: Any]])
        let stoppedBody = try XCTUnwrap(stoppedTurns[0]["body"] as? [String: Any])
        let stoppedBlocks = try XCTUnwrap(stoppedBody["blocks"] as? [[String: Any]])
        XCTAssertEqual(stoppedBlocks[0]["state"] as? String, "interrupted")
    }

    func testOnlyCompleteRunningReceiptIdentityCanTargetAControl() {
        var receipt = ChatReceipt(commandId: "command", digest: Data(), conversationId: "conversation", acceptedSequence: 1,
            revision: 2, status: .running, failure: nil, threadId: "thread", turnId: "turn", generation: "generation", publicationPending: true)
        XCTAssertEqual(controlTarget(receipt), ChatTurnTarget(generation: "generation", threadId: "thread", turnId: "turn"))
        receipt.generation = nil
        XCTAssertNil(controlTarget(receipt))
        receipt.generation = "generation"
        receipt.status = .outcomeUnknown
        XCTAssertNil(controlTarget(receipt))
        XCTAssertNotEqual(withdrawalLabel(.awaitingOwner), withdrawalLabel(.withdrawn))
        XCTAssertNotEqual(withdrawalLabel(.tooLate), withdrawalLabel(.withdrawn))
        XCTAssertNotEqual(deliveryLabel(.relayAccepted), commandStatusLabel(.completed))
    }

    func testAdvertisedDecisionSetIsExactAndTokenIDTypeIsPreserved() {
        XCTAssertEqual(commandDecisions([.decline], ["allow"], nil), [.decline])
        XCTAssertEqual(commandDecisions([], nil, nil), [])
        XCTAssertNotEqual(requestID(.string(value: "7")), requestID(.integer(value: 7)))
        let original = ChatRequestToken(generation: "g", requestId: .integer(value: 7), threadId: "t", turnId: "u", itemId: "i", ordinal: 2)
        var other = original
        other.ordinal = 3
        XCTAssertNotEqual(original, other)
        other = original; other.generation = "new"
        XCTAssertNotEqual(original, other)
    }
}
