import XCTest
@testable import Aster

final class RendererTransferTests: XCTestCase {
    private func view(_ text: String) -> [String: Any] {
        ["kind": "document", "id": "item", "title": "中文文档", "subtitle": NSNull(),
         "appearance": ["theme": "system", "font": "system", "scale": 1],
         "body": ["state": "ready", "blocks": [["id": "body", "kind": "markdown", "text": text]]]]
    }

    func testLargeUnicodeAndScriptTextRoundTripAsStructuredData() throws {
        let text = String(repeating: "中文🌙</script>\n\\\"", count: 120_000)
        let transfer = try RendererTransfer(view: view(text), session: "session", generation: 2, sequence: 3)
        XCTAssertGreaterThan(transfer.payload.count, 2 * 1024 * 1024)
        XCTAssertLessThanOrEqual(transfer.chunkCount, 64)
        var assembled = Data()
        for ordinal in 1...transfer.chunkCount {
            let json = try transfer.frame(ordinal)
            XCTAssertLessThanOrEqual(json.utf8.count, RendererTransfer.frameLimit)
            let frame = try XCTUnwrap(JSONSerialization.jsonObject(with: Data(json.utf8)) as? [String: Any])
            XCTAssertEqual(frame["index"] as? Int, ordinal - 1)
            let chunk = try XCTUnwrap(frame["data"] as? String)
            XCTAssertLessThanOrEqual(chunk.utf8.count, RendererTransfer.chunkLimit)
            assembled.append(contentsOf: chunk.utf8)
        }
        XCTAssertEqual(assembled, transfer.payload)
        let envelope = try XCTUnwrap(JSONSerialization.jsonObject(with: assembled) as? [String: Any])
        let document = try XCTUnwrap(envelope["view"] as? [String: Any])
        let body = try XCTUnwrap(document["body"] as? [String: Any])
        let blocks = try XCTUnwrap(body["blocks"] as? [[String: Any]])
        XCTAssertEqual(blocks[0]["text"] as? String, text)
    }

    func testOnlyMatchingPositionPhaseAndChunkCanAdvance() throws {
        let transfer = try RendererTransfer(view: view("text"), session: "session", generation: 2, sequence: 3)
        var ack: [String: Any] = ["session": "session", "generation": 2, "sequence": 3,
                                  "phase": "chunk", "index": 0]
        XCTAssertTrue(transfer.acknowledges(ack, ordinal: 1))
        ack["generation"] = 1
        XCTAssertFalse(transfer.acknowledges(ack, ordinal: 1))
        ack["generation"] = 2
        ack["session"] = "old-webview"
        XCTAssertFalse(transfer.acknowledges(ack, ordinal: 1))
        ack["session"] = "session"
        ack["index"] = 1
        XCTAssertFalse(transfer.acknowledges(ack, ordinal: 1))
        ack["phase"] = "commit"
        ack["index"] = NSNull()
        XCTAssertTrue(transfer.acknowledges(ack, ordinal: transfer.chunkCount + 1))
    }

    func testEncodedWindowBudgetIncludesEscapingOverhead() {
        let text = String(repeating: "\u{0001}", count: 2 * 1024 * 1024)
        XCTAssertThrowsError(try RendererTransfer(view: view(text), session: "s", generation: 1, sequence: 1))
    }
}
