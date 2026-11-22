import AsterFfiApple
import XCTest
@testable import Aster

/// Cursor consumption contracts; actual graph traversal is covered by the Rust client.
final class DocumentLinkLookupTests: XCTestCase {
    private enum LookupFailure: Error { case unavailable }

    private func identity(_ item: String) -> DocumentIdentity {
        DocumentIdentity(workspaceId: "workspace", itemId: item)
    }

    private func source(_ item: String) -> LibrarySource {
        LibrarySource(sourceId: "source-\(item)", projectId: "project", sourceNodeId: "node",
            itemId: item, title: "Document", relativePath: "document.md", status: .ready,
            problem: nil, markdown: true)
    }

    @MainActor
    func testEmptyPagesKeepOpaqueCursorsUntilLateMatch() async throws {
        let lookup = DocumentLinkLookup()
        var requests: [String] = []
        var active = 0
        var maximumActive = 0
        let target = try await lookup.resolve(page: { after in
            requests.append(after)
            active += 1
            maximumActive = max(maximumActive, active)
            defer { active -= 1 }
            await Task.yield()
            switch requests.count {
            case 1: return DocumentLinkPage(identities: [], nextCursor: "opaque-parent-2")
            case 2: return DocumentLinkPage(identities: [], nextCursor: "opaque-child-1")
            case 3: return DocumentLinkPage(identities: [], nextCursor: "opaque-child-2")
            default: return DocumentLinkPage(identities: [self.identity("late")], nextCursor: nil)
            }
        }, source: { identity in self.source(identity.itemId) })
        XCTAssertEqual(requests, ["", "opaque-parent-2", "opaque-child-1", "opaque-child-2"])
        XCTAssertEqual(target?.itemId, "late")
        XCTAssertEqual(maximumActive, 1)
    }

    @MainActor
    func testOnlyEmptyTerminalPageMeansNoMatch() async throws {
        let lookup = DocumentLinkLookup()
        var requests: [String] = []
        var sourceCalls = 0
        let target = try await lookup.resolve(page: { after in
            requests.append(after)
            return DocumentLinkPage(identities: [], nextCursor: requests.count == 1 ? "next" : nil)
        }, source: { identity in sourceCalls += 1; return self.source(identity.itemId) })
        XCTAssertNil(target)
        XCTAssertEqual(requests, ["", "next"])
        XCTAssertEqual(sourceCalls, 0)
    }

    @MainActor
    func testInvalidationDuringPageAndSourceReadsRestartsFromFirstPage() async throws {
        let lookup = DocumentLinkLookup()
        var requests: [String] = []
        var resolved: [String] = []
        let target = try await lookup.resolve(page: { after in
            requests.append(after)
            switch requests.count {
            case 1: return DocumentLinkPage(identities: [], nextCursor: "old-cursor")
            case 2:
                lookup.invalidate()
                return DocumentLinkPage(identities: [self.identity("stale-page")], nextCursor: nil)
            case 3: return DocumentLinkPage(identities: [self.identity("stale-source")], nextCursor: nil)
            default: return DocumentLinkPage(identities: [self.identity("fresh")], nextCursor: nil)
            }
        }, source: { identity in
            resolved.append(identity.itemId)
            if identity.itemId == "stale-source" { lookup.invalidate() }
            return self.source(identity.itemId)
        })
        XCTAssertEqual(requests, ["", "old-cursor", "", ""])
        XCTAssertEqual(resolved, ["stale-source", "fresh"])
        XCTAssertEqual(target?.itemId, "fresh")
    }

    @MainActor
    func testCatalogChangedRestartsWithoutWaitingForWatch() async throws {
        let lookup = DocumentLinkLookup()
        var requests: [String] = []
        let target = try await lookup.resolve(page: { after in
            requests.append(after)
            switch requests.count {
            case 1: return DocumentLinkPage(identities: [], nextCursor: "old-cursor")
            case 2: throw AsterError.Failure(code: "CatalogChanged", message: "Restart pagination", errorId: makeUUIDv7().uuidString)
            default: return DocumentLinkPage(identities: [self.identity("fresh")], nextCursor: nil)
            }
        }, source: { identity in self.source(identity.itemId) })
        XCTAssertEqual(requests, ["", "old-cursor", ""])
        XCTAssertEqual(target?.itemId, "fresh")
    }

    @MainActor
    func testCancellationDoesNotReadAnotherPageOrNavigate() async throws {
        let lookup = DocumentLinkLookup()
        var calls = 0
        var sourceCalls = 0
        let task = Task {
            try await lookup.resolve(page: { _ in
                calls += 1
                withUnsafeCurrentTask { $0?.cancel() }
                return DocumentLinkPage(identities: [self.identity("ignored")], nextCursor: "ignored-next")
            }, source: { identity in sourceCalls += 1; return self.source(identity.itemId) })
        }
        do {
            _ = try await task.value
            XCTFail("Canceled link lookup must not return a navigation target")
        } catch is CancellationError {
            // The completed page is discarded before its entries/cursor are consumed.
        }
        XCTAssertEqual(calls, 1)
        XCTAssertEqual(sourceCalls, 0)
    }

    @MainActor
    func testPageFailureIsNotReportedAsMissingDocument() async throws {
        let lookup = DocumentLinkLookup()
        var sourceCalls = 0
        do {
            _ = try await lookup.resolve(page: { _ in throw LookupFailure.unavailable },
                source: { identity in sourceCalls += 1; return self.source(identity.itemId) })
            XCTFail("The page failure must be retained")
        } catch LookupFailure.unavailable {}
        XCTAssertEqual(sourceCalls, 0)
    }
}
