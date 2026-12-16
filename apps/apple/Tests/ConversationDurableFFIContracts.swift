import AsterFfiApple
import Foundation
import XCTest
@testable import Aster

/// Actual generated FFI, SQLite and RouteSession with an unreachable loopback peer.
/// No RPC or storage double supplies queue entries, snapshots, or close results.
final class ConversationDurableFFIContracts: XCTestCase {
    private enum Failure: Error { case timedOut }

    @MainActor private func eventually(_ condition: @MainActor () async throws -> Bool) async throws {
        let clock = ContinuousClock()
        let deadline = clock.now.advanced(by: .seconds(15))
        while true {
            if try await condition() { return }
            if clock.now >= deadline {
                XCTFail("The actual mobile FFI did not publish the required local fact")
                throw Failure.timedOut
            }
            try await Task.sleep(for: .milliseconds(10))
        }
    }

    @MainActor private func withMobile(_ body: @MainActor (DurableMobileFixture) async throws -> Void) async throws {
        let fixture = try DurableMobileFixture()
        do {
            try await fixture.open()
            try await body(fixture)
            await fixture.close()
            try FileManager.default.removeItem(at: fixture.root)
        } catch {
            await fixture.close()
            do { try FileManager.default.removeItem(at: fixture.root) }
            catch { XCTFail("Could not remove the private synthetic fixture directory") }
            throw error
        }
    }

    @MainActor private func open(_ commands: ConversationCommands, fixture: DurableMobileFixture) async throws {
        let view = try XCTUnwrap(fixture.view)
        // Both Apple hosts use the same typed actions; this fixture exercises the mobile runtime.
        await commands.open(view: view, executionNode: fixture.node)
        XCTAssertNotNil(commands.runtimeSnapshot)
        XCTAssertTrue(commands.canPrepare, "Local admission must not wait for Describe")
        XCTAssertNil(commands.liveObservation)
    }

    @MainActor private func prepared(_ actions: AsterDurableConversationActions, id: String) async throws -> ChatOutboxEntry {
        try await eventually { try await actions.query(commandId: id)?.digest != nil }
        let row = try await actions.query(commandId: id)
        return try XCTUnwrap(row)
    }

    @MainActor func testOfflinePreparingSendAndWithdrawalReopenWithOriginalIdentityAndOneBody() async throws {
        try await withMobile { fixture in
            let actions = try XCTUnwrap(fixture.actions)
            let view = try XCTUnwrap(fixture.view)
            let queued = try await actions.createTask(commandId: "offline-create", title: "Offline task",
                projectId: fixture.project.projectId, model: nil)
            XCTAssertEqual(queued.payload, .preparing)
            XCTAssertNil(queued.digest)
            XCTAssertNil(queued.conversationId)
            XCTAssertNil(queued.owner)
            XCTAssertNil(queued.relay)
            XCTAssertEqual(queued.executionNodeId, fixture.node)
            XCTAssertNil(actions.snapshot().route.route)
            XCTAssertNil(actions.snapshot().live)

            let created = try await self.prepared(actions, id: queued.commandId)
            let conversation = try XCTUnwrap(created.conversationId)
            let pending = try await actions.send(commandId: "offline-send", conversationId: conversation,
                causeItemId: nil, text: "Persist this original 中文 input", documentIds: [])
            XCTAssertEqual(pending.payload, .preparing)
            XCTAssertNil(pending.digest)
            let original = try await self.prepared(actions, id: pending.commandId)
            let originalTurns = try await view.turns(conversationId: conversation, after: "", limit: 64)
            XCTAssertEqual(originalTurns.entries.count, 1)
            let bodyID = try XCTUnwrap(originalTurns.entries.first?.turn.identity.itemId)
            let intent = try await actions.withdraw(commandId: original.commandId)
            XCTAssertTrue(intent.withdrawRequested)
            XCTAssertNil(intent.withdrawal, "A local intent cannot invent an owner decision")
            XCTAssertNil(intent.owner)
            XCTAssertNil(intent.relay)

            await fixture.close()
            try await fixture.open()
            let reopened = try XCTUnwrap(fixture.actions)
            let restoredRow = try await reopened.query(commandId: original.commandId)
            let restored = try XCTUnwrap(restoredRow)
            XCTAssertEqual(restored.commandId, original.commandId)
            XCTAssertEqual(restored.digest, original.digest)
            XCTAssertEqual(restored.conversationId, original.conversationId)
            XCTAssertEqual(restored.sequence, original.sequence)
            XCTAssertTrue(restored.withdrawRequested)
            XCTAssertNil(restored.owner)
            XCTAssertNil(restored.withdrawal)
            let reopenedView = try XCTUnwrap(fixture.view)
            let restoredTurns = try await reopenedView.turns(conversationId: conversation, after: "", limit: 64)
            XCTAssertEqual(restoredTurns.entries.map { $0.turn.identity.itemId }, [bodyID])
            let absent = try await reopened.query(commandId: "not-a-local-command")
            XCTAssertNil(absent) // Local absence is not an owner execution verdict.
        }
    }

    @MainActor func testModelQueuesOfflineCoalescesWakesAndKeepsOnlyTheCurrentOutboxPage() async throws {
        try await withMobile { fixture in
            let commands = ConversationCommands()
            let actions = try XCTUnwrap(fixture.actions)
            do {
                try await self.open(commands, fixture: fixture)
                commands.titleDraft = "Created through the actual Swift model"
                commands.create(project: fixture.project)
                commands.create(project: fixture.project)
                try await self.eventually { !commands.busy && commands.outbox.count == 1 }
                XCTAssertTrue(commands.requests.isEmpty)
                let firstID = try XCTUnwrap(commands.outbox.first?.commandId)
                let created = try await self.prepared(actions, id: firstID)
                let conversationID = try XCTUnwrap(created.conversationId)
                commands.bind(conversationID)
                let conversation = ChatConversation(itemId: conversationID, title: "Offline", projectId: fixture.project.projectId,
                    executionNodeId: fixture.node)
                let target = ChatTurnTarget(generation: "019b76da-a800-70f5-b938-05b58fc0f72c", threadId: "old-thread", turnId: "old-turn")
                let request = ChatPendingRequest(conversationId: conversationID,
                    token: ChatRequestToken(generation: target.generation, requestId: .integer(value: 7),
                        threadId: target.threadId, turnId: target.turnId, itemId: "old-item", ordinal: 1),
                    content: .userInput(questions: [], autoResolutionMs: nil), responding: false)
                commands.answer(request, answers: [ChatAnswer(questionId: "q", answers: ["Unsaved response"])])
                commands.approve(request, response: .declinePermissions)
                commands.stop(conversation: conversationID, target: target)
                commands.draft = "Still an editable draft"
                commands.steerTarget = target
                commands.send(conversation: conversation)
                XCTAssertFalse(commands.busy)
                XCTAssertNil(commands.steerTarget)
                XCTAssertFalse(commands.canControl(target))
                XCTAssertEqual(commands.draft, "Still an editable draft")
                let afterControls = try await actions.page(after: 0, limit: 64)
                XCTAssertEqual(afterControls.entries.map(\.commandId), [firstID])
                commands.send(conversation: conversation)
                commands.draft = "A newer unsent draft"
                commands.send(conversation: conversation)
                try await self.eventually { !commands.busy && commands.outbox.count == 2 }
                XCTAssertEqual(commands.draft, "A newer unsent draft")
                XCTAssertTrue(commands.canPrepare)

                // These actual durable writes produce coalesced wakeups. Their snapshot
                // sequence must never be substituted for an outbox page's through cursor.
                for index in 1...63 {
                    _ = try await actions.createTask(commandId: "page-\(index)", title: "Page \(index)",
                        projectId: fixture.project.projectId, model: nil)
                }
                try await self.eventually { commands.outbox.count == 64 && commands.hasMoreReceipts && !commands.refreshing }
                let firstPage = Set(commands.outbox.map(\.commandId))
                commands.nextReceipts()
                try await self.eventually { commands.outbox.count == 1 && !commands.hasMoreReceipts && !commands.refreshing }
                XCTAssertTrue(firstPage.isDisjoint(with: Set(commands.outbox.map(\.commandId))))
                XCTAssertEqual(commands.outbox.first?.commandId, "page-63")
                _ = try await actions.createTask(commandId: "later-on-current-page", title: "Later page wake",
                    projectId: fixture.project.projectId, model: nil)
                try await self.eventually { commands.outbox.count == 2 }
                XCTAssertEqual(Set(commands.outbox.map(\.commandId)), Set(["page-63", "later-on-current-page"]))
                commands.refresh()
                try await self.eventually { commands.outbox.count == 64 && commands.hasMoreReceipts && !commands.refreshing }
                XCTAssertEqual(Set(commands.outbox.map(\.commandId)), firstPage)
                await commands.close()
                XCTAssertNil(commands.cleanupError)
            } catch {
                await commands.close()
                throw error
            }
        }
    }

    @MainActor func testFailedLocalAdmissionKeepsAnUnconfirmedIDAndQueryDoesNotResubmit() async throws {
        try await withMobile { fixture in
            let commands = ConversationCommands()
            let actions = try XCTUnwrap(fixture.actions)
            do {
                try await self.open(commands, fixture: fixture)
                commands.titleDraft = "Invalid project identity"
                commands.create(project: LibraryProject(projectId: "", executionNodeId: fixture.node,
                    title: "Invalid", itemId: "invalid-project"))
                try await self.eventually { !commands.busy && commands.unconfirmedCommandID != nil }
                let originalID = try XCTUnwrap(commands.unconfirmedCommandID)
                XCTAssertFalse(commands.canPrepare)
                let view = try XCTUnwrap(fixture.view)
                await commands.close()
                XCTAssertNil(commands.frame)
                await commands.open(view: view, executionNode: "other-node")
                XCTAssertNil(commands.unconfirmedCommandID)
                XCTAssertFalse(commands.available)
                await commands.open(view: view, executionNode: fixture.node)
                XCTAssertEqual(commands.unconfirmedCommandID, originalID)
                XCTAssertFalse(commands.canPrepare)
                commands.create(project: fixture.project)
                XCTAssertFalse(commands.busy)
                commands.checkUnconfirmedCommand()
                try await self.eventually { !commands.busy }
                XCTAssertEqual(commands.unconfirmedCommandID, originalID)
                let row = try await actions.query(commandId: originalID)
                XCTAssertNil(row)
                let page = try await actions.page(after: 0, limit: 64)
                XCTAssertTrue(page.entries.isEmpty, "Checking local absence must not create a replacement identity")
                commands.dismissSubmissionNotice()
                XCTAssertNil(commands.unconfirmedCommandID)
                XCTAssertTrue(commands.canPrepare)
                await commands.close()
                XCTAssertNil(commands.cleanupError)
            } catch {
                await commands.close()
                throw error
            }
        }
    }

    @MainActor func testCancelledCloseWaitersDrainOnlyTheirViewAndReopenObservesLibraryQueue() async throws {
        try await withMobile { fixture in
            let gate = DurableCloseGate()
            let commands = ConversationCommands(drain: ConversationDrain(beforeOperation: { await gate.wait() }))
            let sibling = try XCTUnwrap(fixture.actions)
            do {
                try await self.open(commands, fixture: fixture)
                commands.titleDraft = "Keep after view close"
                commands.create(project: fixture.project)
                try await self.eventually { !commands.busy && commands.outbox.count == 1 }
                let originalID = try XCTUnwrap(commands.outbox.first?.commandId)
                commands.draft = "Unsubmitted draft"
                gate.arm()
                var firstFinished = false
                let first = Task { await commands.close(); firstFinished = true }
                try await self.eventually { gate.entered }
                first.cancel()
                let second = Task { await commands.close() }
                second.cancel()
                XCTAssertFalse(firstFinished)
                XCTAssertFalse(commands.available)
                XCTAssertNil(commands.liveObservation)
                XCTAssertTrue(commands.requests.isEmpty)
                gate.release()
                await first.value
                await second.value
                XCTAssertTrue(firstFinished)
                XCTAssertNil(commands.cleanupError)
                XCTAssertTrue(commands.outbox.isEmpty)
                XCTAssertNil(commands.runtimeSnapshot)
                XCTAssertFalse(sibling.snapshot().closed)
                let stillSaved = try await sibling.query(commandId: originalID)
                XCTAssertNotNil(stillSaved)
                _ = try await sibling.createTask(commandId: "after-view-close", title: "Library still owns commands",
                    projectId: fixture.project.projectId, model: nil)
                try await self.open(commands, fixture: fixture)
                try await self.eventually { commands.outbox.count == 2 }
                XCTAssertEqual(Set(commands.outbox.map(\.commandId)), Set([originalID, "after-view-close"]))
                XCTAssertEqual(commands.draft, "Unsubmitted draft")
                await commands.close()
                XCTAssertNil(commands.cleanupError)
            } catch {
                gate.release()
                await commands.close()
                throw error
            }
        }
    }
}

@MainActor private final class DurableMobileFixture {
    let root: URL
    let workspace = "swift-durable-\(makeUUIDv7().uuidString.lowercased())"
    let node = "offline-mac"
    var project: LibraryProject {
        LibraryProject(projectId: "offline-project", executionNodeId: node, title: "Synthetic offline project", itemId: "project-item")
    }
    private(set) var library: AsterLibrary?
    private(set) var view: AsterConversations?
    private(set) var actions: AsterDurableConversationActions?

    init() throws {
        root = FileManager.default.temporaryDirectory.appendingPathComponent("aster-ffi-\(makeUUIDv7().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: root, withIntermediateDirectories: true, attributes: [.posixPermissions: 0o700])
        let configuration: [String: Any] = [
            "workspace_id": workspace,
            "lan": ["node_id": node, "origin": "http://127.0.0.1:9", "trusted_cert_pem": "",
                "bearer_token": String(repeating: "a", count: 32), "ssh_loopback": true],
            "cloud": NSNull()
        ]
        let path = root.appendingPathComponent("connection.json")
        try JSONSerialization.data(withJSONObject: configuration).write(to: path)
        try FileManager.default.setAttributes([.posixPermissions: 0o600], ofItemAtPath: path.path)
    }

    func open() async throws {
        precondition(library == nil && view == nil && actions == nil)
        let opened = try await AsterLibrary.openMobile(databaseUrl: "sqlite://\(root.appendingPathComponent("mobile.db").path)?mode=rwc",
            workspaceId: workspace, configurationPath: root.appendingPathComponent("connection.json").path)
        library = opened
        let conversations = try opened.conversations()
        view = conversations
        actions = try await conversations.durableCommands()
    }

    func close() async {
        do { try await actions?.close() } catch { XCTFail("Durable view close failed: \(conversationError(error))") }
        do { try await view?.close() } catch { XCTFail("Conversation view close failed: \(conversationError(error))") }
        do { try await library?.close() } catch { XCTFail("Mobile library close failed: \(conversationError(error))") }
        actions = nil; view = nil; library = nil
    }
}

/// Only holds scheduling before real teardown; it cannot replace a generated FFI close.
@MainActor private final class DurableCloseGate {
    private var armed = false
    private var continuation: CheckedContinuation<Void, Never>?
    private(set) var entered = false

    func arm() { precondition(!armed); armed = true; entered = false }
    func wait() async {
        XCTAssertFalse(Task.isCancelled)
        if armed {
            entered = true
            await withCheckedContinuation { continuation = $0 }
        }
        XCTAssertFalse(Task.isCancelled, "A cancelled view waiter cannot cancel the teardown owner")
    }
    func release() {
        armed = false
        let waiting = continuation
        continuation = nil
        waiting?.resume()
    }
}
