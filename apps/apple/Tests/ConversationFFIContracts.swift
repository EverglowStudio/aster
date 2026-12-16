#if targetEnvironment(macCatalyst) || os(macOS)
import AsterFfiApple
import XCTest
@testable import Aster

/// Real generated FFI, Connect, SQLite and execution owner. The subprocess is synthetic.
final class ConversationFFIContracts: XCTestCase {
    private struct Fixture: Decodable {
        let socket: String
        let workspace: String
        let node: String
        let project: String
        let finish: String
    }
    private enum Failure: Error { case missingFixture, timedOut, missingFact }

    @MainActor private func eventually(_ condition: @MainActor () -> Bool) async throws {
        let clock = ContinuousClock()
        let deadline = clock.now.advanced(by: .seconds(15))
        while !condition() {
            if clock.now >= deadline { XCTFail("The real FFI contract did not reach the required fact"); throw Failure.timedOut }
            try await Task.sleep(for: .milliseconds(10))
        }
    }

    private func fixture() throws -> Fixture {
        guard let path = ProcessInfo.processInfo.environment["ASTER_S14_FIXTURE"] else {
            XCTFail("Run this contract with the real conversation binding fixture; a missing service is not a pass or skip.")
            throw Failure.missingFixture
        }
        return try JSONDecoder().decode(Fixture.self, from: Data(contentsOf: URL(fileURLWithPath: path)))
    }

    @MainActor private func task(_ model: ConversationModel, view: AsterConversations, fixture: Fixture) async throws -> ChatConversation {
        await model.commands.open(view: view, executionNode: fixture.node)
        XCTAssertTrue(model.commands.available)
        XCTAssertEqual(model.commands.runtimeSnapshot?.route.route, .daemon)
        try await eventually { !model.commands.refreshing }
        let existing = Set(model.commands.outbox.map(\.commandId))
        model.commands.titleDraft = "Synthetic UI contract"
        // Only the project and execution identities are consumed by create; both come from the real fixture.
        model.commands.create(project: LibraryProject(projectId: fixture.project, executionNodeId: fixture.node,
            title: "Synthetic contract project", itemId: fixture.project))
        try await eventually { !model.commands.busy && model.commands.outbox.last(where: { !existing.contains($0.commandId) })?.owner?.status == .completed }
        let id = try XCTUnwrap(model.commands.outbox.last(where: { !existing.contains($0.commandId) })?.conversationId)
        try await eventually { model.conversations.contains { $0.itemId == id } }
        let conversation = try XCTUnwrap(model.conversations.first { $0.itemId == id })
        model.select(conversation)
        try await eventually { !model.loading && model.selected?.itemId == id && model.commands.available }
        return conversation
    }

    @MainActor func testActualModelSubmissionDuplicateBodyWindowAndCloseReopen() async throws {
        let fixture = try fixture()
        let readerGate = DrainGate()
        let actionGate = DrainGate()
        let model = ConversationModel(readerDrain: ConversationDrain(beforeOperation: { await readerGate.wait() }),
            commands: ConversationCommands(drain: ConversationDrain(beforeOperation: { await actionGate.wait() })))
        let view = try await AsterConversations.connectDaemon(socket: fixture.socket, workspace: fixture.workspace, executionNode: fixture.node)
        model.open(view)
        do {
            let conversation = try await task(model, view: view, fixture: fixture)
            let previousCount = model.commands.outbox.count
            model.commands.draft = "quick"
            model.commands.send(conversation: conversation)
            model.commands.send(conversation: conversation)
            try await eventually { !model.commands.busy && model.commands.outbox.count == previousCount + 1 && model.commands.outbox.last?.owner?.status == .completed }
            let sent = try XCTUnwrap(model.commands.outbox.last)
            let receipt = try XCTUnwrap(sent.owner)
            model.commands.refresh()
            try await eventually { !model.commands.busy }
            XCTAssertEqual(model.commands.outbox.last?.owner?.acceptedSequence, receipt.acceptedSequence)
            XCTAssertEqual(model.commands.outbox.last?.digest, sent.digest)
            XCTAssertEqual(model.commands.outbox.count, previousCount + 1)
            try await eventually {
                model.bodies.values.contains { state in
                    if case let .page(status, _, entries, _) = state.content {
                        return status == .completed && entries.contains { entry in entry.blocks.contains { block in
                            if case let .text(text) = block.content { return text == "result🙂" }
                            return false
                        } }
                    }
                    return false
                }
            }
            XCTAssertLessThanOrEqual(model.bodies.count, 4)
            XCTAssertEqual(model.turns.map { $0.turn.role }, [.user, .assistant])
            let item = try XCTUnwrap(model.turns.last?.turn.identity.itemId)
            try await assertGeneratedCancellationBoundary(view: view, item: item)
            try await assertEntryRequestStaysWithCapturedReader(model, item: item)
            try await assertSelectionReplacesReaders(model, conversation: conversation)
            model.commands.draft = "Unsubmitted 中文 draft"
            model.select(nil)
            try await eventually { !model.loading && model.bodies.isEmpty }
            model.select(conversation)
            try await eventually { !model.loading && !model.bodies.isEmpty }
            let firstClose = try await closeWithCancelledWaiters(model, readerGate: readerGate, actionGate: actionGate)
            XCTAssertNil(firstClose)
            XCTAssertFalse(model.isOpen)
            let reopened = try await AsterConversations.connectDaemon(socket: fixture.socket, workspace: fixture.workspace, executionNode: fixture.node)
            model.open(reopened)
            model.select(conversation)
            try await eventually { model.commands.outbox.contains { $0.commandId == sent.commandId } }
            XCTAssertEqual(model.commands.draft, "Unsubmitted 中文 draft")
            XCTAssertEqual(model.commands.outbox.first { $0.commandId == sent.commandId }?.owner?.acceptedSequence, receipt.acceptedSequence)
            try await assertActionReplacementWaitsForDrain(model, view: reopened, node: fixture.node, gate: actionGate)
            let reopenedClose = await model.close()
            XCTAssertNil(reopenedClose)
        } catch {
            let cleanup = await model.close()
            XCTAssertNil(cleanup)
            throw error
        }
    }

    /// This negative control calls the generated method, not a replacement cancellation handler.
    @MainActor private func assertGeneratedCancellationBoundary(view: AsterConversations, item: String) async throws {
        let reader = try await view.openTurn(itemId: item, limit: 1)
        try await eventually {
            if case let .page(_, _, entries, _) = reader.current().content { return !entries.isEmpty }
            return false
        }
        let page = reader.current()
        guard case let .page(_, _, entries, next) = page.content else { throw Failure.missingFact }
        XCTAssertNil(next, "The unchanged quick fixture publishes one assistant entry")
        let anchor = try XCTUnwrap(entries.last?.entryId)
        do {
            _ = try await reader.pageAfterEntry(entryId: anchor, limit: 1)
            XCTFail("A real entry without a successor must fail without publishing another page")
        } catch {
            guard let error = error as? AsterError, case let .Failure(code, _, errorId) = error else { throw error }
            XCTAssertNotNil(UUID(uuidString: errorId))
            XCTAssertEqual(code, "OutOfRange")
        }
        XCTAssertEqual(reader.current().sequence, page.sequence)
        let cancelled = Task {
            withUnsafeCurrentTask { $0?.cancel() }
            try await reader.close()
        }
        do {
            try await cancelled.value
            XCTFail("An already-cancelled direct FFI close must expose the generated cancellation boundary")
        } catch {
            XCTAssertTrue(error is CancellationError, "Keep the actual generated cancellation error: \(error)")
        }
        let drain = ConversationDrain()
        var closeError: Error?
        let waiter = Task {
            withUnsafeCurrentTask { $0?.cancel() }
            await drain.enqueue {
                XCTAssertFalse(Task.isCancelled)
                do { try await reader.close() } catch { closeError = error }
            }.value
            XCTAssertTrue(Task.isCancelled)
        }
        await waiter.value
        await drain.wait()
        XCTAssertNil(closeError, "The owned task must finish the actual FFI close")
        do {
            _ = try await reader.pageAfterEntry(entryId: anchor, limit: 1)
            XCTFail("The captured reader must keep its typed closed boundary")
        } catch {
            guard let error = error as? AsterError, case let .Failure(code, _, errorId) = error else { throw error }
            XCTAssertNotNil(UUID(uuidString: errorId))
            XCTAssertEqual(code, "Closed")
        }
    }

    @MainActor private func assertEntryRequestStaysWithCapturedReader(_ model: ConversationModel,
        item: String) async throws {
        try await eventually { !model.loading && model.bodies[item] != nil }
        let before = try XCTUnwrap(model.bodies[item])
        let oldWindow = try XCTUnwrap(model.frame?.window)
        guard case let .page(_, _, entries, next) = before.content else { throw Failure.missingFact }
        XCTAssertNil(next)
        let anchor = try XCTUnwrap(entries.last?.entryId)
        model.reloadBodies()
        try await eventually {
            guard model.frame?.window != oldWindow, !model.loading, let state = model.bodies[item],
                  case let .page(_, _, entries, _) = state.content else { return false }
            return entries.last?.entryId == anchor
        }
        // A click from the retired view must not page this reader. A fresh click on the
        // same anchor has no successor and must report the real error.
        model.entryPage(window: oldWindow, item: item, afterEntry: anchor)
        let current = try XCTUnwrap(model.frame?.window)
        model.entryPage(window: current, item: item, afterEntry: anchor)
        try await eventually { !model.loading && model.error != nil }
        XCTAssertEqual(model.frame?.error?.code, "OutOfRange")
        model.reloadBodies()
        try await eventually { model.frame?.window != current && !model.loading && model.bodies[item] != nil }
        XCTAssertNil(model.error)
        XCTAssertNil(model.cleanupError)
    }

    @MainActor private func assertSelectionReplacesReaders(_ model: ConversationModel,
        conversation: ChatConversation) async throws {
        let original = try XCTUnwrap(model.frame?.window)
        model.reloadBodies()
        model.select(nil)
        model.select(conversation)
        model.reloadBodies()
        try await eventually {
            model.frame?.window != original && !model.loading && !model.bodies.isEmpty
                && model.selected?.itemId == conversation.itemId
        }
        XCTAssertTrue(model.bodies.values.allSatisfy { $0.turn.conversationId == conversation.itemId })
        XCTAssertLessThanOrEqual(model.bodies.count, 4)
        XCTAssertNil(model.cleanupError)
    }

    @MainActor private func assertActionReplacementWaitsForDrain(_ model: ConversationModel,
        view: AsterConversations, node: String, gate: DrainGate) async throws {
        gate.arm()
        defer { gate.release() }
        var closed = false
        var opened = false
        let previous = Task { await model.commands.close(); closed = true }
        try await eventually { gate.entered }
        previous.cancel()
        let replacement = Task { await model.commands.open(view: view, executionNode: node); opened = true }
        await Task.yield()
        XCTAssertFalse(closed)
        XCTAssertFalse(opened)
        XCTAssertFalse(model.commands.available)
        gate.release()
        await previous.value
        await replacement.value
        XCTAssertTrue(model.commands.available)
        XCTAssertNil(model.commands.cleanupError)
    }

    @MainActor private func closeWithCancelledWaiters(_ model: ConversationModel,
        readerGate: DrainGate, actionGate: DrainGate) async throws -> String? {
        readerGate.arm()
        actionGate.arm()
        defer { readerGate.release(); actionGate.release() }
        model.reloadBodies()
        var firstFinished = false
        var secondFinished = false
        let first = Task { let result = await model.close(); firstFinished = true; return result }
        try await eventually { !model.isOpen && readerGate.entered }
        first.cancel()
        let second = Task { let result = await model.close(); secondFinished = true; return result }
        second.cancel()
        await Task.yield()
        XCTAssertFalse(firstFinished)
        XCTAssertFalse(secondFinished)
        readerGate.release()
        try await eventually { actionGate.entered }
        XCTAssertFalse(firstFinished, "Library close must also join command/action teardown")
        XCTAssertFalse(secondFinished)
        actionGate.release()
        let firstResult = await first.value
        let secondResult = await second.value
        XCTAssertEqual(firstResult, secondResult)
        XCTAssertTrue(model.bodies.isEmpty)
        XCTAssertFalse(model.commands.available)
        return firstResult
    }

    @MainActor func testActualStopQuestionApprovalAndExpiredToken() async throws {
        let fixture = try fixture()
        let model = ConversationModel()
        let view = try await AsterConversations.connectDaemon(socket: fixture.socket, workspace: fixture.workspace, executionNode: fixture.node)
        model.open(view)
        do {
            let conversation = try await task(model, view: view, fixture: fixture)
            model.commands.draft = "hold"
            model.commands.send(conversation: conversation)
            try await eventually { !model.commands.busy && model.commands.outbox.last?.owner?.status == .running }
            let running = try XCTUnwrap(model.commands.outbox.last?.owner)
            let target = try XCTUnwrap(running.controlTarget)
            model.commands.steerTarget = target
            model.commands.draft = "中文 supplement"
            model.commands.send(conversation: conversation)
            try await eventually { !model.commands.busy && model.commands.outbox.last?.owner?.status == .completed }
            model.commands.stop(conversation: conversation.itemId, target: target)
            try await eventually { !model.commands.busy && model.commands.outbox.first { $0.commandId == running.commandId }?.owner?.status == .cancelled }
            model.commands.steerTarget = nil
            model.commands.draft = "question"
            model.commands.send(conversation: conversation)
            try await eventually { !model.commands.busy && model.commands.requests.contains { $0.conversationId == conversation.itemId } }
            let question = try XCTUnwrap(model.commands.requests.first { $0.conversationId == conversation.itemId })
            guard case let .userInput(questions, _) = question.content else { throw Failure.missingFact }
            XCTAssertEqual(questions.count, 1)
            XCTAssertTrue(questions[0].isSecret)
            model.commands.answer(question, answers: [ChatAnswer(questionId: questions[0].id, answers: ["synthetic secret"])])
            try await eventually { !model.commands.busy && model.commands.outbox.last?.owner?.status == .awaitingResolution }
            let waiting = try XCTUnwrap(model.commands.outbox.last?.owner)
            let refresh = try XCTUnwrap(waiting.action)
            guard case .refreshFacts = refresh else { throw Failure.missingFact }
            model.commands.checkReceipt(refresh)
            try await eventually { !model.commands.busy && !model.commands.refreshing }
            XCTAssertNil(model.commands.error)
            XCTAssertEqual(model.commands.outbox.last?.owner?.commandId, waiting.commandId)
            XCTAssertEqual(model.commands.outbox.last?.owner?.status, .awaitingResolution)
            // This is the existing protocol fixture's explicit resolution gate, not product state.
            try Data().write(to: URL(fileURLWithPath: fixture.finish).deletingLastPathComponent().appendingPathComponent("resolve-requests"))
            try await eventually { !model.commands.requests.contains { $0.token == question.token } }
            let beforeStale = model.commands.outbox.count
            model.commands.answer(question, answers: [ChatAnswer(questionId: questions[0].id, answers: ["late answer"])])
            XCTAssertFalse(model.commands.busy, "The live view rejects an expired full token before admission")
            XCTAssertEqual(model.commands.outbox.count, beforeStale)
            // Exercise the actual Rust boundary too; a stale token cannot become a new answer.
            let actions = try await view.durableCommands()
            let stale = try await actions.respondInput(commandId: makeUUIDv7().uuidString.lowercased(),
                conversationId: conversation.itemId, token: question.token,
                answers: [ChatAnswer(questionId: questions[0].id, answers: ["late answer"])])
            XCTAssertEqual(stale.payload, .notRetained)
            XCTAssertNil(stale.owner)
            try await actions.close()
            model.commands.draft = "approval"
            model.commands.send(conversation: conversation)
            try await eventually { !model.commands.busy && model.commands.requests.contains { $0.conversationId == conversation.itemId } }
            let approval = try XCTUnwrap(model.commands.requests.first { $0.conversationId == conversation.itemId })
            guard case let .commandApproval(_, _, _, command, _, choices, _, _, _) = approval.content else { throw Failure.missingFact }
            XCTAssertEqual(command, "true")
            XCTAssertEqual(choices, [.accept, .acceptForSession, .decline, .cancel])
            model.commands.approve(approval, response: .command(decision: .decline))
            try await eventually { !model.commands.busy && !model.commands.requests.contains { $0.token == approval.token } }
            let closed = await model.close()
            XCTAssertNil(closed)
        } catch {
            let cleanup = await model.close()
            XCTAssertNil(cleanup)
            throw error
        }
    }
}

/// Holds host teardown before a real FFI close; it never supplies a resource or a result.
@MainActor private final class DrainGate {
    private var armed = false
    private var continuation: CheckedContinuation<Void, Never>?
    private(set) var entered = false

    func arm() { precondition(!armed); armed = true; entered = false }

    func wait() async {
        XCTAssertFalse(Task.isCancelled, "A teardown owner must not inherit query cancellation")
        if armed {
            entered = true
            await withCheckedContinuation { continuation = $0 }
        }
        XCTAssertFalse(Task.isCancelled, "Cancelling a waiter must not cancel the FFI close task")
    }

    func release() {
        armed = false
        let waiting = continuation
        continuation = nil
        waiting?.resume()
    }
}
#endif
