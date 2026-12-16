#if targetEnvironment(macCatalyst) || os(macOS)
import AsterFfiApple
import Foundation
import XCTest
@testable import Aster

/// Product command wiring over real generated FFI, Unix and TLS. Codex is synthetic.
final class ConversationOwnerFFIContracts: XCTestCase {
    private struct Fixture: Decodable {
        let socket: String
        let workspace: String
        let node: String
        let project: String
        let mobileConfiguration: String
        let calls: String
        let stopped: String
        let restartRequest: String
        let restarted: String
    }
    private enum Failure: Error { case missingFixture, timedOut, missingFact }

    private func fixture() throws -> Fixture {
        guard let path = ProcessInfo.processInfo.environment["ASTER_S14_FIXTURE"] else {
            XCTFail("The owner contracts require the opt-in real daemon fixture.")
            throw Failure.missingFixture
        }
        return try JSONDecoder().decode(Fixture.self, from: Data(contentsOf: URL(fileURLWithPath: path)))
    }

    @MainActor private func eventually(_ condition: @MainActor () async throws -> Bool) async throws {
        let clock = ContinuousClock()
        let deadline = clock.now.advanced(by: .seconds(15))
        while !(try await condition()) {
            if clock.now >= deadline { XCTFail("The owner contract did not reach its required fact"); throw Failure.timedOut }
            try await Task.sleep(for: .milliseconds(10))
        }
    }

    private func calls(_ fixture: Fixture, _ method: String) throws -> [[String: Any]] {
        try String(contentsOfFile: fixture.calls, encoding: .utf8).split(separator: "\n").compactMap { line in
            let value = try JSONSerialization.jsonObject(with: Data(line.utf8)) as? [String: Any]
            return value?["method"] as? String == method ? value : nil
        }
    }

    @MainActor private func conversation(_ view: AsterConversations, id: String) async throws -> ChatConversation {
        var after = ""
        repeat {
            let page = try await view.page(after: after, limit: 64)
            if let found = page.entries.first(where: { $0.itemId == id }) { return found }
            guard let next = page.nextCursor else { break }
            after = next
        } while true
        throw Failure.missingFact
    }

    @MainActor func testMobileRunningReceiptWithoutDaemonOutboxSupportsExactControls() async throws {
        let fixture = try fixture()
        let root = FileManager.default.temporaryDirectory.appendingPathComponent(makeUUIDv7().uuidString, isDirectory: true)
        try FileManager.default.createDirectory(at: root, withIntermediateDirectories: true, attributes: [.posixPermissions: 0o700])
        defer { try? FileManager.default.removeItem(at: root) }
        let mobile = try await AsterLibrary.openMobile(databaseUrl: "sqlite://\(root.appendingPathComponent("mobile.db").path)?mode=rwc",
            workspaceId: fixture.workspace, configurationPath: fixture.mobileConfiguration)
        let mobileView = try mobile.conversations()
        let phone = try await mobileView.durableCommands()
        let view = try await AsterConversations.connectDaemon(socket: fixture.socket, workspace: fixture.workspace, executionNode: fixture.node)
        let commands = ConversationCommands()
        let actions = try await view.durableCommands()
        do {
            let createID = makeUUIDv7().uuidString.lowercased()
            let sendID = makeUUIDv7().uuidString.lowercased()
            _ = try await phone.createTask(commandId: createID, title: "Remote controls", projectId: fixture.project, model: nil)
            try await eventually { try await phone.query(commandId: createID)?.owner?.status == .completed }
            let created = try await phone.query(commandId: createID)
            let id = try XCTUnwrap(created?.conversationId)
            _ = try await phone.send(commandId: sendID, conversationId: id, causeItemId: nil, text: "hold", documentIds: [])
            await commands.open(view: view, executionNode: fixture.node)
            try await eventually { commands.ownerReceipts.contains { $0.commandId == sendID && $0.status == .running } }
            let running = try XCTUnwrap(commands.ownerReceipts.first { $0.commandId == sendID })
            let target = try XCTUnwrap(running.controlTarget)
            try await eventually { commands.canControl(target) }
            let absent = try await actions.query(commandId: sendID)
            XCTAssertNil(absent, "Remote receipt must not create a daemon outbox row")
            XCTAssertFalse(commands.outbox.contains { $0.commandId == sendID })
            XCTAssertEqual(target.generation, commands.liveObservation?.observation.generation)
            let conversation = try await conversation(view, id: id)
            commands.bind(id)
            let beforeControl = Set(commands.outbox.map(\.commandId))
            commands.steerTarget = target
            commands.draft = "Cross-client supplement"
            commands.send(conversation: conversation)
            try await eventually { !commands.busy && commands.outbox.contains { !beforeControl.contains($0.commandId) && $0.owner?.status == .completed } }
            let steer = try XCTUnwrap(commands.outbox.first { !beforeControl.contains($0.commandId) }?.owner)
            XCTAssertEqual(steer.generation, target.generation)
            XCTAssertEqual(steer.threadId, target.threadId)
            XCTAssertEqual(steer.turnId, target.turnId)
            commands.stop(conversation: id, target: target)
            try await eventually { !commands.busy && commands.ownerReceipts.first { $0.commandId == sendID }?.status == .cancelled }
            let cancelled = try XCTUnwrap(commands.ownerReceipts.first { $0.commandId == sendID })
            XCTAssertEqual(cancelled.acceptedSequence, running.acceptedSequence)
            XCTAssertEqual(cancelled.generation, target.generation)
            XCTAssertEqual(cancelled.threadId, target.threadId)
            XCTAssertEqual(cancelled.turnId, target.turnId)
            let stillAbsent = try await actions.query(commandId: sendID)
            XCTAssertNil(stillAbsent)
            for method in ["turn/start", "turn/steer", "turn/interrupt"] {
                let originalThreadCalls = try calls(fixture, method).filter { $0["thread"] as? String == target.threadId }
                XCTAssertEqual(originalThreadCalls.count, 1)
            }
            await commands.close()
            XCTAssertNil(commands.cleanupError)
            await commands.open(view: view, executionNode: fixture.node)
            try await eventually { commands.ownerReceipts.first { $0.commandId == sendID }?.status == .cancelled }
            XCTAssertFalse(commands.outbox.contains { $0.commandId == sendID })
            await commands.close()
            try await actions.close()
            try await view.close()
            try await mobile.close()
        } catch {
            await commands.close()
            try await actions.close()
            try await view.close()
            try await mobile.close()
            throw error
        }
    }

    @MainActor func testKnownUnknownExplicitReconciliationCompletesOriginalTurn() async throws {
        try await recovery(text: "crash-known", expected: .completed)
    }

    @MainActor func testUnknownWithoutTurnIdentityRemainsUnknownAfterReconciliation() async throws {
        try await recovery(text: "crash-unknown", expected: .outcomeUnknown)
    }

    @MainActor private func recovery(text: String, expected: ChatCommandStatus) async throws {
        let fixture = try fixture()
        var view = try await AsterConversations.connectDaemon(socket: fixture.socket, workspace: fixture.workspace, executionNode: fixture.node)
        let commands = ConversationCommands()
        do {
            await commands.open(view: view, executionNode: fixture.node)
            try await eventually { !commands.refreshing }
            let before = Set(commands.outbox.map(\.commandId))
            commands.titleDraft = text
            commands.create(project: LibraryProject(projectId: fixture.project, executionNodeId: fixture.node,
                title: "Recovery", itemId: fixture.project))
            try await eventually { !commands.busy && commands.outbox.contains { !before.contains($0.commandId) && $0.owner?.status == .completed } }
            let created = try XCTUnwrap(commands.outbox.first { !before.contains($0.commandId) })
            let id = try XCTUnwrap(created.conversationId)
            let conversation = try await conversation(view, id: id)
            commands.bind(id)
            let beforeSend = Set(commands.outbox.map(\.commandId))
            let restart = (try? String(contentsOfFile: fixture.restarted, encoding: .utf8)).flatMap(Int.init) ?? 0
            commands.draft = text
            commands.send(conversation: conversation)
            try await eventually { (try? String(contentsOfFile: fixture.stopped, encoding: .utf8)) == String(restart + 1) }
            await commands.close()
            XCTAssertNil(commands.cleanupError)
            try await view.close()
            // This gate requests lifecycle only; the fixture never supplies a command result.
            try Data(String(restart + 1).utf8).write(to: URL(fileURLWithPath: fixture.restartRequest), options: .atomic)
            try await eventually { (try? String(contentsOfFile: fixture.restarted, encoding: .utf8)) == String(restart + 1) }
            view = try await AsterConversations.connectDaemon(socket: fixture.socket, workspace: fixture.workspace, executionNode: fixture.node)
            await commands.open(view: view, executionNode: fixture.node)
            try await eventually { commands.ownerReceipts.contains { $0.conversationId == id && $0.status == .outcomeUnknown } }
            let original = try XCTUnwrap(commands.ownerReceipts.first { $0.conversationId == id && $0.status == .outcomeUnknown })
            XCTAssertFalse(beforeSend.contains(original.commandId))
            XCTAssertEqual(original.turnId != nil, text == "crash-known")
            let thread = try XCTUnwrap(original.threadId)
            commands.refresh()
            try await eventually { !commands.refreshing }
            XCTAssertEqual(commands.ownerReceipts.first { $0.commandId == original.commandId }?.status, .outcomeUnknown)
            XCTAssertTrue(try calls(fixture, "thread/read").filter { $0["thread"] as? String == thread }.isEmpty)
            XCTAssertTrue(try calls(fixture, "thread/resume").filter { $0["thread"] as? String == thread }.isEmpty)
            let action = try XCTUnwrap(original.action)
            guard case .reconcileOriginal = action else { throw Failure.missingFact }
            commands.checkReceipt(action)
            try await eventually { !commands.busy && !commands.refreshing && commands.ownerReceipts.first { $0.commandId == original.commandId }?.status == expected }
            XCTAssertNil(commands.error)
            let reconciled = try XCTUnwrap(commands.ownerReceipts.first { $0.commandId == original.commandId })
            XCTAssertEqual(reconciled.acceptedSequence, original.acceptedSequence)
            XCTAssertEqual(reconciled.threadId, original.threadId)
            XCTAssertEqual(reconciled.turnId, original.turnId)
            XCTAssertEqual(commands.outbox.filter { $0.conversationId == id }.count, 2)
            for method in ["turn/start", "thread/read", "thread/resume"] {
                XCTAssertEqual(try calls(fixture, method).filter { $0["thread"] as? String == thread }.count, 1)
            }
            await commands.close()
            XCTAssertNil(commands.cleanupError)
            try await view.close()
        } catch {
            await commands.close()
            try await view.close()
            throw error
        }
    }
}
#endif
