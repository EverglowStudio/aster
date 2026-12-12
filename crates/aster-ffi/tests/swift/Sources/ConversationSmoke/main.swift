import AsterFfiApple
import Foundation

private struct Fixture: Decodable {
    let socket: String
    let workspace: String
    let node: String
    let project: String
}
private enum ContractError: Error { case missingFact(String) }

@main struct ConversationSmoke {
    static func checkReaderClose(_ reader: AsterTurnReader) async throws {
        let remaining = reader.states()
        var iterator = remaining.makeAsyncIterator()
        guard let first = try await iterator.next(), first.phase != .closed else {
            throw ContractError.missingFact("independent reader subscription")
        }
        // Stream cleanup is shared. An ordinary business call remains cancellable.
        let retired = reader.states()
        let waiter = Task {
            withUnsafeCurrentTask { $0?.cancel() }
            try await retired.close()
            do {
                try await reader.close()
                throw ContractError.missingFact("direct close cancellation")
            } catch is CancellationError {}
        }
        try await waiter.value
        try await retired.close()
        async let firstClose: Void = reader.close()
        async let secondClose: Void = reader.close()
        _ = try await (firstClose, secondClose)
        guard try await iterator.next()?.phase == .closed, try await iterator.next() == nil,
              reader.current().phase == .closed else {
            throw ContractError.missingFact("final reader snapshot before EOF")
        }
        try await remaining.close()
        try await reader.close()
        do {
            _ = try await reader.page(cursor: nil, limit: 1)
            throw ContractError.missingFact("closed reader admitted a page")
        } catch let AsterError.Failure(code, _, errorId) {
            guard code == "Closed", UUID(uuidString: errorId) != nil else {
                throw ContractError.missingFact("typed closed reader error")
            }
        }
    }

    static func completed(_ actions: AsterDurableConversationActions, id: String) async throws -> ChatOutboxEntry {
        let stream = actions.watch()
        defer { stream.cancel() }
        for try await state in stream {
            if let entry = try await actions.query(commandId: id), let receipt = entry.owner {
                switch receipt.status {
                case .completed:
                    try await stream.close()
                    return entry
                case .failed, .cancelled, .withdrawn, .outcomeUnknown:
                    throw ContractError.missingFact("unexpected terminal command status")
                default: break
                }
            }
            if state.closed { break }
        }
        throw ContractError.missingFact("owner receipt")
    }

    static func main() async throws {
        let fixture = try JSONDecoder().decode(Fixture.self, from: Data(contentsOf: URL(fileURLWithPath: CommandLine.arguments[1])))
        let view = try await AsterConversations.connectDaemon(socket: fixture.socket, workspace: fixture.workspace, executionNode: fixture.node)
        do {
            let actions = try await view.durableCommands()
            _ = try await actions.createTask(commandId: "swift-create", title: "Synthetic binding task", projectId: fixture.project, model: nil)
            let create = try await completed(actions, id: "swift-create")
            guard let conversation = create.conversationId else { throw ContractError.missingFact("conversation identity") }
            let conversations = try await view.page(after: "", limit: 1)
            guard conversations.entries.count == 1,
                  conversations.entries[0].itemId == conversation,
                  conversations.nextCursor == nil else {
                throw ContractError.missingFact("conversation type filtering before pagination")
            }
            _ = try await actions.send(commandId: "swift-send", conversationId: conversation,
                causeItemId: nil, text: "quick", documentIds: [])
            let original = try await completed(actions, id: "swift-send")
            guard let receipt = original.owner else { throw ContractError.missingFact("owner receipt") }
            // Explicit same-ID preparation returns the original durable facts.
            let duplicate = try await actions.send(commandId: "swift-send", conversationId: conversation,
                causeItemId: nil, text: "quick", documentIds: [])
            guard duplicate.owner?.acceptedSequence == receipt.acceptedSequence,
                  duplicate.digest == original.digest else { throw ContractError.missingFact("durable idempotency") }
            var after = ""
            var user: ChatTurnRow?
            var assistant: ChatTurnRow?
            repeat {
                let page = try await view.turns(conversationId: conversation, after: after, limit: 1)
                guard page.entries.count == 1 else { throw ContractError.missingFact("typed contains page") }
                for row in page.entries {
                    guard row.turn.conversationId == conversation else { throw ContractError.missingFact("validated membership") }
                    if case .user = row.turn.role { user = row }
                    if case .assistant = row.turn.role { assistant = row }
                }
                guard let next = page.nextCursor else { break }
                after = next
            } while true
            guard let user, let assistant,
                  assistant.turn.causeItemId == user.turn.identity.itemId,
                  assistant.edgeId != user.edgeId else { throw ContractError.missingFact("validated causes metadata") }
            let reader = try await view.openTurn(itemId: assistant.turn.identity.itemId, limit: 1)
            let stream = reader.states()
            var sawText = false
            for try await state in stream {
                if case let .page(status, _, entries, _) = state.content,
                   case .completed = status {
                    guard state.turn.identity.itemId == assistant.turn.identity.itemId,
                          let entry = entries.first, let block = entry.blocks.first,
                          case let .text(text) = block.content, text == "result🙂" else {
                        throw ContractError.missingFact("typed stable entry and text")
                    }
                    sawText = true
                    break
                }
            }
            try await stream.close()
            guard sawText else { throw ContractError.missingFact("assistant body") }
            try await checkReaderClose(reader)
            try await actions.close()
            try await view.close()
            print("{\"typedConversation\":true,\"typedBody\":true,\"duplicateReceipt\":true,\"closed\":true,\"typedClosed\":true,\"terminalSnapshot\":true,\"isolatedCancellation\":true}")
        } catch {
            // Preserve both errors if cleanup itself fails.
            do { try await view.close() }
            catch let closeError { throw ContractError.missingFact("operation: \(error); close: \(closeError)") }
            throw error
        }
    }
}
