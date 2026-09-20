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
    static func completed(_ command: AsterPreparedCommand) async throws -> ChatReceipt {
        let stream = command.states()
        defer { stream.cancel() }
        for try await state in stream {
            if let receipt = state.owner {
                switch receipt.status {
                case .completed:
                    try await stream.close()
                    return receipt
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
            let actions = try await view.commands(executionNode: fixture.node)
            let create = try await actions.createTask(commandId: "swift-create", title: "Synthetic binding task", projectId: fixture.project, model: nil)
            _ = try await create.submit()
            _ = try await completed(create)
            let conversation = create.current().conversationId
            let send = try await actions.send(commandId: "swift-send", conversationId: conversation,
                causeItemId: nil, text: "quick", documentIds: [])
            let identity = send.current()
            _ = try await send.submit()
            let receipt = try await completed(send)
            guard receipt.commandId == identity.commandId, receipt.digest == identity.digest else {
                throw ContractError.missingFact("stable command identity")
            }
            // Duplicate submission reaches the same owner identity over the real Unix service.
            let duplicate = try await send.submit()
            guard duplicate.acceptedSequence == receipt.acceptedSequence else {
                throw ContractError.missingFact("durable idempotency")
            }
            var after = ""
            var assistant: ChatTurnRow?
            repeat {
                let page = try await view.turns(conversationId: conversation, after: after, limit: 1)
                for row in page.entries {
                    if case .assistant = row.turn.role { assistant = row }
                }
                guard let next = page.nextCursor else { break }
                after = next
            } while true
            guard let assistant else { throw ContractError.missingFact("assistant metadata") }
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
            try await reader.close()
            try await actions.close()
            try await view.close()
            print("{\"typedConversation\":true,\"typedBody\":true,\"duplicateReceipt\":true,\"closed\":true}")
        } catch {
            // Preserve both errors if cleanup itself fails.
            do { try await view.close() }
            catch let closeError { throw ContractError.missingFact("operation: \(error); close: \(closeError)") }
            throw error
        }
    }
}
