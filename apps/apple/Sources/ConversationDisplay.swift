import AsterFfiApple
import CryptoKit
import Foundation

/// Pure display mapping of Rust-validated contains/causes projections. Display
/// kinds describe views; storage content kinds and graph filters remain in Rust.
/// The renderer never receives execution capabilities or input drafts.
struct ConversationDisplay {
    let conversation: ChatConversation
    let rows: [ChatTurnRow]
    let states: [String: ChatTurnState]
    let theme: String
    let scale: Double

    struct Fingerprint: Equatable {
        let conversation: ChatConversation
        let rows: [ChatTurnRow]
        let sequences: [UInt64?]
        let theme: String
        let scale: Double
    }
    var fingerprint: Fingerprint {
        Fingerprint(conversation: conversation, rows: rows,
            sequences: rows.map { states[$0.turn.identity.itemId]?.sequence }, theme: theme, scale: scale)
    }

    var view: [String: Any] {
        ["kind": "conversation", "id": conversation.itemId, "title": conversation.title,
         "subtitle": NSNull(), "appearance": ["theme": theme, "font": "system", "scale": scale],
         // The typed conversation API has forward keyset pages, no historical total. Navigation stays native.
         "window": ["start": 0, "total": NSNull(), "before": NSNull(), "after": NSNull()],
         "turns": rows.map(turn)]
    }

    private func turn(_ row: ChatTurnRow) -> [String: Any] {
        let item = row.turn.identity.itemId
        let state = states[item]
        var body: [String: Any] = ["state": "pending", "message": "Loading this turn's body."]
        var status = "pending"
        if let state {
            switch state.content {
            case .loading: break
            case let .unavailable(availability):
                body = ["state": "pending", "message": availability == .notLoaded
                    ? "This turn has not been downloaded." : "Waiting for this turn's body to arrive."]
            case .preparing:
                body = ["state": "pending", "message": "The turn is being published; its complete entry is not ready yet."]
            case let .page(value, _, entries, _):
                status = displayStatus(value)
                let blocks = entries.flatMap { entry in entry.blocks.map { displayBlock($0, entry: entry.entryId) } }
                body = ["state": "ready", "blocks": blocks]
            }
        }
        return ["id": item, "role": row.turn.role == .user ? "user" : "assistant",
                "label": row.turn.role == .user ? "You" : "Codex", "timestamp": NSNull(),
                "state": status, "body": body]
    }

    private func displayBlock(_ block: ChatBlock, entry: String) -> [String: Any] {
        // Preserve tuple identity without exceeding the renderer's bounded identifier size.
        let identity = Data("\(entry.utf8.count):\(entry)\(block.blockId)".utf8)
        let id = SHA256.hash(data: identity).map { String(format: "%02x", $0) }.joined()
        var value: [String: Any] = ["id": id, "kind": "text"]
        switch block.content {
        case let .text(text): value["kind"] = "markdown"; value["text"] = text
        case let .thought(text): value["text"] = "Reasoning\n" + text
        case let .plan(text): value["text"] = "Plan\n" + text
        case let .planSteps(explanation, steps):
            value["text"] = ([explanation].compactMap { $0 } + steps.map {
                let status: String
                switch $0.status { case .pending: status = "Pending"; case .inProgress: status = "In progress"; case .completed: status = "Complete" }
                return "\(status): \($0.step)"
            }).joined(separator: "\n")
        case let .tool(name, status, input, output, result):
            value["kind"] = "tool"; value["title"] = name
            switch status {
            case .running: value["state"] = "running"
            case .completed: value["state"] = "complete"
            case .interrupted: value["state"] = "interrupted"
            case .failed: value["state"] = "error"
            }
            value["text"] = "Input\n\(chatValueText(input))\n\nOutput\n\(output)\n\nResult\n\(chatValueText(result))"
        case let .documentRef(itemId): value["text"] = "Referenced document: \(itemId)"
        }
        return value
    }
}

private func displayStatus(_ value: ChatTurnStatus) -> String {
    switch value {
    case .running: return "streaming"
    case .completed: return "complete"
    case .interrupted: return "interrupted"
    case .failed: return "error"
    }
}

func chatValueText(_ value: ChatValue) -> String {
    switch value {
    case .null: return "null"
    case let .bool(value): return value ? "true" : "false"
    case let .integer(value): return String(value)
    case let .number(decimal): return decimal
    case let .text(value): return String(reflecting: value)
    case let .list(values): return "[" + values.map(chatValueText).joined(separator: ", ") + "]"
    case let .map(fields): return "{" + fields.map { "\(String(reflecting: $0.key)): \(chatValueText($0.value))" }.joined(separator: ", ") + "}"
    }
}
