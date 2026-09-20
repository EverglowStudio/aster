import Foundation

/// Display transport only. Rust remains the owner of the document and its versions.
struct RendererTransfer {
    static let payloadLimit = 8 * 1024 * 1024
    static let chunkLimit = 256 * 1024
    static let frameLimit = 2 * 1024 * 1024

    let session: String
    let generation: Int
    let sequence: Int
    let payload: Data
    let boundaries: [Int]

    init(view: [String: Any], session: String, generation: Int, sequence: Int) throws {
        self.session = session
        self.generation = generation
        self.sequence = sequence
        payload = try JSONSerialization.data(withJSONObject: [
            "protocol": 1, "session": session, "generation": generation,
            "sequence": sequence, "kind": "snapshot", "view": view,
        ])
        guard payload.count <= Self.payloadLimit else { throw RendererFailure.tooLarge }
        var offsets = [0]
        while offsets.last! < payload.count {
            var end = min(offsets.last! + Self.chunkLimit, payload.count)
            // JSON is UTF-8; back up over continuation bytes, never split a scalar.
            while end < payload.count && payload[end] & 0xc0 == 0x80 { end -= 1 }
            offsets.append(end)
        }
        guard offsets.count - 1 <= 64 else { throw RendererFailure.tooLarge }
        boundaries = offsets
    }

    var chunkCount: Int { boundaries.count - 1 }

    func frame(_ ordinal: Int) throws -> String {
        var value: [String: Any] = [
            "protocol": 1, "session": session, "generation": generation, "sequence": sequence,
        ]
        if ordinal == 0 {
            value.merge(["kind": "begin", "payloadKind": "snapshot", "bytes": payload.count,
                         "chunks": chunkCount]) { _, new in new }
        } else if ordinal == chunkCount + 1 {
            value["kind"] = "commit"
        } else {
            guard (1...chunkCount).contains(ordinal),
                  let chunk = String(data: payload[boundaries[ordinal - 1]..<boundaries[ordinal]], encoding: .utf8)
            else { throw RendererFailure.invalidFrame }
            value.merge(["kind": "chunk", "index": ordinal - 1, "data": chunk]) { _, new in new }
        }
        let bytes = try JSONSerialization.data(withJSONObject: value)
        guard bytes.count <= Self.frameLimit, let json = String(data: bytes, encoding: .utf8)
        else { throw RendererFailure.tooLarge }
        return json
    }

    func matches(_ event: [String: Any]) -> Bool {
        event["session"] as? String == session
            && event["generation"] as? Int == generation && event["sequence"] as? Int == sequence
    }

    func acknowledges(_ event: [String: Any], ordinal: Int) -> Bool {
        guard matches(event) else { return false }
        if ordinal == 0 { return event["phase"] as? String == "begin" && event["index"] is NSNull }
        if ordinal == chunkCount + 1 { return event["phase"] as? String == "commit" && event["index"] is NSNull }
        return event["phase"] as? String == "chunk" && event["index"] as? Int == ordinal - 1
    }
}

enum RendererFailure: LocalizedError {
    case tooLarge, invalidFrame, unavailable, timedOut

    var errorDescription: String? {
        switch self {
        case .tooLarge: "This document exceeds the display window limit. Its stored content was not changed."
        case .invalidFrame: "The document display could not accept this update. Reload the reader."
        case .unavailable: "The bundled document reader is unavailable."
        case .timedOut: "The document reader stopped responding. Reload the reader."
        }
    }
}
