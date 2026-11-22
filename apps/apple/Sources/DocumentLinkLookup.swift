import AsterFfiApple
import Foundation

/// Native navigation reads one Rust page at a time; cursors remain opaque.
@MainActor
final class DocumentLinkLookup {
    private var revision = makeUUIDv7()

    func invalidate() { revision = makeUUIDv7() }

    func resolve(page: @MainActor (String) async throws -> DocumentLinkPage,
                 source: @MainActor (DocumentIdentity) async throws -> LibrarySource) async throws -> LibrarySource? {
        var after = ""
        var observed = revision
        while true {
            try Task.checkCancellation()
            if observed != revision { observed = revision; after = "" }
            do {
                let result = try await page(after)
                try Task.checkCancellation()
                guard observed == revision else { continue }
                if let identity = result.identities.first {
                    let target = try await source(identity)
                    try Task.checkCancellation()
                    guard observed == revision else { continue }
                    return target
                }
                guard let next = result.nextCursor else { return nil }
                after = next
            } catch {
                try Task.checkCancellation()
                if let failure = error as? AsterError, case let .Failure(code, _, _) = failure,
                   code == "CatalogChanged" {
                    after = ""
                    observed = revision
                    continue
                }
                // A query from an invalidated page cannot establish absence or navigation.
                if observed != revision { continue }
                throw error
            }
        }
    }
}
