import Foundation

func cleanupMessage(_ previous: String?, adding message: String) -> String {
    guard let previous, previous != message else { return message }
    return previous + "\n" + message
}

/// Owns teardown independently of the cancellable task that requested it.
@MainActor
final class ConversationDrain {
    private var tail: Task<Void, Never>?
    private var generation = makeUUIDv7()
    private let beforeOperation: @MainActor () async -> Void

    // A scheduling seam for real-FFI contracts; the hook cannot replace the close operation.
    init(beforeOperation: @escaping @MainActor () async -> Void = {}) {
        self.beforeOperation = beforeOperation
    }

    @discardableResult
    func enqueue(_ operation: @escaping @MainActor () async -> Void) -> Task<Void, Never> {
        let previous = tail
        let token = makeUUIDv7()
        generation = token
        // An unstructured task does not inherit its waiter's cancellation. Never cancel it:
        // generated async FFI methods forward that cancellation to their Rust future.
        let task = Task {
            await previous?.value
            await beforeOperation()
            await operation()
            if generation == token { tail = nil }
        }
        tail = task
        return task
    }

    func wait() async {
        while let task = tail { await task.value }
    }
}
