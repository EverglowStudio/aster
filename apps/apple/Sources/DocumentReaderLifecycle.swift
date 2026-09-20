import AsterFfiApple
import Foundation

/// Native reader resources only: one close/open operation and one coalesced intent.
/// The operation returns true when the selected reader still needs recovery.
@MainActor
final class DocumentReaderLifecycle {
    private let operation: @MainActor () async -> Bool
    private let pause: @MainActor () async throws -> Void
    private var worker: Task<Void, Never>?
    private var pending = false
    private var delayed = false
    private var needsReader = false
    private var stopped = false

    init(operation: @escaping @MainActor () async -> Bool,
         pause: @escaping @MainActor () async throws -> Void = { try await Task.sleep(for: .seconds(1)) }) {
        self.operation = operation
        self.pause = pause
    }

    /// A selection change or explicit Reload must rebuild the Rust reader.
    func request() {
        needsReader = true
        enqueue(delayed: false)
    }

    func connectionChanged(_ phase: LibraryConnectionPhase) {
        if phase == .connected && needsReader { recover() }
    }

    func readerChanged(_ phase: DocumentPhase) {
        if phase == .disconnected || phase == .closed { recover() }
    }

    func recover() {
        needsReader = true
        enqueue(delayed: true)
    }

    private func enqueue(delayed: Bool) {
        guard !stopped else { return }
        self.delayed = pending ? self.delayed && delayed : delayed
        pending = true
        guard worker == nil else { return }
        worker = Task { [weak self] in
            guard let self else { return }
            await self.drain()
        }
    }

    private func drain() async {
        defer { worker = nil }
        while pending && !stopped && !Task.isCancelled {
            let shouldPause = delayed
            pending = false
            if shouldPause {
                do { try await pause() } catch { return }
            }
            guard !stopped && !Task.isCancelled else { return }
            // Requests received during the delay apply to this next operation.
            pending = false
            let retry = await operation()
            guard !stopped && !Task.isCancelled else { return }
            if retry { recover() }
            else { needsReader = false }
        }
    }

    func stop() async {
        stopped = true
        pending = false
        worker?.cancel()
        await worker?.value
        worker = nil
    }
}
