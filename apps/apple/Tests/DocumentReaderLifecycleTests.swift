import AsterFfiApple
import XCTest
@testable import Aster

/// Scheduling contracts only; real daemon/body recovery remains an integration check.
final class DocumentReaderLifecycleTests: XCTestCase {
    @MainActor
    private final class Gate {
        private var opened = false
        private var waiters: [CheckedContinuation<Void, Never>] = []

        func wait() async {
            if opened { return }
            await withCheckedContinuation { waiters.append($0) }
        }

        func release() {
            opened = true
            let current = waiters
            waiters = []
            for waiter in current { waiter.resume() }
        }
    }

    private enum WaitFailure: Error { case timedOut }

    @MainActor
    private func eventually(_ condition: @MainActor () -> Bool,
                            file: StaticString = #filePath, line: UInt = #line) async throws {
        let clock = ContinuousClock()
        let deadline = clock.now.advanced(by: .seconds(2))
        while !condition() {
            if clock.now >= deadline {
                XCTFail("Reader lifecycle did not reach the expected event", file: file, line: line)
                throw WaitFailure.timedOut
            }
            try await Task.sleep(for: .milliseconds(5))
        }
    }

    @MainActor
    func testInitialOpenFailureRecoversWithoutAnyDocumentState() async throws {
        let firstOpen = Gate()
        let retryDelay = Gate()
        defer { firstOpen.release(); retryDelay.release() }
        var attempts = 0
        var active = 0
        var maximumActive = 0
        var delays = 0
        var completions = 0
        let lifecycle = DocumentReaderLifecycle(operation: {
            attempts += 1
            active += 1
            maximumActive = max(maximumActive, active)
            defer { active -= 1 }
            if attempts == 1 { await firstOpen.wait(); return true }
            completions += 1
            return false
        }, pause: { delays += 1; await retryDelay.wait() })

        lifecycle.request()
        try await eventually { attempts == 1 }
        firstOpen.release()
        try await eventually { delays == 1 }
        // No reader or DocumentReadState was ever produced by the failed attempt.
        lifecycle.connectionChanged(.connected)
        XCTAssertEqual(attempts, 1)
        retryDelay.release()
        try await eventually { completions == 1 }
        await lifecycle.stop()
        XCTAssertEqual(attempts, 2)
        XCTAssertEqual(maximumActive, 1)
    }

    @MainActor
    func testConnectionRestoredBeforeReaderReportsExhaustion() async throws {
        try await exhaustedReaderRecovers(connectionFirst: true)
    }

    @MainActor
    func testReaderExhaustionBeforeConnectionRestored() async throws {
        try await exhaustedReaderRecovers(connectionFirst: false)
    }

    @MainActor
    private func exhaustedReaderRecovers(connectionFirst: Bool) async throws {
        let retryDelay = Gate()
        defer { retryDelay.release() }
        var attempts = 0
        var delays = 0
        var active = 0
        var maximumActive = 0
        let lifecycle = DocumentReaderLifecycle(operation: {
            attempts += 1
            active += 1
            maximumActive = max(maximumActive, active)
            await Task.yield()
            active -= 1
            return false
        }, pause: { delays += 1; await retryDelay.wait() })
        lifecycle.request()
        try await eventually { attempts == 1 && active == 0 }
        lifecycle.connectionChanged(.reconnecting)
        if connectionFirst {
            lifecycle.connectionChanged(.connected)
            lifecycle.readerChanged(.disconnected)
        } else {
            lifecycle.readerChanged(.disconnected)
            lifecycle.connectionChanged(.connected)
        }
        try await eventually { delays == 1 }
        retryDelay.release()
        try await eventually { attempts == 2 && active == 0 }
        await lifecycle.stop()
        XCTAssertEqual(attempts, 2)
        XCTAssertEqual(maximumActive, 1)
    }

    @MainActor
    func testBusyReloadAndRecoveryKeepOnlyOnePendingOpen() async throws {
        let firstOpen = Gate()
        defer { firstOpen.release() }
        var attempts = 0
        var active = 0
        var maximumActive = 0
        let lifecycle = DocumentReaderLifecycle(operation: {
            attempts += 1
            active += 1
            maximumActive = max(maximumActive, active)
            defer { active -= 1 }
            if attempts == 1 { await firstOpen.wait() }
            return false
        }, pause: { await Task.yield() })
        lifecycle.request()
        try await eventually { attempts == 1 }
        for _ in 0..<100 {
            lifecycle.connectionChanged(.connected)
            lifecycle.readerChanged(.disconnected)
            lifecycle.request() // The same entry used by the actual Reload button.
        }
        XCTAssertEqual(attempts, 1)
        firstOpen.release()
        try await eventually { attempts == 2 && active == 0 }
        await lifecycle.stop()
        XCTAssertEqual(attempts, 2)
        XCTAssertEqual(maximumActive, 1)
    }

    @MainActor
    func testCloseCancelsPendingRetryAndCannotReopen() async throws {
        var attempts = 0
        var delaying = false
        let lifecycle = DocumentReaderLifecycle(operation: {
            attempts += 1
            return true
        }, pause: {
            delaying = true
            try await Task.sleep(for: .seconds(1))
        })
        lifecycle.request()
        try await eventually { delaying }
        await lifecycle.stop()
        lifecycle.request()
        lifecycle.connectionChanged(.connected)
        lifecycle.readerChanged(.disconnected)
        await Task.yield()
        XCTAssertEqual(attempts, 1)
    }
}
