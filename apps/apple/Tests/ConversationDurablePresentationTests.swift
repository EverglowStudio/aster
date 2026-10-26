import AsterFfiApple
import Foundation
import XCTest
@testable import Aster

/// Typed presentation fixtures only; these do not establish transport or execution behavior.
final class ConversationDurablePresentationTests: XCTestCase {
    private func snapshot() -> ChatCommandRuntimeSnapshot {
        let token = ChatRequestToken(generation: "execution-generation", requestId: .integer(value: 7),
            threadId: "thread", turnId: "turn", itemId: "item", ordinal: 3)
        let request = ChatPendingRequest(conversationId: "conversation", token: token,
            content: .userInput(questions: [], autoResolutionMs: nil), responding: false)
        return ChatCommandRuntimeSnapshot(sequence: 1000,
            route: ChatCommandRoute(phase: .connected, generation: 11, targetNodeId: "original-mac",
                route: .cloud, connectedNodeId: "cloud-node", serviceGeneration: "peer-service-generation",
                error: nil, candidates: 2, attemptInFlight: false),
            live: ChatRuntimeLive(routeGeneration: 11,
                observation: ChatExecutionObservation(incarnationRevision: 40, generation: "execution-generation",
                    state: ChatExecutionChange(revision: 9, closed: false, failure: nil), requests: [request])),
            observationError: nil, failure: nil, closed: false)
    }

    func testFullCloudSnapshotKeepsThreeGenerationsAndBothNodesDistinct() throws {
        let value = snapshot()
        let live = try XCTUnwrap(currentLiveObservation(value))
        XCTAssertEqual(live.routeGeneration, value.route.generation)
        XCTAssertNotEqual(value.route.serviceGeneration, live.observation.generation)
        XCTAssertNotEqual(value.route.targetNodeId, value.route.connectedNodeId)
        XCTAssertEqual(live.observation.requests[0].token.requestId, .integer(value: 7))
        XCTAssertEqual(live.observation.requests[0].token.ordinal, 3)

        var replacement = value
        replacement.sequence += 1
        replacement.live = nil
        XCTAssertNil(currentLiveObservation(replacement), "A later full snapshot must not reuse old requests")
        replacement.live = value.live
        replacement.live?.observation.requests = []
        XCTAssertEqual(currentLiveObservation(replacement)?.observation.requests.count, 0)
    }

    func testDirectDaemonHasNoLanRouteAndRevokesRequestsOnDisconnect() throws {
        var value = snapshot()
        value.route.route = .daemon
        value.route.generation = 0
        value.route.candidates = 0
        value.route.connectedNodeId = value.route.targetNodeId
        value.route.serviceGeneration = nil
        value.live?.routeGeneration = 0
        let live = try XCTUnwrap(currentLiveObservation(value))
        let request = try XCTUnwrap(live.observation.requests.first)
        XCTAssertTrue(hasLiveRequest(request, in: live))
        XCTAssertEqual(commandRouteLabel(value.route), "Local daemon")
        value.observationError = DocumentErrorInfo(code: "Unavailable", message: "Unix disconnected")
        XCTAssertNil(currentLiveObservation(value))
        value.observationError = nil
        value.live?.observation.generation = "restarted-execution"
        XCTAssertFalse(hasLiveRequest(request, in: currentLiveObservation(value)))
    }

    func testRetiredRouteMissingRouteFailedObservationAndCloseRevokeLive() {
        var value = snapshot()
        value.route.generation += 1
        XCTAssertNil(currentLiveObservation(value))
        value = snapshot(); value.route.route = nil
        XCTAssertNil(currentLiveObservation(value))
        value = snapshot(); value.route.phase = .reconnecting
        XCTAssertNil(currentLiveObservation(value))
        value = snapshot(); value.observationError = DocumentErrorInfo(code: "Unavailable", message: "Observation ended")
        XCTAssertNil(currentLiveObservation(value))
        value = snapshot(); value.live?.observation.state.closed = true
        XCTAssertNil(currentLiveObservation(value))
        value = snapshot(); value.live?.observation.state.failure = DocumentErrorInfo(code: "Unavailable", message: "Execution stopped")
        XCTAssertNil(currentLiveObservation(value))
        value = snapshot(); value.failure = DocumentErrorInfo(code: "Internal", message: "Runtime failed")
        XCTAssertNil(currentLiveObservation(value))
        value = snapshot(); value.closed = true
        XCTAssertNil(currentLiveObservation(value))
    }

    func testAcceptedSendWaitingAndUnacceptedSteerWaitingHaveDifferentMeaning() {
        XCTAssertEqual(commandStatusLabel(.waitingForInput), "Accepted by execution owner; waiting for the exact input body")
        XCTAssertEqual(outboxDeliveryLabel(.inputNotReady), "Control not accepted yet; waiting for its exact input body")
        XCTAssertNotEqual(commandStatusLabel(.waitingForInput), outboxDeliveryLabel(.inputNotReady))
        XCTAssertTrue(outboxPayloadLabel(.notRetained).contains("not an execution result"))
        XCTAssertNotEqual(outboxDeliveryLabel(.uncertain), commandStatusLabel(.failed))
        XCTAssertNotEqual(outboxDeliveryLabel(.pending), commandStatusLabel(.queued))
    }

    func testResponseRequiresEveryFieldOfTheCurrentFullLiveToken() throws {
        var live = try XCTUnwrap(currentLiveObservation(snapshot()))
        let request = try XCTUnwrap(live.observation.requests.first)
        XCTAssertTrue(hasLiveRequest(request, in: live))
        XCTAssertFalse(hasLiveRequest(request, in: nil))
        var old = request; old.token.requestId = .string(value: "7")
        XCTAssertFalse(hasLiveRequest(old, in: live))
        old = request; old.token.generation = "other-generation"
        XCTAssertFalse(hasLiveRequest(old, in: live))
        old = request; old.token.ordinal += 1
        XCTAssertFalse(hasLiveRequest(old, in: live))
        old = request; old.token.threadId = "other-thread"
        XCTAssertFalse(hasLiveRequest(old, in: live))
        old = request; old.token.turnId = "other-turn"
        XCTAssertFalse(hasLiveRequest(old, in: live))
        old = request; old.token.itemId = "other-item"
        XCTAssertFalse(hasLiveRequest(old, in: live))
        old = request; old.conversationId = "other-conversation"
        XCTAssertFalse(hasLiveRequest(old, in: live))
        live.observation.requests[0].responding = true
        XCTAssertFalse(hasLiveRequest(request, in: live))
        live.observation.requests = []
        XCTAssertFalse(hasLiveRequest(request, in: live))
    }
}
