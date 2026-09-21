import AsterFfiApple

/// Only the complete Rust snapshot grants live controls. Route, peer service and
/// execution generations are separate identities; never substitute one for another.
func currentLiveObservation(_ snapshot: ChatCommandRuntimeSnapshot) -> ChatRuntimeLive? {
    guard !snapshot.closed, snapshot.failure == nil, snapshot.observationError == nil,
          snapshot.route.phase == .connected, snapshot.route.route != nil,
          let live = snapshot.live, live.routeGeneration == snapshot.route.generation,
          !live.observation.state.closed, live.observation.state.failure == nil else { return nil }
    return live
}

func hasLiveRequest(_ request: ChatPendingRequest, in live: ChatRuntimeLive?) -> Bool {
    guard let live, request.token.generation == live.observation.generation else { return false }
    return live.observation.requests.contains {
        $0.token == request.token && $0.conversationId == request.conversationId && !$0.responding
    }
}

func outboxDeliveryLabel(_ value: ChatOutboxDelivery) -> String {
    switch value {
    case .pending: return "Saved locally; awaiting delivery"
    case .attempted: return "Delivery started; awaiting facts"
    case .inputNotReady: return "Control not accepted yet; waiting for its exact input body"
    case .uncertain: return "Delivery result unknown; checking original command facts"
    case .failed: return "Local delivery failed"
    }
}

func outboxPayloadLabel(_ value: ChatPayloadAvailability) -> String {
    switch value {
    case .preparing: return "Intent saved locally; preparing the conversation or input"
    case .retained: return "Original command saved for delivery and recovery"
    case .notRetained: return "Response payload is not stored on this device. Its absence is not an execution result."
    case .released: return "Local payload released; command identity and receipts retained"
    }
}

func commandRouteLabel(_ route: ChatCommandRoute) -> String {
    switch route.route {
    case .lan?: return "LAN connection"
    case .cloud?: return "Cloud connection"
    case .daemon?: return "Local daemon"
    case .localCache?: return "Local cache"
    case nil: return "No active route"
    }
}
