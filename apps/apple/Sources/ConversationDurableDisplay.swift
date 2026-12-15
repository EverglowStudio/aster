import AsterFfiApple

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
