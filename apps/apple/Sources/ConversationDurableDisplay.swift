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

func commandStatusLabel(_ value: ChatCommandStatus) -> String {
    switch value {
    case .queued: return "Queued by execution owner"
    case .waitingForInput: return "Accepted by execution owner; waiting for the exact input body"
    case .waitingForProject: return "Waiting for the execution project"
    case .dispatching: return "Dispatching to Codex"
    case .running: return "Running"
    case .waitingForUser: return "Waiting for approval or answers"
    case .awaitingResolution: return "Waiting for the execution owner to confirm the response"
    case .completed: return "Completed"
    case .cancelled: return "Cancelled"
    case .failed: return "Failed"
    case .withdrawn: return "Withdrawn by execution owner"
    case .outcomeUnknown: return "Outcome unknown — check with execution owner"
    }
}

func deliveryLabel(_ value: ChatDeliveryPhase) -> String {
    switch value {
    case .prepared: return "Prepared; delivery not acknowledged"
    case .submitting: return "Submitting; receipt pending"
    case .relayAccepted: return "Accepted by relay"
    case .ownerObserved: return "Execution owner receipt received"
    case .outcomeUnknown: return "Delivery outcome unknown"
    case .failed: return "Delivery failed"
    }
}

func withdrawalLabel(_ value: ChatWithdrawalState) -> String {
    switch value {
    case .notRequested: return "No withdrawal requested"
    case .awaitingOwner: return "Withdrawal pending owner confirmation"
    case .withdrawn: return "Owner confirmed withdrawal"
    case .tooLate: return "Too late to withdraw; execution had already started"
    }
}

func requestID(_ id: ChatRequestId) -> String {
    switch id {
    case let .string(value): return "string: \(value)"
    case let .integer(value): return "integer: \(value)"
    }
}
