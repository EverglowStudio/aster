import AsterFfiApple
import SwiftUI

@MainActor
struct ConversationCommandView: View {
    @ObservedObject var commands: ConversationCommands
    let conversationID: String?
    @State private var request: ChatPendingRequest?
    @Environment(\.dismiss) private var dismiss

    var body: some View {
        NavigationStack {
            List {
                if let error = commands.error { Section { Text(error).foregroundStyle(.red).textSelection(.enabled) } }
                if let error = commands.cleanupError { Section("Cleanup") { Text(error).foregroundStyle(.red) } }
                if let id = commands.unconfirmedCommandID {
                    Section("Unconfirmed local submission") {
                        Text(id).font(.caption).textSelection(.enabled)
                        Text("The observation ended without a durable result. Checking this identity does not resend it; an absent row does not prove the owner did not execute.")
                        Button("Check original command") { commands.checkUnconfirmedCommand() }
                            .disabled(commands.busy || !commands.available)
                        Button("Dismiss submission notice") { commands.dismissSubmissionNotice() }.disabled(commands.busy)
                    }
                }
                Section("Requests") {
                    ForEach(commands.requests.filter { conversationID == nil || $0.conversationId == conversationID }, id: \.token) { value in
                        Button { request = value } label: {
                            VStack(alignment: .leading) {
                                Text(requestTitle(value.content))
                                Text("Turn \(value.token.turnId)").font(.caption)
                            }
                        }.accessibilityIdentifier("aster.chat.request.\(value.token.ordinal)")
                    }
                }
                durableSections
            }
            .navigationTitle("Execution controls")
            #if targetEnvironment(macCatalyst)
            .toolbar(.hidden, for: .navigationBar)
            #else
            .toolbar {
                ToolbarItem(placement: .primaryAction) {
                    ToolbarActionButton("Refresh", systemImage: "arrow.clockwise",
                        isDisabled: !commands.available || commands.refreshing,
                        accessibilityIdentifier: "aster.chat.commands.refresh") { commands.refresh() }
                }
                ToolbarItem(placement: .confirmationAction) {
                    ToolbarActionButton("Done", accessibilityIdentifier: "aster.chat.commands.done") { dismiss() }
                }
            }
            #endif
            .sheet(isPresented: Binding(get: { request != nil }, set: { if !$0 { request = nil } })) {
                if let request {
                    ConversationRequestView(commands: commands, request: request).id(request.token)
                        #if targetEnvironment(macCatalyst)
                        .toolbar(.hidden, for: .navigationBar)
                        .safeAreaInset(edge: .top) {
                            HStack {
                                Text("Codex request").font(.headline)
                                Spacer()
                                ToolbarActionButton("Done", accessibilityIdentifier: "aster.chat.request.done") { self.request = nil }
                            }.padding().background(.bar)
                        }
                        #endif
                }
            }
            .onReceive(commands.$requests) { current in
                if let selected = request, !current.contains(where: {
                    $0.token == selected.token && $0.conversationId == selected.conversationId
                }) { request = nil }
            }
            .onChange(of: commands.runtimeSnapshot?.route.generation) { _ in
                request = nil
            }
        }
        #if targetEnvironment(macCatalyst)
        .safeAreaInset(edge: .top) {
            HStack {
                Text("Execution controls").font(.headline)
                Spacer()
                ToolbarActionButton("Refresh", systemImage: "arrow.clockwise",
                                    isDisabled: !commands.available || commands.refreshing,
                                    accessibilityIdentifier: "aster.chat.commands.refresh") { commands.refresh() }
                ToolbarActionButton("Done", accessibilityIdentifier: "aster.chat.commands.done") { dismiss() }
            }
            .padding().background(.bar)
            .disabled(request != nil)
        }
        #endif
    }

    @ViewBuilder private var durableSections: some View {
        if let snapshot = commands.runtimeSnapshot {
            Section("Command connection") {
                Text(commandRouteLabel(snapshot.route))
                    .accessibilityIdentifier("aster.chat.route")
                Text("Execution computer: \(snapshot.route.targetNodeId)").font(.caption)
                if let connected = snapshot.route.connectedNodeId {
                    Text("Connected node: \(connected)").font(.caption)
                }
                if let error = snapshot.route.error {
                    if snapshot.route.phase == .connected {
                        Text("Previous connection attempt: \(error.message)").foregroundStyle(.secondary)
                    } else {
                        Text(error.message).foregroundStyle(.orange)
                    }
                }
                if let error = snapshot.observationError { Text("Live observation: \(error.message)").foregroundStyle(.orange) }
                if let error = snapshot.failure { Text("Command runtime: \(error.message)").foregroundStyle(.red) }
                if snapshot.closed { Text("Command runtime closed.").foregroundStyle(.orange) }
                if commands.liveObservation == nil {
                    Text("Live turn controls and requests are unavailable.")
                        .font(.caption).accessibilityIdentifier("aster.chat.live.unavailable")
                    if commands.available {
                        Text(snapshot.route.route == .daemon ? "New submissions require the original local daemon." : "New tasks and normal messages can still be saved locally.").font(.caption)
                    }
                }
            }
        }
        Section("Saved commands · current page") {
            // Preparing legitimately has no conversation ID yet. Keep those
            // visible without assigning them to the selected conversation.
            ForEach(commands.outbox.filter {
                conversationID == nil || $0.conversationId == nil || $0.conversationId == conversationID
            }, id: \.commandId) { entry in
                VStack(alignment: .leading, spacing: 8) {
                    Text(entry.commandId).font(.caption).textSelection(.enabled)
                    Text(outboxPayloadLabel(entry.payload)).font(.caption)
                    // Delivery records an earlier attempt once an owner receipt or
                    // withdrawal intent exists; do not present it as current waiting.
                    if entry.owner == nil && !entry.withdrawRequested {
                        Text(outboxDeliveryLabel(entry.delivery))
                            .accessibilityIdentifier("aster.chat.outbox.delivery.\(entry.commandId)")
                    }
                    if entry.conversationId == nil { Text("No conversation identity recorded yet.").font(.caption) }
                    if let relay = entry.relay {
                        Text(relay.withdrawn ? "Relay stopped forwarding this command." : "Relay accepted this command for delivery.")
                            .font(.caption)
                        Text("Relay receipt revision \(relay.revision)").font(.caption)
                        if relay.acknowledgedRevision > 0 {
                            Text("The target acknowledged relay revision \(relay.acknowledgedRevision). This is not an execution result.").font(.caption)
                        } else {
                            Text("No target relay acknowledgement recorded.").font(.caption)
                        }
                    }
                    if entry.withdrawRequested {
                        Text("Withdrawal requested locally; only the owner can confirm its outcome.")
                            .foregroundStyle(.orange)
                    }
                    if let withdrawal = entry.withdrawal {
                        Text(withdrawal.tooLate ? "Owner reported too late to withdraw." : "Owner confirmed withdrawal.")
                            .accessibilityIdentifier("aster.chat.outbox.withdrawal.\(entry.commandId)")
                        Text("Original decision receipt · revision \(withdrawal.receipt.revision): \(commandStatusLabel(withdrawal.receipt.status))").font(.caption)
                    }
                    if let owner = entry.owner {
                        Text("Latest owner result · revision \(owner.revision)").font(.caption)
                        receiptContent(owner)
                    }
                    if let error = entry.error { Text("Last local delivery error · \(error.code): \(error.message)").foregroundStyle(.orange) }
                    if !entry.withdrawRequested {
                        Button("Request withdrawal") { commands.withdraw(id: entry.commandId) }
                            .disabled(commands.busy || !commands.available)
                            .buttonStyle(.borderless)
                    }
                }
            }
            if commands.hasMoreReceipts {
                Button("Next saved command page") { commands.nextReceipts() }
                    .disabled(commands.refreshing || !commands.available)
            }
            if commands.refreshing { ProgressView("Reading saved command facts") }
            Text("Saved commands continue delivery and recovery while the library is open. Closing this view does not withdraw them.")
                .font(.caption).foregroundStyle(.secondary)
        }
        if commands.runtimeSnapshot?.route.route == .daemon {
            Section("Execution owner · current page") {
                // Local entries on this page already display their owner result.
                // Other clients' commands have no local delivery or withdrawal intent.
                ForEach(commands.ownerReceipts.filter { receipt in
                    (conversationID == nil || receipt.conversationId == conversationID)
                        && !commands.outbox.contains { $0.commandId == receipt.commandId }
                }, id: \.commandId) { receipt in
                    VStack(alignment: .leading, spacing: 8) {
                        Text(receipt.commandId).font(.caption).textSelection(.enabled)
                        receiptContent(receipt)
                    }
                }
                if commands.hasMoreOwnerReceipts {
                    Button("Next owner receipt page") { commands.nextOwnerReceipts() }
                        .disabled(commands.refreshing || !commands.available)
                }
            }
        }
    }

    @ViewBuilder private func receiptContent(_ receipt: ChatReceipt) -> some View {
        Text(commandStatusLabel(receipt.status)).accessibilityIdentifier("aster.chat.owner.\(receipt.commandId)")
        if let failure = receipt.failure {
            Text(failure == .staleControl ? "Expired control: it was not applied to a newer turn or request." : "Failure: \(String(describing: failure))")
                .foregroundStyle(.red)
        }
        if receipt.publicationPending { Text("Execution facts are saved; message publication is still pending.").font(.caption) }
        if let target = controlTarget(receipt), let conversation = receipt.conversationId {
            Text("Turn \(target.turnId)").font(.caption).textSelection(.enabled)
            if conversation == conversationID {
                Button("Supplement this turn") { commands.steerTarget = target; dismiss() }.disabled(!commands.canControl(target))
                    .buttonStyle(.borderless)
            }
            Button("Stop this turn") { commands.stop(conversation: conversation, target: target) }
                .disabled(!commands.canControl(target)).accessibilityIdentifier("aster.chat.stop.\(receipt.commandId)")
                .buttonStyle(.borderless)
        }
        if receipt.status == .outcomeUnknown || receipt.status == .awaitingResolution {
            Text("Do not start a replacement turn to retry this result. Ask the owner to reconcile it.").font(.caption)
            if commands.runtimeSnapshot?.route.route == .daemon, let conversation = receipt.conversationId {
                Button("Reconcile original thread") { commands.reconcile(conversation: conversation) }
                    .disabled(commands.busy || !commands.available)
                    .accessibilityIdentifier("aster.chat.reconcile.\(receipt.commandId)")
                    .buttonStyle(.borderless)
            } else {
                Button("Refresh original command facts") { commands.refresh() }
                    .disabled(commands.busy || !commands.available)
                    .buttonStyle(.borderless)
            }
        }
    }
}

func controlTarget(_ receipt: ChatReceipt) -> ChatTurnTarget? {
    guard receipt.status == .running || receipt.status == .waitingForUser,
          let generation = receipt.generation, let thread = receipt.threadId, let turn = receipt.turnId else { return nil }
    return ChatTurnTarget(generation: generation, threadId: thread, turnId: turn)
}

func commandStatusLabel(_ value: ChatCommandStatus) -> String {
    switch value {
    case .queued: return "Queued by execution owner"
    case .waitingForInput: return "Accepted by execution owner; waiting for the exact input body"
    case .waitingForProject: return "Waiting for the execution project"
    case .dispatching: return "Dispatching to Codex"
    case .running: return "Running"
    case .waitingForUser: return "Waiting for approval or answers"
    case .awaitingResolution: return "Awaiting reconciliation"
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

func requestTitle(_ value: ChatRequestContent) -> String {
    switch value {
    case .commandApproval: return "Approve command"
    case .fileChangeApproval: return "Approve file changes"
    case .permissionsApproval: return "Approve permissions"
    case .userInput: return "Answer questions"
    }
}
