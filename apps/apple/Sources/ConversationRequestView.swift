import AsterFfiApple
import SwiftUI

@MainActor
struct ConversationRequestView: View {
    @ObservedObject var commands: ConversationCommands
    let request: ChatPendingRequest
    @State private var answers: [String: String] = [:]
    @State private var custom: Set<String> = []
    @State private var strictAutoReview = false
    @Environment(\.dismiss) private var dismiss

    private var current: ChatPendingRequest? { commands.requests.first { $0.token == request.token && $0.conversationId == request.conversationId } }
    private var live: Bool { current != nil }
    private var enabled: Bool { live && current?.responding == false && commands.canPrepare }

    var body: some View {
        NavigationStack {
            Form {
                Section {
                    Text("Turn \(request.token.turnId)").textSelection(.enabled)
                    Text("Request \(requestID(request.token.requestId)) · generation \(request.token.generation)")
                        .font(.caption).textSelection(.enabled)
                    if !live {
                        Text("This request is no longer live. Refresh controls for current requests.")
                            .foregroundStyle(.orange).accessibilityIdentifier("aster.chat.request.expired")
                    }
                    if current?.responding == true { Text("Response sent; waiting for the owner to resolve this request.").font(.caption) }
                    if let error = commands.error { Text(error).foregroundStyle(.red) }
                }
                content
            }
            .navigationTitle("Codex request")
            .toolbar {
                ToolbarItem(placement: .confirmationAction) {
                    ToolbarActionButton("Done", accessibilityIdentifier: "aster.chat.request.done") { dismiss() }
                }
            }
        }
    }

    @ViewBuilder private var content: some View {
        switch request.content {
        case let .commandApproval(_, _, reason, command, cwd, available, amendment, networkAmendments, network, permissions, fields):
            Section("Command approval") {
                if let reason { Text(reason) }
                if let command { Text(command).font(.system(.body, design: .monospaced)).textSelection(.enabled) }
                if let cwd { Text("Working directory: \(cwd)").textSelection(.enabled) }
                if let network { Text("Network: \(network.host) · \(String(describing: network.`protocol`))") }
                if let permissions { Text(permissionDescription(permissions)).textSelection(.enabled) }
                if !fields.isEmpty { Text(chatValueText(.map(fields: fields))).textSelection(.enabled) }
                ForEach(commandDecisions(available, amendment, networkAmendments), id: \.self) { decision in
                    Button(commandDecisionLabel(decision)) { commands.approve(request, response: .command(decision: decision)) }
                        .disabled(!enabled)
                }
            }
        case let .fileChangeApproval(_, reason, grantRoot):
            Section("File changes") {
                if let reason { Text(reason) }
                if let grantRoot { Text("Grant root: \(grantRoot)").textSelection(.enabled) }
                Button("Allow this change") { commands.approve(request, response: .fileChange(decision: .accept)) }.disabled(!enabled)
                Button("Allow for this session") { commands.approve(request, response: .fileChange(decision: .acceptForSession)) }.disabled(!enabled)
                Button("Decline") { commands.approve(request, response: .fileChange(decision: .decline)) }.disabled(!enabled)
                Button("Cancel request") { commands.approve(request, response: .fileChange(decision: .cancel)) }.disabled(!enabled)
            }
        case let .permissionsApproval(_, cwd, reason, permissions, environment):
            Section("Requested permissions") {
                if let reason { Text(reason) }
                Text("Working directory: \(cwd)").textSelection(.enabled)
                if let environment { Text("Environment: \(environment)") }
                Text(permissionDescription(permissions)).textSelection(.enabled)
                Toggle("Use strict automatic review", isOn: $strictAutoReview)
                Button("Grant for this turn") { commands.approve(request, response: .grantPermissions(scope: .turn, strictAutoReview: strictAutoReview)) }.disabled(!enabled)
                Button("Grant for this session") { commands.approve(request, response: .grantPermissions(scope: .session, strictAutoReview: strictAutoReview)) }.disabled(!enabled)
                Button("Decline") { commands.approve(request, response: .declinePermissions) }.disabled(!enabled)
            }
        case let .userInput(questions, autoResolutionMs):
            if let autoResolutionMs {
                Section { Text("The owner may resolve this request automatically after \(autoResolutionMs) ms. Its live state is authoritative.").font(.caption) }
            }
            ForEach(questions, id: \.id) { question in
                Section(question.header) {
                    Text(question.question)
                    if let options = question.options, !options.isEmpty, !question.isSecret {
                        ForEach(options, id: \.label) { option in
                            Button {
                                answers[question.id] = option.label
                                custom.remove(question.id)
                            } label: {
                                HStack {
                                    VStack(alignment: .leading) { Text(option.label); Text(option.description).font(.caption) }
                                    Spacer()
                                    if answers[question.id] == option.label && !custom.contains(question.id) { Image(systemName: "checkmark") }
                                }
                            }.disabled(!enabled)
                        }
                        if question.isOther {
                            Button("Other answer") { custom.insert(question.id); answers[question.id] = "" }.disabled(!enabled)
                        }
                    }
                    if question.isSecret || question.options?.isEmpty != false || custom.contains(question.id) {
                        if question.isSecret {
                            SecureField("Answer", text: answerBinding(question.id)).disabled(!enabled)
                        } else {
                            TextField("Answer", text: answerBinding(question.id), axis: .vertical).disabled(!enabled)
                        }
                    }
                }
            }
            Section {
                Button("Submit answers") {
                    commands.answer(request, answers: questions.map { ChatAnswer(questionId: $0.id, answers: [answers[$0.id] ?? ""]) })
                }.disabled(!enabled || questions.contains { (answers[$0.id] ?? "").isEmpty })
                    .accessibilityIdentifier("aster.chat.request.answer")
            }
        }
    }

    private func answerBinding(_ id: String) -> Binding<String> {
        Binding(get: { answers[id] ?? "" }, set: { answers[id] = $0 })
    }
}

func requestID(_ id: ChatRequestId) -> String {
    switch id {
    case let .string(value): return "string: \(value)"
    case let .integer(value): return "integer: \(value)"
    }
}

func commandDecisions(_ available: [ChatCommandDecision]?, _ amendment: [String]?,
                      _ network: [ChatNetworkAmendment]?) -> [ChatCommandDecision] {
    if let available { return available }
    var values: [ChatCommandDecision] = [.accept, .acceptForSession, .decline, .cancel]
    if let amendment { values.append(.acceptWithExecpolicyAmendment(amendment: amendment)) }
    for value in network ?? [] { values.append(.applyNetworkPolicyAmendment(host: value.host, allow: value.allow)) }
    return values
}

func commandDecisionLabel(_ value: ChatCommandDecision) -> String {
    switch value {
    case .accept: return "Allow once"
    case .acceptForSession: return "Allow for this session"
    case .decline: return "Decline"
    case .cancel: return "Cancel request"
    case let .acceptWithExecpolicyAmendment(amendment): return "Allow and add command policy: " + amendment.joined(separator: " ")
    case let .applyNetworkPolicyAmendment(host, allow): return "\(allow ? "Allow" : "Deny") network policy for \(host)"
    }
}

func permissionDescription(_ profile: ChatPermissionProfile) -> String {
    var lines: [String] = []
    if let network = profile.network { lines.append("Network enabled: \(network.enabled.map(String.init) ?? "unspecified")") }
    if let files = profile.fileSystem {
        for path in files.read ?? [] { lines.append("Read: \(path)") }
        for path in files.write ?? [] { lines.append("Write: \(path)") }
        for entry in files.entries ?? [] {
            let access: String
            switch entry.access { case .read: access = "Read"; case .write: access = "Write"; case .deny: access = "Deny" }
            let path: String
            switch entry.path {
            case let .path(value): path = value
            case let .globPattern(pattern): path = "Pattern: \(pattern)"
            case .root: path = "Root"
            case .minimal: path = "Minimal"
            case let .projectRoots(subpath): path = "Project roots" + (subpath.map { "/\($0)" } ?? "")
            case .tmpdir: path = "Temporary directory"
            case .slashTmp: path = "/tmp"
            case let .unknown(value, subpath): path = "Unknown path: \(value)" + (subpath.map { "/\($0)" } ?? "")
            }
            lines.append("\(access): \(path)")
        }
        if let depth = files.globScanMaxDepth { lines.append("Pattern scan depth: \(depth)") }
    }
    return lines.isEmpty ? "No additional permissions specified." : lines.joined(separator: "\n")
}
