import AsterFfiApple
import SwiftUI
import UIKit

/// Keep UIKit's marked text, selection and first responder across streamed updates.
@MainActor
struct NativeConversationInput: UIViewRepresentable {
    @Binding var text: String
    @Binding var composing: Bool
    let onSubmit: () -> Void

    func makeCoordinator() -> Coordinator { Coordinator(self) }

    func makeUIView(context: Context) -> ConversationTextView {
        let view = ConversationTextView()
        view.font = .preferredFont(forTextStyle: .body)
        view.adjustsFontForContentSizeCategory = true
        view.backgroundColor = .secondarySystemBackground
        view.layer.cornerRadius = 10
        view.textContainerInset = UIEdgeInsets(top: 12, left: 8, bottom: 12, right: 8)
        view.accessibilityLabel = "Message draft"
        view.accessibilityIdentifier = "aster.chat.composer"
        view.delegate = context.coordinator
        view.text = text
        view.submit = onSubmit
        return view
    }

    func updateUIView(_ view: ConversationTextView, context: Context) {
        context.coordinator.parent = self
        view.submit = onSubmit
        Self.synchronize(text, with: view)
    }

    static func synchronize(_ text: String, with view: ConversationTextView) {
        // Never set text during marked-text composition, even if a Rust event refreshed the view.
        if view.markedTextRange == nil, view.text != text {
            let selection = view.selectedRange
            view.text = text
            view.selectedRange = NSRange(location: min(selection.location, text.utf16.count), length: 0)
        }
    }

    static func dismantleUIView(_ view: ConversationTextView, coordinator: Coordinator) {
        view.resignFirstResponder()
        view.delegate = nil
        view.submit = nil
    }

    @MainActor
    final class Coordinator: NSObject, UITextViewDelegate {
        var parent: NativeConversationInput
        init(_ parent: NativeConversationInput) { self.parent = parent }
        func textViewDidChange(_ textView: UITextView) {
            parent.text = textView.text
            parent.composing = textView.markedTextRange != nil
        }
        func textViewDidChangeSelection(_ textView: UITextView) {
            let marked = textView.markedTextRange != nil
            if parent.composing != marked { parent.composing = marked }
        }
        func textViewDidEndEditing(_ textView: UITextView) {
            parent.text = textView.text
            parent.composing = false
        }
    }
}

@MainActor
final class ConversationTextView: UITextView {
    var submit: (() -> Void)?
    override var keyCommands: [UIKeyCommand]? {
        [UIKeyCommand(input: "\r", modifierFlags: .command, action: #selector(submitDraft))]
    }
    @objc func submitDraft() {
        guard markedTextRange == nil else { return }
        submit?()
    }
}

@MainActor
struct ConversationComposer: View {
    @ObservedObject var commands: ConversationCommands
    let conversation: ChatConversation
    @State private var composing = false

    var body: some View {
        VStack(alignment: .leading, spacing: 8) {
            if let target = commands.steerTarget {
                HStack {
                    Text("Supplement turn \(target.turnId)").font(.caption).textSelection(.enabled)
                    Spacer()
                    Button("Use normal send") { commands.steerTarget = nil }
                }
            }
            NativeConversationInput(text: $commands.draft, composing: $composing, onSubmit: submit)
                .frame(minHeight: 88, maxHeight: 140)
            HStack {
                Text(commands.steerTarget == nil ? "New input queues with the execution owner." : "Bound to the displayed turn; late input can be rejected.")
                    .font(.caption).foregroundStyle(.secondary)
                Spacer()
                Button(commands.steerTarget == nil ? "Send" : "Supplement", action: submit)
                    .buttonStyle(.borderedProminent).disabled(!canSend)
                    .accessibilityIdentifier("aster.chat.send")
            }
        }.padding()
    }

    private var canSend: Bool {
        commands.canPrepare && !composing && !commands.draft.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty
    }
    private func submit() {
        guard canSend else { return }
        commands.send(conversation: conversation)
    }
}
