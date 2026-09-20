import AsterFfiApple
import SwiftUI

@MainActor
struct DocumentView: View {
    @ObservedObject var model: DocumentModel
    @FocusState private var focused: DocumentField?

    var body: some View {
        NavigationStack {
            Form {
                Section {
                    Text(model.lifecycle)
                        .accessibilityIdentifier("aster.lifecycle")
                    if let error = model.hostError {
                        Text(error).foregroundStyle(.red).textSelection(.enabled)
                            .accessibilityIdentifier("aster.host-error")
                    }
                    if let error = model.state?.error {
                        Text("\(error.code): \(error.message)").foregroundStyle(.red)
                    }
                    HStack {
                        Button("Open") { model.setActive(true) }
                            .disabled(model.isOpen || model.transitioning)
                            .accessibilityIdentifier("aster.open")
                        Button("Close") { focused = nil; model.setActive(false) }
                            .disabled(!model.isOpen || model.transitioning)
                            .accessibilityIdentifier("aster.close")
                    }
                }
                Section("Saved document") {
                    Text(model.state?.metadata?.title ?? "Loading title…")
                        .font(.headline).textSelection(.enabled)
                        .accessibilityIdentifier("aster.saved.title")
                    if model.state?.body?.availability == .ready, let text = model.state?.body?.text {
                        Text(text.isEmpty ? "Empty document" : text)
                            .textSelection(.enabled)
                            .accessibilityLabel(text.isEmpty ? "Empty document" : text)
                            .accessibilityIdentifier("aster.saved.body")
                    } else {
                        Text("Document body is not available yet").foregroundStyle(.secondary)
                            .accessibilityIdentifier("aster.body-unavailable")
                    }
                }
                ForEach(DocumentField.allCases) { field in
                    editor(field)
                }
                Section("Storage details") {
                    Text(model.fixture).accessibilityIdentifier("aster.fixture")
                    Text(model.state?.identity.itemId ?? "No document")
                        .font(.caption.monospaced()).textSelection(.enabled)
                        .accessibilityIdentifier("aster.item-id")
                    Text(model.state.map { String(describing: $0.phase) } ?? "closed")
                        .accessibilityIdentifier("aster.phase")
                    Text(model.state?.body.map { String(describing: $0.availability) } ?? "notLoaded")
                        .accessibilityIdentifier("aster.availability")
                }
            }
            .buttonStyle(.borderless)
            .navigationTitle("Aster")
            .toolbar {
                ToolbarItemGroup(placement: .keyboard) {
                    Spacer()
                    Button("Done") { focused = nil }
                        .accessibilityIdentifier("aster.keyboard.done")
                }
            }
        }
    }

    @ViewBuilder
    private func editor(_ field: DocumentField) -> some View {
        Section(field == .title ? "Edit title" : "Edit body") {
            let binding = Binding(get: { model.value(field) }, set: { model.setValue($0, for: field) })
            if field == .title {
                TextField("Title", text: binding).focused($focused, equals: field)
                    .disabled(!model.canEdit(field))
                    .accessibilityIdentifier("aster.title.input")
            } else {
                TextEditor(text: binding).frame(minHeight: 140)
                    .focused($focused, equals: field)
                    .disabled(!model.canEdit(field))
                    .accessibilityLabel("Document body")
                    .accessibilityIdentifier("aster.body.input")
            }
            HStack {
                Button("Save") { focused = nil; model.save(field) }
                    .disabled(!model.canEdit(field) || model.editor(field).draft == nil)
                    .accessibilityIdentifier("aster.\(field.rawValue).save")
                Button("Use latest") { model.useLatest(field) }
                    .disabled(!model.canEdit(field))
                    .accessibilityIdentifier("aster.\(field.rawValue).latest")
                Button("Clear draft") { model.setValue("", for: field) }
                    .disabled(!model.canEdit(field))
                    .accessibilityIdentifier("aster.\(field.rawValue).clear")
                if model.canRetry(field) {
                    Button("Retry original") { model.retry(field) }
                        .accessibilityIdentifier("aster.\(field.rawValue).retry")
                }
            }
            if let save = model.saveState(field) {
                Text("\(String(describing: save.outcome)) · pending=\(save.pending)")
                    .font(.caption).accessibilityIdentifier("aster.\(field.rawValue).outcome")
                if let receipt = save.receipt {
                    Text("durable=\(receipt.durable) applied=\(receipt.applied)")
                        .font(.caption).accessibilityIdentifier("aster.\(field.rawValue).receipt")
                }
                if let error = save.error { Text(error.message).foregroundStyle(.red) }
            }
        }
    }
}
