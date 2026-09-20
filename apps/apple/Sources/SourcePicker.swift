#if targetEnvironment(macCatalyst)
import SwiftUI
import UIKit
import UniformTypeIdentifiers

enum SourcePickerKind: String, Identifiable {
    case file, folder
    var id: Self { self }
}

@MainActor
struct SourcePicker: UIViewControllerRepresentable {
    enum Outcome {
        case selected(URL)
        case cancelled
        case failed
    }

    let kind: SourcePickerKind
    let onCompletion: @MainActor (Outcome) -> Void

    func makeUIViewController(context: Context) -> UIDocumentPickerViewController {
        let contentTypes: [UTType]
        switch kind {
        case .file: contentTypes = [.text, .plainText]
        case .folder: contentTypes = [.folder]
        }
        // Keep the selected source at its original location for daemon access.
        let picker = UIDocumentPickerViewController(forOpeningContentTypes: contentTypes, asCopy: false)
        picker.allowsMultipleSelection = false
        picker.delegate = context.coordinator
        context.coordinator.picker = picker
        return picker
    }

    func updateUIViewController(_ picker: UIDocumentPickerViewController, context: Context) {
        context.coordinator.update(onCompletion: onCompletion)
    }

    func makeCoordinator() -> Coordinator { Coordinator(onCompletion: onCompletion) }

    static func dismantleUIViewController(_ picker: UIDocumentPickerViewController, coordinator: Coordinator) {
        picker.delegate = nil
        coordinator.dismantle()
    }

    @MainActor
    final class Coordinator: NSObject, UIDocumentPickerDelegate {
        weak var picker: UIDocumentPickerViewController?
        private var onCompletion: (@MainActor (Outcome) -> Void)?
        private var finished = false

        init(onCompletion: @escaping @MainActor (Outcome) -> Void) {
            self.onCompletion = onCompletion
        }

        func update(onCompletion: @escaping @MainActor (Outcome) -> Void) {
            guard !finished else { return }
            self.onCompletion = onCompletion
        }

        func documentPicker(_ controller: UIDocumentPickerViewController, didPickDocumentsAt urls: [URL]) {
            guard controller === picker else { return }
            guard urls.count == 1, let url = urls.first else {
                finish(.failed)
                return
            }
            finish(.selected(url))
        }

        func documentPickerWasCancelled(_ controller: UIDocumentPickerViewController) {
            guard controller === picker else { return }
            finish(.cancelled)
        }

        func dismantle() {
            finished = true
            onCompletion = nil
            picker = nil
        }

        private func finish(_ outcome: Outcome) {
            guard !finished else { return }
            let callback = onCompletion
            dismantle()
            callback?(outcome)
        }
    }
}
#endif
