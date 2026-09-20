import AsterFfiApple
import SwiftUI

func sourceStatus(_ status: LibrarySourceStatus, _ problem: LibrarySourceProblem?) -> String {
    switch status {
    case .ready: return "Published"
    case .missing: return "Source missing"
    case .deselected: return "Publication stopped"
    case .failed:
        let reason: String
        switch problem {
        case .permissionDenied: reason = "Source access denied"
        case .symlink: reason = "Symbolic link excluded"
        case .notRegular: reason = "Source is not a regular file"
        case .invalidUtf8: reason = "Source is not UTF-8 text"
        case .binary: reason = "Binary source excluded"
        case .tooLarge: reason = "Source exceeds publication limit"
        case .unstable: reason = "Source changed while reading"
        case .depthLimit: reason = "Directory depth limit reached"
        case .invalidPath: reason = "Source path is invalid"
        case .io, nil: reason = "Source could not be read"
        }
        return reason
    }
}

@MainActor
struct SourceManagementView: View {
    @ObservedObject var model: DocumentModel
    @Environment(\.dismiss) private var dismiss
    #if targetEnvironment(macCatalyst)
    @State private var sourcePicker: SourcePickerKind?
    #endif

    var body: some View {
        NavigationStack {
            List {
                #if targetEnvironment(macCatalyst)
                Section {
                    Button("Choose a file…") { sourcePicker = .file }
                        .disabled(!model.canManageSources || model.changingSources)
                        .accessibilityIdentifier("aster.sources.choose")
                    Button("Choose a folder…") { sourcePicker = .folder }
                        .disabled(!model.canManageSources || model.changingSources)
                        .accessibilityIdentifier("aster.sources.choose-folder")
                    Text("Publish UTF-8 Markdown and text. The Aster daemon checks its own access before retaining the selection.")
                        .font(.caption).foregroundStyle(.secondary)
                }
                Section("Selected sources") {
                    ForEach(model.selections.filter(\.selected), id: \.id) { selection in
                        HStack {
                            VStack(alignment: .leading) {
                                Text(selection.relativePath.isEmpty ? "Entire selected folder" : selection.relativePath)
                                Text(model.projects.first(where: { $0.projectId == selection.projectId })?.title ?? "Project")
                                    .font(.caption).foregroundStyle(.secondary)
                            }
                            Spacer()
                            Button("Stop publishing") { model.deselect(selection) }
                                .disabled(model.changingSources || !model.canManageSources)
                        }
                    }
                    Text("Stopping publication leaves the original files and already published history intact.")
                        .font(.caption).foregroundStyle(.secondary)
                }
                if let project = model.project {
                    Section("Source status · \(project.title)") {
                        ForEach(model.localSources, id: \.sourceId) { source in
                            VStack(alignment: .leading, spacing: 4) {
                                Text(source.relativePath)
                                Text(sourceStatus(source.status, source.problem)).font(.caption)
                                    .foregroundStyle(source.status == .ready ? Color.secondary : .orange)
                                if source.itemId == nil { Text("No published document yet").font(.caption).foregroundStyle(.secondary) }
                            }
                        }
                        if model.localCursor != nil {
                            Button("Next source statuses") { model.nextLocalSources() }.disabled(model.loading)
                        }
                    }
                }
                #else
                Text("Sources are selected on your Mac. Documents on this device are read only.")
                #endif
                if model.changingSources { ProgressView("Updating source selection") }
                if let error = model.hostError { Text(error).foregroundStyle(.red) }
            }
            .navigationTitle("Sources")
            #if targetEnvironment(macCatalyst)
            .toolbar(.hidden, for: .navigationBar)
            #else
            .toolbar {
                ToolbarItem(id: "aster.sources.done", placement: .confirmationAction) {
                    ToolbarActionButton("Done", accessibilityIdentifier: "aster.sources.done") { dismiss() }
                }
                ToolbarItem(id: "aster.sources.refresh", placement: .primaryAction) {
                    ToolbarActionButton("Refresh", isDisabled: model.loading || !model.isOpen,
                                        accessibilityIdentifier: "aster.sources.refresh") { model.refresh() }
                }
            }
            #endif
        }.frame(minWidth: 320, minHeight: 400)
        #if targetEnvironment(macCatalyst)
        // A sheet may share the presenting scene, whose titlebar is outside this modal content.
        .safeAreaInset(edge: .top) {
            HStack {
                Text("Sources").font(.headline)
                Spacer()
                ToolbarActionButton("Refresh", isDisabled: model.loading || !model.isOpen,
                                    accessibilityIdentifier: "aster.sources.refresh") { model.refresh() }
                ToolbarActionButton("Done", accessibilityIdentifier: "aster.sources.done") { dismiss() }
            }
            .padding().background(.bar)
            .disabled(sourcePicker != nil)
        }
        .sheet(item: $sourcePicker) { kind in
            SourcePicker(kind: kind, onCompletion: finishSourceSelection)
        }
        #endif
    }

    #if targetEnvironment(macCatalyst)
    private func finishSourceSelection(_ result: SourcePicker.Outcome) {
        sourcePicker = nil
        switch result {
        case let .selected(url): model.publish(url)
        case .cancelled: break
        case .failed: model.reportPickerFailure()
        }
    }
    #endif
}
