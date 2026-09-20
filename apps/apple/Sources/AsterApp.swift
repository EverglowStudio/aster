import SwiftUI

@main
@MainActor
struct AsterApp: App {
    @StateObject private var model = DocumentModel()
    @Environment(\.scenePhase) private var scenePhase

    var body: some Scene {
        WindowGroup {
            DocumentView(model: model)
                .task { model.setActive(scenePhase == .active) }
                .onChange(of: scenePhase) { phase in
                    if phase == .active { model.setActive(true) }
                    if phase == .background { model.setActive(false) }
                }
        }
    }
}
