import AsterFfiApple
import SwiftUI

@MainActor
struct ConnectionView: View {
    @ObservedObject var model: DocumentModel

    var body: some View {
        VStack(alignment: .leading, spacing: 8) {
            Label(status, systemImage: model.connection?.phase == .connected ? "network" : "internaldrive")
                .font(.subheadline).accessibilityIdentifier("aster.connection.status")
            Text(model.lifecycle).font(.caption).foregroundStyle(.secondary)
                .accessibilityIdentifier("aster.lifecycle")
            if let error = model.connection?.error {
                Text(error.message).font(.caption).foregroundStyle(.orange)
            }
            if let error = model.discoveryError { Text(error).font(.caption).foregroundStyle(.orange) }
            if let error = model.hostError { Text(error).font(.caption).foregroundStyle(.red) }
            HStack {
                Button("Open") { model.setActive(true) }.disabled(model.isOpen || model.transitioning)
                    .accessibilityIdentifier("aster.open")
                Button("Close") { model.setActive(false) }.disabled(!model.isOpen || model.transitioning)
                    .accessibilityIdentifier("aster.close")
            }.buttonStyle(.borderless)
        }.padding(.vertical, 4)
    }

    private var status: String {
        guard let connection = model.connection else { return model.isOpen ? "Connecting" : "Library closed" }
        switch connection.phase {
        case .localOnly: return "Local cache"
        case .connecting: return "Connecting"
        case .reconnecting: return "Reconnecting"
        case .closed: return "Connection closed"
        case .failed: return "Connection error"
        case .connected:
            switch connection.route {
            case .daemon: return "Connected to this computer"
            case .lan: return "Connected over local network"
            case .cloud: return "Connected through cloud"
            case .localCache: return "Local cache"
            }
        }
    }
}
