import SwiftUI

@MainActor
struct ToolbarActionButton: View {
    let title: String
    let systemImage: String?
    let isDisabled: Bool
    let accessibilityIdentifier: String
    let action: @MainActor () -> Void

    init(_ title: String, systemImage: String? = nil, isDisabled: Bool = false,
         accessibilityIdentifier: String, action: @escaping @MainActor () -> Void) {
        self.title = title
        self.systemImage = systemImage
        self.isDisabled = isDisabled
        self.accessibilityIdentifier = accessibilityIdentifier
        self.action = action
    }

    var body: some View {
        Button(action: action) {
            if let systemImage {
                Label(title, systemImage: systemImage)
            } else {
                Text(title)
            }
        }
        .disabled(isDisabled)
        .accessibilityIdentifier(accessibilityIdentifier)
    }
}
