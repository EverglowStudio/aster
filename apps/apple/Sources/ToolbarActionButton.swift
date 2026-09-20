import SwiftUI

#if targetEnvironment(macCatalyst)
import UIKit
#endif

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
        #if targetEnvironment(macCatalyst)
        CatalystToolbarButton(title: title, systemImage: systemImage, isEnabled: !isDisabled,
                              accessibilityIdentifier: accessibilityIdentifier, action: action)
        #else
        Button(action: action) {
            if let systemImage {
                Label(title, systemImage: systemImage)
            } else {
                Text(title)
            }
        }
        .disabled(isDisabled)
        .accessibilityIdentifier(accessibilityIdentifier)
        #endif
    }
}

#if targetEnvironment(macCatalyst)
@MainActor
private struct CatalystToolbarButton: UIViewRepresentable {
    let title: String
    let systemImage: String?
    let isEnabled: Bool
    let accessibilityIdentifier: String
    let action: @MainActor () -> Void

    func makeUIView(context: Context) -> ToolbarButtonHost {
        let host = ToolbarButtonHost(frame: .zero)
        updateUIView(host, context: context)
        return host
    }

    func updateUIView(_ host: ToolbarButtonHost, context: Context) {
        host.update(title: title, systemImage: systemImage, isEnabled: isEnabled,
                    accessibilityIdentifier: accessibilityIdentifier, action: action)
    }

    func sizeThatFits(_ proposal: ProposedViewSize, uiView: ToolbarButtonHost, context: Context) -> CGSize? {
        uiView.intrinsicContentSize
    }

    static func dismantleUIView(_ host: ToolbarButtonHost, coordinator: ()) {
        host.dismantle()
    }
}

/// Own an actual UIKit subtree. A SwiftUI layout around Button still let Catalyst
/// extract a native toolbar button and leave constraints attached after replacing it.
@MainActor
private final class ToolbarButtonHost: UIView {
    private let button = UIButton(type: .system)
    private var action: (@MainActor () -> Void)?

    override init(frame: CGRect) {
        super.init(frame: frame)
        button.translatesAutoresizingMaskIntoConstraints = false
        addSubview(button)
        NSLayoutConstraint.activate([
            button.leadingAnchor.constraint(equalTo: leadingAnchor),
            button.trailingAnchor.constraint(equalTo: trailingAnchor),
            button.topAnchor.constraint(equalTo: topAnchor),
            button.bottomAnchor.constraint(equalTo: bottomAnchor),
        ])
        button.addTarget(self, action: #selector(invoke), for: .primaryActionTriggered)
    }

    required init?(coder: NSCoder) { return nil }

    override var intrinsicContentSize: CGSize {
        let size = button.intrinsicContentSize
        return CGSize(width: max(32, size.width), height: max(32, size.height))
    }

    func update(title: String, systemImage: String?, isEnabled: Bool,
                accessibilityIdentifier: String, action: @escaping @MainActor () -> Void) {
        self.action = action
        var configuration = UIButton.Configuration.plain()
        if let systemImage {
            configuration.image = UIImage(systemName: systemImage)
        } else {
            configuration.title = title
        }
        button.configuration = configuration
        button.isEnabled = isEnabled
        button.accessibilityLabel = title
        button.accessibilityIdentifier = accessibilityIdentifier
        invalidateIntrinsicContentSize()
    }

    func dismantle() {
        button.isEnabled = false
        button.removeTarget(self, action: #selector(invoke), for: .primaryActionTriggered)
        action = nil
    }

    @objc private func invoke() {
        guard button.isEnabled else { return }
        action?()
    }
}
#endif
