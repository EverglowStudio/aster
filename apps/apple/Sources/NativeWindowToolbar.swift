#if targetEnvironment(macCatalyst)
import ObjectiveC
import SwiftUI
import UIKit

struct NativeToolbarAction {
    let title: String
    let systemImage: String?
    let isDisabled: Bool
    let identifier: String
    let isNavigational: Bool
    let action: @MainActor () -> Void

    init(_ title: String, systemImage: String? = nil, isDisabled: Bool = false,
         identifier: String, isNavigational: Bool = false, action: @escaping @MainActor () -> Void) {
        self.title = title
        self.systemImage = systemImage
        self.isDisabled = isDisabled
        self.identifier = identifier
        self.isNavigational = isNavigational
        self.action = action
    }
}

/// A reader contributes its action without moving renderer state out of its navigation destination.
struct NativeToolbarActionsKey: PreferenceKey {
    static var defaultValue: [NativeToolbarAction] { [] }
    static func reduce(value: inout [NativeToolbarAction], nextValue: () -> [NativeToolbarAction]) {
        value.append(contentsOf: nextValue())
    }
}

extension View {
    @MainActor
    func nativeWindowToolbar(_ title: String, isEnabled: Bool = true,
                             actions: [NativeToolbarAction]) -> some View {
        backgroundPreferenceValue(NativeToolbarActionsKey.self) { readerActions in
            NativeWindowToolbar(title: title, isEnabled: isEnabled, actions: actions + readerActions)
                .frame(width: 0, height: 0)
                .allowsHitTesting(false)
                .accessibilityHidden(true)
        }
        .transformPreference(NativeToolbarActionsKey.self) { $0 = [] }
    }
}

/// This bridge only discovers the content's actual scene; its view never enters a toolbar item.
@MainActor
private struct NativeWindowToolbar: UIViewControllerRepresentable {
    let title: String
    let isEnabled: Bool
    let actions: [NativeToolbarAction]

    func makeCoordinator() -> ToolbarScope { ToolbarScope() }

    func makeUIViewController(context: Context) -> ToolbarScopeController {
        configure(context.coordinator)
        return ToolbarScopeController(scope: context.coordinator)
    }

    func updateUIViewController(_ controller: ToolbarScopeController, context: Context) {
        configure(context.coordinator)
        controller.synchronizeWindow()
    }

    static func dismantleUIViewController(_ controller: ToolbarScopeController, coordinator: ToolbarScope) {
        controller.dismantle()
    }

    private func configure(_ scope: ToolbarScope) {
        scope.title = title
        scope.isEnabled = isEnabled
        scope.actions = actions
    }
}

@MainActor
private final class ToolbarScope: NSObject {
    weak var controller: ToolbarScopeController?
    var owner: WindowToolbarOwner?
    var title = ""
    var isEnabled = true
    var actions: [NativeToolbarAction] = []
    var appearanceOrder = 0

    var isVisible: Bool { controller?.isVisibleInHierarchy == true }

    func detach() {
        let previous = owner
        owner = nil
        previous?.remove(self)
    }
}

@MainActor
private final class ToolbarScopeController: UIViewController {
    let scope: ToolbarScope
    private var isAppeared = false
    private var isDismantled = false

    init(scope: ToolbarScope) {
        self.scope = scope
        super.init(nibName: nil, bundle: nil)
        scope.controller = self
    }

    required init?(coder: NSCoder) { return nil }

    override func loadView() {
        let probe = ToolbarWindowProbe()
        probe.controller = self
        probe.isUserInteractionEnabled = false
        view = probe
    }

    override func viewIsAppearing(_ animated: Bool) {
        super.viewIsAppearing(animated)
        isAppeared = true
        synchronizeWindow()
        scope.owner?.activate(scope)
    }

    override func viewDidAppear(_ animated: Bool) {
        super.viewDidAppear(animated)
        isAppeared = true
        synchronizeWindow()
    }

    override func viewWillDisappear(_ animated: Bool) {
        super.viewWillDisappear(animated)
        isAppeared = false
        scope.owner?.refresh()
    }

    override func viewDidDisappear(_ animated: Bool) {
        super.viewDidDisappear(animated)
        isAppeared = false
        scope.owner?.refresh()
    }

    var isVisibleInHierarchy: Bool {
        guard isAppeared, viewIfLoaded?.window != nil else { return false }
        var child: UIViewController = self
        while let parent = child.parent {
            if let tabs = parent as? UITabBarController, tabs.selectedViewController !== child { return false }
            if let navigation = parent as? UINavigationController, navigation.visibleViewController !== child { return false }
            child = parent
        }
        return true
    }

    func synchronizeWindow() {
        guard !isDismantled else { return }
        guard let scene = viewIfLoaded?.window?.windowScene, scene.titlebar != nil else {
            scope.detach()
            return
        }
        if scope.owner?.scene !== scene {
            scope.detach()
            let owner = WindowToolbarOwner.forScene(scene)
            scope.owner = owner
            owner.add(scope)
        }
        scope.owner?.refresh()
    }

    func dismantle() {
        isDismantled = true
        isAppeared = false
        scope.detach()
        scope.actions = []
    }
}

@MainActor
private final class ToolbarWindowProbe: UIView {
    weak var controller: ToolbarScopeController?

    override func didMoveToWindow() {
        super.didMoveToWindow()
        controller?.synchronizeWindow()
    }
}

/// The scene retains this owner, which retains the toolbar's weak delegate and action targets.
@MainActor
private final class WindowToolbarOwner: NSObject, NSToolbarDelegate {
    private static var associationKey: UInt8 = 0
    weak var scene: UIWindowScene?
    private let toolbar: NSToolbar
    private var scopes: [WeakScope] = []
    private weak var activeScope: ToolbarScope?
    private var appearanceOrder = 0
    private var actions: [NativeToolbarAction] = []
    private var targets: [String: ToolbarActionTarget] = [:]

    static func forScene(_ scene: UIWindowScene) -> WindowToolbarOwner {
        if let owner = objc_getAssociatedObject(scene, &associationKey) as? WindowToolbarOwner { return owner }
        let owner = WindowToolbarOwner(scene: scene)
        objc_setAssociatedObject(scene, &associationKey, owner, .OBJC_ASSOCIATION_RETAIN_NONATOMIC)
        return owner
    }

    private init(scene: UIWindowScene) {
        self.scene = scene
        // Toolbar identifiers otherwise synchronize item layouts across different windows.
        toolbar = NSToolbar(identifier: "aster.window.\(scene.session.persistentIdentifier)")
        super.init()
        toolbar.delegate = self
        toolbar.allowsUserCustomization = false
        toolbar.autosavesConfiguration = false
        toolbar.displayMode = .iconOnly
    }

    func add(_ scope: ToolbarScope) {
        scopes.append(WeakScope(scope))
    }

    func activate(_ scope: ToolbarScope) {
        appearanceOrder += 1
        scope.appearanceOrder = appearanceOrder
        refresh()
    }

    func remove(_ scope: ToolbarScope) {
        scopes.removeAll { $0.value == nil || $0.value === scope }
        if scopes.isEmpty {
            actions = []
            targets = [:]
            activeScope = nil
            toolbar.delegate = nil
            if let scene {
                if scene.titlebar?.toolbar === toolbar { scene.titlebar?.toolbar = nil }
                if let current = objc_getAssociatedObject(scene, &Self.associationKey) as? WindowToolbarOwner,
                   current === self {
                    objc_setAssociatedObject(scene, &Self.associationKey, nil, .OBJC_ASSOCIATION_RETAIN_NONATOMIC)
                }
            }
        } else {
            refresh()
        }
    }

    func refresh() {
        guard let scene, let titlebar = scene.titlebar else { return }
        let visible = scopes.compactMap(\.value).filter(\.isVisible)
        activeScope = visible.max { $0.appearanceOrder < $1.appearanceOrder }
        actions = activeScope?.actions ?? []
        targets = targets.filter { identifier, _ in actions.contains { $0.identifier == identifier } }
        for action in actions where targets[action.identifier] == nil {
            targets[action.identifier] = ToolbarActionTarget(owner: self, identifier: action.identifier)
        }
        let identifiers = itemIdentifiers
        if toolbar.items.map(\.itemIdentifier) != identifiers {
            for index in toolbar.items.indices.reversed() { toolbar.removeItem(at: index) }
            for (index, identifier) in identifiers.enumerated() { toolbar.insertItem(withItemIdentifier: identifier, at: index) }
        }
        for item in toolbar.items { configure(item) }
        if let activeScope, scene.title != activeScope.title { scene.title = activeScope.title }
        if titlebar.toolbar !== toolbar { titlebar.toolbar = toolbar }
    }

    private var itemIdentifiers: [NSToolbarItem.Identifier] {
        guard !actions.isEmpty else { return [] }
        return actions.filter(\.isNavigational).map { NSToolbarItem.Identifier($0.identifier) }
            + [.flexibleSpace]
            + actions.filter { !$0.isNavigational }.map { NSToolbarItem.Identifier($0.identifier) }
    }

    func toolbarDefaultItemIdentifiers(_ toolbar: NSToolbar) -> [NSToolbarItem.Identifier] { itemIdentifiers }
    func toolbarAllowedItemIdentifiers(_ toolbar: NSToolbar) -> [NSToolbarItem.Identifier] { itemIdentifiers }

    func toolbar(_ toolbar: NSToolbar, itemForItemIdentifier identifier: NSToolbarItem.Identifier,
                 willBeInsertedIntoToolbar flag: Bool) -> NSToolbarItem? {
        guard actions.contains(where: { $0.identifier == identifier.rawValue }) else { return nil }
        let item = NSToolbarItem(itemIdentifier: identifier)
        configure(item)
        return item
    }

    private func configure(_ item: NSToolbarItem) {
        guard let action = actions.first(where: { $0.identifier == item.itemIdentifier.rawValue }) else { return }
        item.label = action.title
        item.paletteLabel = action.title
        item.title = action.title
        item.toolTip = action.title
        item.accessibilityLabel = action.title
        item.image = action.systemImage.flatMap { UIImage(systemName: $0) }
        item.isNavigational = action.isNavigational
        item.autovalidates = false
        item.isEnabled = activeScope?.isEnabled == true && !action.isDisabled
        item.target = targets[action.identifier]
        item.action = #selector(ToolbarActionTarget.invoke(_:))
    }

    func invoke(_ identifier: String) {
        guard scene?.titlebar?.toolbar === toolbar,
              let activeScope, activeScope.isVisible, activeScope.isEnabled,
              let action = actions.first(where: { $0.identifier == identifier }), !action.isDisabled else { return }
        action.action()
    }

    private final class WeakScope {
        weak var value: ToolbarScope?
        init(_ value: ToolbarScope) { self.value = value }
    }
}

@MainActor
private final class ToolbarActionTarget: NSObject {
    private weak var owner: WindowToolbarOwner?
    private let identifier: String

    init(owner: WindowToolbarOwner, identifier: String) {
        self.owner = owner
        self.identifier = identifier
        super.init()
    }

    // Overflow menu activation may supply a different sender than the toolbar button.
    @objc func invoke(_ sender: Any?) { owner?.invoke(identifier) }
}
#endif
