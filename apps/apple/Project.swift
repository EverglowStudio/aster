import ProjectDescription

let project = Project(
    name: "Aster",
    packages: [.local(path: ".build/RustPackage"), .local(path: ".build/WeftPeerDiscovery")],
    settings: .settings(base: [
        "SWIFT_VERSION": "6.0",
        "SWIFT_STRICT_CONCURRENCY": "complete",
        "CODE_SIGNING_ALLOWED": "NO",
        "CODE_SIGNING_REQUIRED": "NO",
    ]),
    targets: [
        .target(
            name: "Aster",
            destinations: [.iPhone, .iPad, .macCatalyst],
            product: .app,
            bundleId: "studio.everglow.aster",
            deploymentTargets: .iOS("16.0"),
            infoPlist: .extendingDefault(with: [
                "CFBundleDisplayName": "Aster",
                "UILaunchScreen": [:],
                "UIApplicationSceneManifest": ["UIApplicationSupportsMultipleScenes": false],
                "NSLocalNetworkUsageDescription": "Find your configured Aster computer and synchronize selected documents on your local network.",
                "NSBonjourServices": ["_weft-peer._tcp"],
            ]),
            sources: ["Sources/**"],
            resources: [.folderReference(path: ".build/Renderer")],
            dependencies: [.package(product: "AsterFfiApple"), .package(product: "WeftPeerDiscovery")],
            settings: .settings(base: [
                "SUPPORTS_MACCATALYST": "YES",
                "DERIVE_MACCATALYST_PRODUCT_BUNDLE_IDENTIFIER": "NO",
            ])
        ),
        .target(
            name: "AsterTests",
            destinations: [.iPhone, .iPad, .macCatalyst],
            product: .unitTests,
            bundleId: "studio.everglow.aster.tests",
            deploymentTargets: .iOS("16.0"),
            infoPlist: .default,
            sources: ["Tests/**"],
            dependencies: [.target(name: "Aster")]
        ),
    ],
    schemes: [
        .scheme(
            name: "Aster",
            shared: true,
            buildAction: .buildAction(targets: ["Aster"]),
            testAction: .targets(["AsterTests"], configuration: "Debug"),
            runAction: .runAction(configuration: "Debug", executable: "Aster")
        ),
    ]
)
