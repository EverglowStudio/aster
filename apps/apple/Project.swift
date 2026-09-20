import ProjectDescription

let project = Project(
    name: "Aster",
    packages: [.local(path: ".build/RustPackage")],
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
            ]),
            sources: ["Sources/**"],
            dependencies: [.package(product: "AsterFfiApple")],
            settings: .settings(base: [
                "SUPPORTS_MACCATALYST": "YES",
                "DERIVE_MACCATALYST_PRODUCT_BUNDLE_IDENTIFIER": "NO",
            ])
        ),
    ]
)
