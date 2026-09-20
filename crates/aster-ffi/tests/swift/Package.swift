// swift-tools-version: 6.0
import Foundation
import PackageDescription

// The official generator supplies this package; no binding declarations live here.
guard let bindings = ProcessInfo.processInfo.environment["ASTER_S11_BINDINGS"] else {
    fatalError("Set ASTER_S11_BINDINGS to the generated native Apple package")
}
let package = Package(
    name: "AsterConversationSmoke",
    platforms: [.macOS("15.0")],
    products: [.executable(name: "ConversationSmoke", targets: ["ConversationSmoke"])],
    dependencies: [.package(name: "AsterFfiApple", path: bindings)],
    targets: [.executableTarget(name: "ConversationSmoke", dependencies: [
        .product(name: "AsterFfiApple", package: "AsterFfiApple")
    ])]
)
