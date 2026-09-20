import Foundation

struct LocalConfiguration {
    let fixture: String
    let workspaceID: String
    let databaseURL: String

    static func load() throws -> Self {
        let arguments = ProcessInfo.processInfo.arguments
        func argument(_ flag: String, default fallback: String) throws -> String {
            guard let index = arguments.firstIndex(of: flag) else { return fallback }
            guard index + 1 < arguments.count, !arguments[index + 1].hasPrefix("-") else {
                throw failure("Missing value for \(flag)")
            }
            return arguments[index + 1]
        }
        let fixture = try argument("-aster-fixture", default: "local")
        guard !fixture.isEmpty, fixture.utf8.count <= 64,
              fixture.utf8.allSatisfy({ (48...57).contains($0) || (65...90).contains($0)
                  || (97...122).contains($0) || $0 == 45 || $0 == 95 }) else {
            throw failure("Fixture must contain 1–64 ASCII letters, digits, dashes or underscores")
        }
        let workspaceID = try argument("-aster-workspace", default: "aster-local")
        guard !workspaceID.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty else {
            throw failure("Workspace ID must not be empty")
        }
        let support = try FileManager.default.url(
            for: .applicationSupportDirectory, in: .userDomainMask,
            appropriateFor: nil, create: true)
        // S01 never opens a daemon's database or another product's data directory.
        let directory = support.appendingPathComponent("Aster/S01", isDirectory: true)
            .appendingPathComponent(fixture, isDirectory: true)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        var url = URLComponents()
        url.scheme = "sqlite"
        url.host = ""
        url.path = directory.appendingPathComponent("aster.sqlite").path
        url.queryItems = [URLQueryItem(name: "mode", value: "rwc")]
        guard let databaseURL = url.url?.absoluteString else { throw failure("Invalid SQLite path") }
        return Self(fixture: fixture, workspaceID: workspaceID, databaseURL: databaseURL)
    }

    static func failure(_ message: String) -> NSError {
        NSError(domain: "AsterHost", code: 1, userInfo: [NSLocalizedDescriptionKey: message])
    }
}
