import Foundation

struct LocalConfiguration {
    let workspaceID: String
    let databaseURL: String
    let connectionFile: URL
    let socketPath: String?

    static func load() throws -> Self {
        let arguments = ProcessInfo.processInfo.arguments
        func argument(_ flag: String) throws -> String? {
            guard let index = arguments.firstIndex(of: flag) else { return nil }
            guard index + 1 < arguments.count, !arguments[index + 1].hasPrefix("-") else {
                throw failure("A launch configuration value is missing.")
            }
            return arguments[index + 1]
        }
        let profile = try argument("-aster-profile") ?? "default"
        guard !profile.isEmpty, profile.utf8.count <= 64,
              profile.utf8.allSatisfy({ (48...57).contains($0) || (65...90).contains($0)
                  || (97...122).contains($0) || $0 == 45 || $0 == 95 }) else {
            throw failure("The library profile identifier is invalid.")
        }
        let workspace = try argument("-aster-workspace") ?? "aster-local"
        let support = try FileManager.default.url(for: .applicationSupportDirectory,
            in: .userDomainMask, appropriateFor: nil, create: true)
        let directory = support.appendingPathComponent("Aster/S13", isDirectory: true)
            .appendingPathComponent(profile, isDirectory: true)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        var database = URLComponents()
        database.scheme = "sqlite"
        database.host = ""
        database.path = directory.appendingPathComponent("aster.sqlite").path
        database.queryItems = [URLQueryItem(name: "mode", value: "rwc")]
        guard let databaseURL = database.url?.absoluteString else { throw failure("The local library could not be located.") }
        let connection = try argument("-aster-connection").map { URL(fileURLWithPath: $0) }
            ?? directory.appendingPathComponent("connection.json")
        var socket = try argument("-aster-socket")
        #if targetEnvironment(macCatalyst)
        if socket == nil {
            struct DesktopConfiguration: Decodable { let socket_path: String }
            let handle = try FileHandle(forReadingFrom: connection)
            defer { try? handle.close() }
            let bytes = try handle.read(upToCount: 128 * 1024 + 1) ?? Data()
            guard bytes.count <= 128 * 1024 else { throw failure("The desktop connection configuration is too large.") }
            socket = try JSONDecoder().decode(DesktopConfiguration.self, from: bytes).socket_path
        }
        #endif
        return Self(workspaceID: workspace, databaseURL: databaseURL, connectionFile: connection, socketPath: socket)
    }

    static func failure(_ message: String) -> NSError {
        NSError(domain: "AsterHost", code: 1, userInfo: [NSLocalizedDescriptionKey: message])
    }
}
