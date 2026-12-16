#if os(macOS)
import AsterFfiApple
import Combine
import Foundation
import WebKit
import XCTest
@testable import Aster

/// Real Unix publisher, document stream and app renderer. No window, pasteboard or external page.
final class DocumentWorkspaceContracts: XCTestCase {
    private enum Failure: Error { case renderer }
    private struct Fixture: Decodable {
        let socket: String
        let workspace: String
        let project: String
    }

    private func loadFixture() throws -> (Fixture, URL) {
        let path = try XCTUnwrap(ProcessInfo.processInfo.environment["ASTER_S14_FIXTURE"])
        let json = URL(fileURLWithPath: path)
        return (try JSONDecoder().decode(Fixture.self, from: Data(contentsOf: json)), json)
    }

    @MainActor private func waitForChange(_ publisher: ObservableObjectPublisher,
                                          until condition: () -> Bool) async {
        let signal = AsyncStream<Void>.makeStream(bufferingPolicy: .bufferingNewest(1))
        let observation = publisher.sink { signal.continuation.yield(()) }
        defer { observation.cancel(); signal.continuation.finish() }
        if condition() { return }
        for await _ in signal.stream where condition() { return }
    }

    @MainActor func testFailedOpenKeepsItsCauseAfterTheRootBecomesInactive() async throws {
        let (fixture, json) = try loadFixture()
        let model = DocumentModel(configuration: LocalConfiguration(workspaceID: fixture.workspace,
            databaseURL: "", connectionFile: json, socketPath: fixture.socket + ".missing"))
        model.setActive(true)
        await waitForChange(model.objectWillChange) { !model.transitioning }
        let failure = try XCTUnwrap(model.hostError)
        XCTAssertEqual(model.lifecycle, "Connection unavailable")
        XCTAssertNil(model.conversations.cleanupError)
        model.setActive(false)
        await waitForChange(model.objectWillChange) { !model.transitioning }
        XCTAssertFalse(model.isOpen || model.conversations.isOpen || model.conversations.commands.available)
        XCTAssertEqual(model.hostError, failure)
    }

    @MainActor func testAppRootRetainsOneModelAndDrainsItsChildrenBeforeReopening() async throws {
        let (fixture, json) = try loadFixture()
        let model = DocumentModel(configuration: LocalConfiguration(workspaceID: fixture.workspace,
            databaseURL: "", connectionFile: json, socketPath: fixture.socket))
        let chat = model.conversations
        let commands = chat.commands
        for _ in 0..<2 {
            model.setActive(true)
            model.setActive(true)
            await waitForChange(model.objectWillChange) { !model.transitioning }
            XCTAssertTrue(model.isOpen && chat.isOpen)
            XCTAssertTrue(model.conversations === chat)
            XCTAssertNil(model.hostError)
            await waitForChange(model.objectWillChange) { !model.projects.isEmpty || model.hostError != nil }
            let project = try XCTUnwrap(model.projects.first { $0.projectId == fixture.project })
            chat.useProject(project)
            await waitForChange(commands.objectWillChange) { commands.available || commands.error != nil }
            XCTAssertTrue(commands.available)
            XCTAssertEqual(commands.runtimeSnapshot?.route.route, .daemon)
            commands.draft = "An unsent draft"
            model.setActive(false)
            await waitForChange(model.objectWillChange) { !model.transitioning }
            XCTAssertFalse(model.isOpen || chat.isOpen || commands.available)
            XCTAssertTrue(model.projects.isEmpty && chat.conversations.isEmpty)
            XCTAssertEqual(commands.draft, "An unsent draft")
            XCTAssertNil(model.hostError)
            XCTAssertNil(chat.cleanupError)
            XCTAssertEqual(model.lifecycle, "Closed")
        }
    }

    @MainActor func testExternalPublicationReachesTheDOMAndSurvivesLibraryReopen() async throws {
        let env = ProcessInfo.processInfo.environment
        let (fixture, _) = try loadFixture()
        let page = URL(fileURLWithPath: try XCTUnwrap(env["ASTER_RENDERER_PAGE"]))
        let root = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        try FileManager.default.createDirectory(at: root, withIntermediateDirectories: false,
                                                attributes: [.posixPermissions: 0o700])
        defer { try? FileManager.default.removeItem(at: root) }
        let file = root.appendingPathComponent("reader.md")
        let first = "初稿 🌙"
        let updated = "外部更新 🍎"
        try first.write(to: file, atomically: true, encoding: .utf8)
        var position: AsterReadingPosition?
        var identity: String?
        for reopening in [false, true] {
            let control = try await AsterDaemonControl.connect(socketPath: fixture.socket, workspaceId: fixture.workspace)
            let library = control.library()
            let workspace = try library.workspace()
            let stream = workspace.states()
            do {
                if reopening {
                    workspace.resume(position: try XCTUnwrap(position))
                } else {
                    _ = try await control.publish(draft: AsterSourceDraft(), title: "Synthetic documents",
                        root: root.resolvingSymlinksInPath().path, relativePath: file.lastPathComponent, kind: .file)
                }
                let acknowledgements = AsyncStream<String?>.makeStream()
                let coordinator = RendererCoordinator(onLink: { _ in XCTFail("Unexpected link") },
                    onError: { acknowledgements.continuation.yield($0) }, onCopy: { _ in XCTFail("Unexpected copy") })
                let web = WKWebView(frame: CGRect(x: 0, y: 0, width: 500, height: 800),
                                    configuration: coordinator.configuration())
                XCTAssertFalse(web.configuration.websiteDataStore.isPersistent)
                coordinator.attach(web, page: page)
                defer { coordinator.close(); acknowledgements.continuation.finish() }
                var acknowledger = acknowledgements.stream.makeAsyncIterator()
                var expected = reopening ? updated : first
                var rendered = false
                var closed = false
                for try await frame in stream {
                    XCTAssertNil(frame.cleanupError)
                    XCTAssertFalse(frame.requiresReopen)
                    if frame.closed { closed = true; continue }
                    XCTAssertFalse(closed)
                    if identity == nil, let source = frame.sources.entries.first(where: { $0.status == .ready }) {
                        identity = source.itemId
                        workspace.selectDocument(itemId: source.itemId)
                    }
                    guard !rendered, let document = frame.document?.document, document.body?.text == expected else { continue }
                    XCTAssertEqual(document.identity.itemId, identity)
                    XCTAssertEqual(frame.selected?.itemId, identity)
                    coordinator.publish(DocumentDisplay(state: document, markdown: true, subtitle: nil, theme: "light", scale: 1))
                    let ack = await acknowledger.next()
                    guard case .some(nil) = ack else {
                        XCTFail("Renderer failed to commit the publication")
                        throw Failure.renderer
                    }
                    let dom = try await web.evaluateJavaScript("document.body.innerText") as? String
                    XCTAssertTrue(try XCTUnwrap(dom).contains(expected))
                    if expected == first {
                        expected = updated
                        try updated.write(to: file, atomically: true, encoding: .utf8)
                    } else {
                        rendered = true
                        position = try XCTUnwrap(workspace.position())
                        try await library.close()
                    }
                }
                XCTAssertTrue(rendered)
                XCTAssertTrue(closed)
                try await stream.close()
                try await control.close()
            } catch {
                stream.cancel()
                do { try await stream.close() } catch { XCTFail("Workspace stream cleanup failed") }
                do { try await control.close() } catch { XCTFail("Library cleanup failed") }
                throw error
            }
        }
    }
}
#endif
