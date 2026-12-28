import Foundation
import UserNotifications

enum QueryEncoder {
    private static let valueAllowed: CharacterSet = {
        var cs = CharacterSet.urlQueryAllowed
        cs.remove(charactersIn: "&=+?#/")
        return cs
    }()

    static let pathSegmentAllowed: CharacterSet = {
        var cs = CharacterSet.urlPathAllowed
        cs.remove(charactersIn: "/?#%")
        return cs
    }()

    static func encodeValue(_ value: String) -> String? {
        value.addingPercentEncoding(withAllowedCharacters: valueAllowed)
    }

    static func encodePathSegment(_ value: String) -> String? {
        value.addingPercentEncoding(withAllowedCharacters: pathSegmentAllowed)
    }
}

@MainActor
public final class RemoteTmuxStore: ObservableObject {
    @Published public var baseURL: String {
        didSet { UserDefaults.standard.set(baseURL, forKey: "rtmux_base_url") }
    }
    @Published public var token: String {
        didSet { UserDefaults.standard.set(token, forKey: "rtmux_token") }
    }
    @Published public var hostname: String = ""
    @Published public var panes: [PaneState] = []
    @Published public var isConnected: Bool = false
    @Published public var errorMessage: String?

    private var wsTask: URLSessionWebSocketTask?
    private var connectTask: Task<Void, Never>?
    private var reconnectTask: Task<Void, Never>?
    private var connectionGeneration: UInt64 = 0
    private let session = URLSession(configuration: .default)

    private enum FetchResult {
        case connected
        case retry
        case unauthorized
    }

    public init() {
        self.baseURL = UserDefaults.standard.string(forKey: "rtmux_base_url") ?? "http://127.0.0.1:7681"
        self.token = UserDefaults.standard.string(forKey: "rtmux_token") ?? ""
    }

    public var attentionCount: Int {
        panes.filter(\.needsAttention).count
    }

    public func requestNotificationPermission() {
        UNUserNotificationCenter.current().requestAuthorization(options: [.alert, .sound, .badge]) { _, _ in }
    }

    public func connect() {
        disconnect()
        errorMessage = nil
        let generation = connectionGeneration

        connectTask = Task { [weak self] in
            guard let self, !Task.isCancelled, self.connectionGeneration == generation else { return }
            switch await self.fetchPanesInternal(expectedGeneration: generation) {
            case .connected:
                guard !Task.isCancelled, self.connectionGeneration == generation else { return }
                self.openEventsSocket(generation: generation)
            case .retry:
                guard !Task.isCancelled, self.connectionGeneration == generation else { return }
                self.scheduleReconnect(generation: generation)
            case .unauthorized:
                return
            }
        }
    }

    public func disconnect() {
        connectionGeneration &+= 1
        connectTask?.cancel()
        connectTask = nil
        reconnectTask?.cancel()
        reconnectTask = nil
        wsTask?.cancel(with: .goingAway, reason: nil)
        wsTask = nil
        isConnected = false
    }

    public func fetchPanes() async {
        _ = await fetchPanesInternal(expectedGeneration: nil)
    }

    private func fetchPanesInternal(expectedGeneration: UInt64?) async -> FetchResult {
        guard let url = URL(string: "\(normalizedBaseURL)/api/panes") else { return .unauthorized }
        var req = URLRequest(url: url)
        if !token.isEmpty {
            req.setValue("Bearer \(token)", forHTTPHeaderField: "Authorization")
        }
        do {
            let (data, resp) = try await session.data(for: req)
            if let expectedGeneration, (Task.isCancelled || connectionGeneration != expectedGeneration) {
                return .unauthorized
            }
            if let http = resp as? HTTPURLResponse, http.statusCode == 401 {
                errorMessage = "Token 无效，请检查认证配置"
                isConnected = false
                return .unauthorized
            }
            let decoded = try JSONDecoder().decode(PanesResponse.self, from: data)
            self.hostname = decoded.hostname
            self.panes = decoded.panes
            self.isConnected = true
            return .connected
        } catch {
            if let expectedGeneration, (Task.isCancelled || connectionGeneration != expectedGeneration) {
                return .unauthorized
            }
            self.errorMessage = error.localizedDescription
            self.isConnected = false
            return .retry
        }
    }

    public func sendAction(paneID: String, action: QuickAction) async {
        guard let encodedID = QueryEncoder.encodePathSegment(paneID),
              let url = URL(string: "\(normalizedBaseURL)/api/panes/\(encodedID)/send") else { return }
        var req = URLRequest(url: url)
        req.httpMethod = "POST"
        if !token.isEmpty {
            req.setValue("Bearer \(token)", forHTTPHeaderField: "Authorization")
        }
        req.setValue("application/json", forHTTPHeaderField: "Content-Type")

        let payload: [String: Any] = [
            "text": action.text ?? "",
            "key": action.key ?? "",
            "enter": action.enter ?? false
        ]
        req.httpBody = try? JSONSerialization.data(withJSONObject: payload)
        _ = try? await session.data(for: req)
    }

    public func sendText(paneID: String, text: String) async {
        await sendAction(paneID: paneID, action: QuickAction(label: "Send", text: text, key: nil, enter: true))
    }

    public func terminalWebURL() -> URL? {
        guard var comps = URLComponents(string: normalizedBaseURL) else { return nil }
        if !token.isEmpty {
            guard let encodedToken = QueryEncoder.encodeValue(token) else { return nil }
            comps.percentEncodedQuery = "token=\(encodedToken)"
        }
        return comps.url
    }

    private var normalizedBaseURL: String {
        baseURL.trimmingCharacters(in: .whitespacesAndNewlines).trimmingCharacters(in: CharacterSet(charactersIn: "/"))
    }

    private func openEventsSocket(generation: UInt64) {
        wsTask?.cancel(with: .goingAway, reason: nil)
        let wsBase = normalizedBaseURL
            .replacingOccurrences(of: "https://", with: "wss://")
            .replacingOccurrences(of: "http://", with: "ws://")
        let wsURLString: String
        if token.isEmpty {
            wsURLString = "\(wsBase)/ws/events"
        } else {
            guard let encodedToken = QueryEncoder.encodeValue(token) else { return }
            wsURLString = "\(wsBase)/ws/events?token=\(encodedToken)"
        }
        guard let url = URL(string: wsURLString) else { return }

        let task = session.webSocketTask(with: url)
        self.wsTask = task
        task.resume()
        self.isConnected = true
        listenNext(task: task, generation: generation)
    }

    private func listenNext(task: URLSessionWebSocketTask, generation: UInt64) {
        task.receive { [weak self] result in
            Task { @MainActor in
                guard let self,
                      self.connectionGeneration == generation,
                      self.wsTask === task else {
                    return
                }
                switch result {
                case .success(let msg):
                    if case .string(let text) = msg,
                       let data = text.data(using: .utf8),
                       let event = try? JSONDecoder().decode(WatcherEvent.self, from: data) {
                        self.handleEvent(event)
                    }
                    self.listenNext(task: task, generation: generation)
                case .failure:
                    self.isConnected = false
                    self.wsTask?.cancel(with: .goingAway, reason: nil)
                    self.wsTask = nil
                    self.scheduleReconnect(generation: generation)
                }
            }
        }
    }

    private func scheduleReconnect(generation: UInt64) {
        guard connectionGeneration == generation, !normalizedBaseURL.isEmpty else { return }
        reconnectTask?.cancel()
        reconnectTask = Task { [weak self] in
            do {
                try await Task.sleep(nanoseconds: 3_000_000_000)
            } catch {
                return
            }
            guard let self,
                  !Task.isCancelled,
                  self.connectionGeneration == generation,
                  !self.normalizedBaseURL.isEmpty else {
                return
            }
            switch await self.fetchPanesInternal(expectedGeneration: generation) {
            case .connected:
                guard !Task.isCancelled, self.connectionGeneration == generation else { return }
                self.openEventsSocket(generation: generation)
            case .retry:
                guard !Task.isCancelled, self.connectionGeneration == generation else { return }
                self.scheduleReconnect(generation: generation)
            case .unauthorized:
                return
            }
        }
    }

    private func handleEvent(_ event: WatcherEvent) {
        if event.type == "snapshot", let list = event.panes {
            self.panes = list
        } else if event.type == "attention", let pane = event.pane {
            scheduleLocalNotification(for: pane)
        }
    }

    private func scheduleLocalNotification(for pane: PaneState) {
        let content = UNMutableNotificationContent()
        content.title = "RemoteTmux 需干预: \(pane.target)"
        content.body = "\(pane.reason)\n\(pane.preview)"
        content.sound = .default
        let req = UNNotificationRequest(identifier: pane.paneID, content: content, trigger: nil)
        UNUserNotificationCenter.current().add(req)
    }
}
