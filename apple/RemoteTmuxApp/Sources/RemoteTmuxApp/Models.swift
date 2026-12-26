import Foundation

public struct QuickAction: Codable, Hashable, Identifiable {
    public var id: String { "\(label)-\(text ?? "")-\(key ?? "")" }
    public let label: String
    public let text: String?
    public let key: String?
    public let enter: Bool?
}

public struct PaneState: Codable, Hashable, Identifiable {
    public var id: String { paneID }

    public let paneID: String
    public let sessionName: String
    public let windowIndex: Int
    public let windowName: String
    public let paneIndex: Int
    public let target: String
    public let currentCommand: String
    public let currentPath: String
    public let status: String
    public let reason: String
    public let source: String
    public let suggestedActions: [QuickAction]?
    public let preview: String
    public let idleSeconds: Int64

    enum CodingKeys: String, CodingKey {
        case paneID = "pane_id"
        case sessionName = "session_name"
        case windowIndex = "window_index"
        case windowName = "window_name"
        case paneIndex = "pane_index"
        case target
        case currentCommand = "current_command"
        case currentPath = "current_path"
        case status
        case reason
        case source
        case suggestedActions = "suggested_actions"
        case preview
        case idleSeconds = "idle_seconds"
    }

    public var needsAttention: Bool {
        status == "needs_attention" || status == "error"
    }
}

public struct WatcherEvent: Codable {
    public let type: String
    public let panes: [PaneState]?
    public let pane: PaneState?
}

public struct PanesResponse: Codable {
    public let hostname: String
    public let llmEnabled: Bool
    public let panes: [PaneState]

    enum CodingKeys: String, CodingKey {
        case hostname
        case llmEnabled = "llm_enabled"
        case panes
    }
}
