import SwiftUI

@main
struct RemoteTmuxApp: App {
    @StateObject private var store = RemoteTmuxStore()

    var body: some Scene {
        WindowGroup {
            ContentView(store: store)
        }
        #if os(macOS)
        MenuBarExtra {
            Text(store.attentionCount > 0 ? "\(store.attentionCount) 个终端需要干预" : "所有终端正常")
            Divider()
            ForEach(store.panes.prefix(8)) { pane in
                Text("\(pane.needsAttention ? "⚠️" : "●") \(pane.target) — \(pane.reason)")
            }
            Divider()
            Button("刷新") { store.connect() }
            Button("退出") { NSApplication.shared.terminate(nil) }
        } label: {
            Label(
                store.attentionCount > 0 ? "\(store.attentionCount)" : "",
                systemImage: store.attentionCount > 0 ? "exclamationmark.bubble.fill" : "terminal"
            )
        }
        #endif
    }
}
