import SwiftUI
import WebKit

struct ContentView: View {
    @ObservedObject var store: RemoteTmuxStore
    @State private var selectedPaneID: String?
    @State private var showSettings = false
    @State private var replyText = ""

    var selectedPane: PaneState? {
        store.panes.first(where: { $0.paneID == selectedPaneID }) ?? store.panes.first
    }

    var body: some View {
        NavigationSplitView {
            List(store.panes, selection: $selectedPaneID) { pane in
                VStack(alignment: .leading, spacing: 6) {
                    HStack {
                        Circle()
                            .fill(colorForStatus(pane.status))
                            .frame(width: 8, height: 8)
                        Text(pane.target)
                            .font(.headline)
                        Spacer()
                        Text(pane.currentCommand)
                            .font(.caption.monospaced())
                            .padding(.horizontal, 6)
                            .padding(.vertical, 2)
                            .background(.secondary.opacity(0.2))
                            .clipShape(RoundedRectangle(cornerRadius: 4))
                    }
                    Text(pane.reason)
                        .font(.caption)
                        .foregroundStyle(pane.needsAttention ? .orange : .secondary)

                    if let actions = pane.suggestedActions, !actions.isEmpty {
                        HStack(spacing: 6) {
                            ForEach(actions) { act in
                                Button(act.label) {
                                    Task { await store.sendAction(paneID: pane.paneID, action: act) }
                                }
                                .buttonStyle(.bordered)
                                .controlSize(.small)
                            }
                        }
                    }
                }
                .padding(.vertical, 4)
                .tag(pane.paneID)
            }
            .navigationTitle(store.hostname.isEmpty ? "RemoteTmux" : store.hostname)
            .toolbar {
                ToolbarItem(placement: .primaryAction) {
                    Button { showSettings = true } label: {
                        Image(systemName: "gearshape")
                    }
                }
                ToolbarItem(placement: .automatic) {
                    Button { store.connect() } label: {
                        Image(systemName: "arrow.clockwise")
                    }
                }
            }
        } detail: {
            VStack(spacing: 0) {
                if let url = store.terminalWebURL() {
                    TerminalWebView(url: url, selectedPaneID: selectedPane?.paneID)
                } else {
                    ContentUnavailableView("未配置服务端", systemImage: "terminal", description: Text("点击右上角设置服务端地址与 Token"))
                }

                if let pane = selectedPane {
                    HStack {
                        TextField("发送指令到 \(pane.target)...", text: $replyText)
                            .textFieldStyle(.roundedBorder)
                            .onSubmit { sendReply(pane.paneID) }
                        Button("发送") { sendReply(pane.paneID) }
                            .buttonStyle(.borderedProminent)
                    }
                    .padding(10)
                    .background(.bar)
                }
            }
        }
        .sheet(isPresented: $showSettings) {
            SettingsSheet(store: store, isPresented: $showSettings)
        }
        .onAppear {
            store.requestNotificationPermission()
            if store.baseURL.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty {
                showSettings = true
            } else {
                store.connect()
            }
        }
    }

    private func sendReply(_ paneID: String) {
        let txt = replyText
        replyText = ""
        Task { await store.sendText(paneID: paneID, text: txt) }
    }

    private func colorForStatus(_ status: String) -> Color {
        switch status {
        case "needs_attention": return .orange
        case "error": return .red
        case "running": return .green
        default: return .gray
        }
    }
}

struct SettingsSheet: View {
    @ObservedObject var store: RemoteTmuxStore
    @Binding var isPresented: Bool

    var body: some View {
        NavigationStack {
            Form {
                Section("远程主机配置 (Tailscale / WireGuard / 公网)") {
                    TextField("服务地址 (例如 http://100.x.y.z:7681)", text: $store.baseURL)
                    SecureField("Bearer Token", text: $store.token)
                }
            }
            .navigationTitle("连接设置")
            .toolbar {
                ToolbarItem(placement: .confirmationAction) {
                    Button("连接") {
                        store.connect()
                        isPresented = false
                    }
                }
                ToolbarItem(placement: .cancellationAction) {
                    Button("取消") { isPresented = false }
                }
            }
        }
        .frame(minWidth: 360, minHeight: 220)
    }
}

enum TerminalWebViewBridge {
    static func urlWithPane(_ url: URL, paneID: String?) -> URL {
        guard let paneID, !paneID.isEmpty,
              let encodedPane = QueryEncoder.encodeValue(paneID),
              var comps = URLComponents(url: url, resolvingAgainstBaseURL: false) else {
            return url
        }
        var pairs = (comps.percentEncodedQuery ?? "")
            .split(separator: "&", omittingEmptySubsequences: true)
            .filter { pair in
                pair != "pane" && !pair.hasPrefix("pane=")
            }
            .map(String.init)
        pairs.append("pane=\(encodedPane)")
        comps.percentEncodedQuery = pairs.joined(separator: "&")
        return comps.url ?? url
    }

    static func syncSelectedPane(_ paneID: String?, in webView: WKWebView) {
        let arg: String
        if let paneID,
           let data = try? JSONSerialization.data(withJSONObject: [paneID]),
           let arr = String(data: data, encoding: .utf8) {
            arg = "\(arr)[0]"
        } else {
            arg = "null"
        }
        webView.evaluateJavaScript("window.__rtdSelectPane && window.__rtdSelectPane(\(arg))", completionHandler: nil)
    }

    final class Coordinator: NSObject, WKNavigationDelegate {
        var lastLoadedBaseURL: URL?
        var lastSelectedPaneID: String?
        var isLoaded = false

        func webView(_ webView: WKWebView, didFinish navigation: WKNavigation!) {
            isLoaded = true
            TerminalWebViewBridge.syncSelectedPane(lastSelectedPaneID, in: webView)
        }
    }
}

#if os(macOS)
struct TerminalWebView: NSViewRepresentable {
    let url: URL
    let selectedPaneID: String?

    func makeCoordinator() -> TerminalWebViewBridge.Coordinator {
        TerminalWebViewBridge.Coordinator()
    }

    func makeNSView(context: Context) -> WKWebView {
        let wv = WKWebView()
        wv.navigationDelegate = context.coordinator
        context.coordinator.lastLoadedBaseURL = url
        context.coordinator.lastSelectedPaneID = selectedPaneID
        context.coordinator.isLoaded = false
        wv.load(URLRequest(url: TerminalWebViewBridge.urlWithPane(url, paneID: selectedPaneID)))
        return wv
    }

    func updateNSView(_ nsView: WKWebView, context: Context) {
        if context.coordinator.lastLoadedBaseURL != url {
            context.coordinator.lastLoadedBaseURL = url
            context.coordinator.lastSelectedPaneID = selectedPaneID
            context.coordinator.isLoaded = false
            nsView.load(URLRequest(url: TerminalWebViewBridge.urlWithPane(url, paneID: selectedPaneID)))
            return
        }
        if context.coordinator.lastSelectedPaneID != selectedPaneID {
            context.coordinator.lastSelectedPaneID = selectedPaneID
            if context.coordinator.isLoaded {
                TerminalWebViewBridge.syncSelectedPane(selectedPaneID, in: nsView)
            }
        }
    }
}
#else
struct TerminalWebView: UIViewRepresentable {
    let url: URL
    let selectedPaneID: String?

    func makeCoordinator() -> TerminalWebViewBridge.Coordinator {
        TerminalWebViewBridge.Coordinator()
    }

    func makeUIView(context: Context) -> WKWebView {
        let wv = WKWebView()
        wv.navigationDelegate = context.coordinator
        context.coordinator.lastLoadedBaseURL = url
        context.coordinator.lastSelectedPaneID = selectedPaneID
        context.coordinator.isLoaded = false
        wv.load(URLRequest(url: TerminalWebViewBridge.urlWithPane(url, paneID: selectedPaneID)))
        return wv
    }

    func updateUIView(_ uiView: WKWebView, context: Context) {
        if context.coordinator.lastLoadedBaseURL != url {
            context.coordinator.lastLoadedBaseURL = url
            context.coordinator.lastSelectedPaneID = selectedPaneID
            context.coordinator.isLoaded = false
            uiView.load(URLRequest(url: TerminalWebViewBridge.urlWithPane(url, paneID: selectedPaneID)))
            return
        }
        if context.coordinator.lastSelectedPaneID != selectedPaneID {
            context.coordinator.lastSelectedPaneID = selectedPaneID
            if context.coordinator.isLoaded {
                TerminalWebViewBridge.syncSelectedPane(selectedPaneID, in: uiView)
            }
        }
    }
}
#endif
