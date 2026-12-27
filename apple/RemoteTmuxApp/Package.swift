// swift-tools-version: 5.9
import PackageDescription

let package = Package(
    name: "RemoteTmuxApp",
    platforms: [
        .macOS(.v14),
        .iOS(.v17)
    ],
    products: [
        .executable(name: "RemoteTmuxApp", targets: ["RemoteTmuxApp"])
    ],
    targets: [
        .executableTarget(
            name: "RemoteTmuxApp",
            path: "Sources/RemoteTmuxApp"
        )
    ]
)
