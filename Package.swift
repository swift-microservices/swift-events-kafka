// swift-tools-version: 6.3
// Copyright (c) 2026 Zaid Rahhawi
// SPDX-License-Identifier: MIT
// See LICENSE for license information.

import PackageDescription

let swiftSettings: [SwiftSetting] = [
    // https://github.com/apple/swift-evolution/blob/main/proposals/0335-existential-any.md
    .enableUpcomingFeature("ExistentialAny"),

    // https://github.com/swiftlang/swift-evolution/blob/main/proposals/0444-member-import-visibility.md
    .enableUpcomingFeature("MemberImportVisibility"),

    // https://github.com/swiftlang/swift-evolution/blob/main/proposals/0409-access-level-on-imports.md
    .enableUpcomingFeature("InternalImportsByDefault"),

    // https://github.com/swiftlang/swift-evolution/blob/main/proposals/0461-async-function-isolation.md
    .enableUpcomingFeature("NonisolatedNonsendingByDefault"),
]

let package = Package(
    name: "swift-events-kafka",
    platforms: [
        .macOS(.v15)
    ],
    products: [
        .library(
            name: "EventsKafka",
            targets: ["EventsKafka"]
        )
    ],
    dependencies: [
        // FIXME: swift-events has no tag yet. Replace with
        // .package(url: "https://github.com/swift-microservices/swift-events.git", from: "1.0.0")
        // once it is released: consumers pin by tag, never by branch.
        .package(url: "https://github.com/swift-microservices/swift-events.git", branch: "main"),
        .package(url: "https://github.com/apple/swift-log.git", from: "1.15.0"),
        .package(url: "https://github.com/swift-server/swift-kafka-client.git", from: "1.0.0"),
        .package(url: "https://github.com/swift-server/swift-service-lifecycle.git", from: "2.13.0"),
    ],
    targets: [
        .target(
            name: "EventsKafka",
            dependencies: [
                .product(name: "Events", package: "swift-events"),
                .product(name: "Kafka", package: "swift-kafka-client"),
                .product(name: "Logging", package: "swift-log"),
                .product(name: "ServiceLifecycle", package: "swift-service-lifecycle"),
            ],
            swiftSettings: swiftSettings
        ),
        .testTarget(
            name: "EventsKafkaTests",
            dependencies: [
                .target(name: "EventsKafka"),
                .product(name: "Events", package: "swift-events"),
                .product(name: "Kafka", package: "swift-kafka-client"),
                .product(name: "Logging", package: "swift-log"),
                .product(name: "ServiceLifecycle", package: "swift-service-lifecycle"),
            ],
            swiftSettings: swiftSettings
        ),
    ],
    swiftLanguageModes: [.v6]
)
