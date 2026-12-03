// Copyright (c) 2026 Zaid Rahhawi
// SPDX-License-Identifier: MIT
// See LICENSE for license information.

import Events
import EventsKafka
import Kafka
import Logging
import ServiceLifecycle
import Synchronization
import Testing

#if canImport(FoundationEssentials)
import FoundationEssentials
#else
import Foundation
#endif

/// The Kafka broker configured for the tests.
///
/// The broker comes from `KAFKA_HOST` and `KAFKA_PORT`, speaks plaintext, and creates a topic on
/// its first message. `scripts/test.sh` starts one.
enum TestKafka {
    static let logger = Logger(label: "test")

    static var isConfigured: Bool {
        ProcessInfo.processInfo.environment["KAFKA_HOST"] != nil
    }

    static var bootstrapServers: [String] {
        let environment = ProcessInfo.processInfo.environment
        let host = environment["KAFKA_HOST"] ?? "localhost"
        let port = environment["KAFKA_PORT"] ?? "9092"
        return ["\(host):\(port)"]
    }

    /// A name no other test, or earlier run, has used.
    static func uniqueName(_ prefix: String) -> String {
        "\(prefix)-\(UUID().uuidString.lowercased())"
    }

    /// A producer as the publisher expects it: each message written once, and
    /// acknowledged by every in-sync replica.
    static func producerConfig() -> KafkaProducerConfig {
        var config = KafkaProducerConfig()
        config.bootstrapServers = bootstrapServers
        config.enableIdempotence = true
        config.acks = -1
        return config
    }

    /// A consumer as the subscriber expects it: offsets stored only by the subscriber,
    /// and a group with none reading the topic from its oldest event.
    static func consumerConfig(topic: String, group: String) -> KafkaConsumerConfig {
        var config = KafkaConsumerConfig()
        config.bootstrapServers = bootstrapServers
        config.consumptionStrategy = .group(id: group, topics: [KafkaTopic(rawValue: topic)])
        config.enableAutoOffsetStore = false
        config.autoOffsetReset = .earliest
        return config
    }

    /// Publishes a batch through a producer that lives as long as the call.
    static func publish(_ events: [Event], to topic: String) async throws {
        try await KafkaProducer.withProducer(config: producerConfig()) { producer, _ in
            let publisher = KafkaEventPublisher(producer: producer, topic: topic)
            try await publisher.publish(events)
        }
    }

    /// Subscribes to `topic` in `group` until `operation` returns, then shuts the consumer and
    /// the subscriber down gracefully, as a `ServiceGroup` does in a worker.
    static func subscribe(
        to topic: String,
        group: String,
        handle: @escaping @Sendable (Event) async throws -> Void,
        until operation: @escaping @Sendable () async throws -> Void
    ) async throws {
        let config = consumerConfig(topic: topic, group: group)
        let (consumer, messages, _) = try KafkaConsumer.makeConsumer(config: config)
        let subscriber = KafkaEventSubscriber(
            consumer: consumer,
            messages: messages,
            handler: ClosureHandler(body: handle),
            retryDelay: .milliseconds(10),
            logger: logger
        )
        // Stopped last first: the subscriber finishes its event before the consumer leaves the group.
        let serviceGroup = ServiceGroup(services: [consumer, subscriber], logger: logger)

        try await withThrowingTaskGroup(of: Void.self) { tasks in
            tasks.addTask {
                try await serviceGroup.run()
            }
            tasks.addTask {
                try await operation()
                await serviceGroup.triggerGracefulShutdown()
            }

            try await tasks.waitForAll()
        }
    }
}

/// A handler written inline, so each test states its own behaviour beside its expectations.
struct ClosureHandler: EventHandler {
    let body: @Sendable (Event) async throws -> Void

    func handle(_ event: Event) async throws {
        try await body(event)
    }
}

/// Every event a handler was handed, in order, a repeat included.
final class Recorder: Sendable {
    private let recorded = Mutex<[Event]>([])
    private let counts = AsyncStream.makeStream(of: Int.self)

    var events: [Event] {
        recorded.withLock { $0 }
    }

    /// Records the event and returns how many have been recorded, this one included.
    @discardableResult
    func record(_ event: Event) -> Int {
        let count = recorded.withLock { recorded in
            recorded.append(event)
            return recorded.count
        }
        counts.continuation.yield(count)
        return count
    }

    /// Returns once `count` events have been recorded.
    ///
    /// One task waits at a time.
    func waitForEvents(_ count: Int) async {
        guard events.count < count else {
            return
        }

        for await recorded in counts.stream where recorded >= count {
            return
        }
    }
}

/// Fails each test of a suite that needs Kafka when none is configured, rather than skipping it:
/// a driver test with no broker proves nothing.
struct RequiresKafkaTrait: SuiteTrait, TestTrait, TestScoping {
    var isRecursive: Bool { true }

    func provideScope(
        for test: Test,
        testCase: Test.Case?,
        performing function: @concurrent @Sendable () async throws -> Void
    ) async throws {
        guard test.isSuite || TestKafka.isConfigured else {
            Issue.record("Set KAFKA_HOST to run against a Kafka broker; scripts/test.sh starts one.")
            return
        }
        try await function()
    }
}

extension Trait where Self == RequiresKafkaTrait {
    /// Fails, rather than skips, each test when `KAFKA_HOST` is unset.
    static var requiresKafka: Self { Self() }
}
