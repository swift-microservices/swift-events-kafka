// Copyright (c) 2026 Zaid Rahhawi
// SPDX-License-Identifier: MIT
// See LICENSE for license information.

import Events
import EventsKafka
import Kafka
import Testing

/// What a publisher does with no broker to reach, which needs no Kafka to prove.
@Suite(.timeLimit(.minutes(1)))
struct KafkaEventPublisherTests {
    /// A producer with nothing listening at its broker, whose messages give up after a second.
    private let config: KafkaProducerConfig

    init() {
        var config = KafkaProducerConfig()
        config.bootstrapServers = ["127.0.0.1:1"]
        config.messageTimeoutMs = 1000
        self.config = config
    }

    @Test("A batch Kafka does not acknowledge fails with Kafka's error")
    func unacknowledgedBatchThrowsKafkaError() async throws {
        try await KafkaProducer.withProducer(config: config) { producer, _ in
            let publisher = KafkaEventPublisher(producer: producer, topic: "unreachable")
            let batch = [
                Event(key: Array("loan-1".utf8), value: [1]),
                Event(key: Array("loan-2".utf8), value: [2]),
            ]

            await #expect(throws: KafkaError.self) {
                try await publisher.publish(batch)
            }
        }
    }

    @Test("An empty batch returns without sending")
    func emptyBatchReturns() async throws {
        try await KafkaProducer.withProducer(config: config) { producer, _ in
            let publisher = KafkaEventPublisher(producer: producer, topic: "unreachable")

            await #expect(throws: Never.self) {
                try await publisher.publish([])
            }
        }
    }
}
