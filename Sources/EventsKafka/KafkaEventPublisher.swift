// Copyright (c) 2026 Zaid Rahhawi
// SPDX-License-Identifier: MIT
// See LICENSE for license information.

public import Events
public import Kafka

/// A publisher that sends one topic's events to Kafka through a `KafkaProducer`.
///
/// The publisher borrows its producer: the composition root builds one `KafkaProducer`, runs it
/// as a service, and builds a publisher per topic over it. One producer, with its one set of
/// broker connections, serves every topic a process publishes.
///
/// ```swift
/// let (producer, _) = try KafkaProducer.makeProducer(config: producerConfig)
/// let loanEventPublisher = KafkaEventPublisher(producer: producer, topic: "loan-events")
///
/// // The producer comes before what publishes through it, so it flushes after they stop.
/// let serviceGroup = ServiceGroup(services: [producer, loanEventRelay], logger: logger)
/// ```
///
/// Configure the producer to write each message once and to wait for every in-sync replica, so
/// that an acknowledged event is a stored one and a retry never reorders a key's events:
///
/// ```swift
/// producerConfig.enableIdempotence = true
/// producerConfig.acks = -1
/// ```
public struct KafkaEventPublisher: EventPublisher {
    private let producer: KafkaProducer
    private let topic: KafkaTopic

    /// Creates a publisher of `topic` that sends through `producer`.
    ///
    /// - Parameters:
    ///   - producer: The producer to send through. The caller runs it.
    ///   - topic: The topic the events go to.
    public init(producer: KafkaProducer, topic: String) {
        self.producer = producer
        self.topic = KafkaTopic(rawValue: topic)
    }

    /// Sends the batch and returns once Kafka has acknowledged every event.
    ///
    /// Events with the same key are sent one after another, each once the one before it is
    /// acknowledged, so they share a partition in the order given. Events with different keys,
    /// and events with no key, are sent at the same time, so the producer batches them into the
    /// same requests and a batch costs about one round trip, not one per event.
    ///
    /// An event's key is its Kafka key. An event with an empty key is sent without one, and the
    /// producer's partitioner places it. An empty batch returns without sending.
    ///
    /// - Parameter events: The events to publish.
    /// - Throws: Kafka's own `KafkaError` at the first event Kafka does not acknowledge. Events
    ///   already sent may still be delivered; publish the batch again.
    public func publish(_ events: [Event]) async throws {
        let eventsByKey = Self.groupedByKey(events)

        switch eventsByKey.count {
        case 0:
            return
        case 1:
            try await send(eventsByKey[0])
        default:
            // The first failure cancels the rest and is the error rethrown.
            try await withThrowingDiscardingTaskGroup { group in
                for keyEvents in eventsByKey {
                    group.addTask {
                        try await send(keyEvents)
                    }
                }
            }
        }
    }

    /// Sends one key's events in order, each once the one before it is acknowledged.
    private func send(_ events: [Event]) async throws {
        for event in events {
            let key: [UInt8]? = event.key.isEmpty ? nil : event.key
            let message = KafkaProducer.Message(topic: topic, key: key, value: event.value)

            let report = try await producer.sendAndAwait(message)

            if case .failure(let error) = report.status {
                throw error
            }
        }
    }

    /// Splits the batch by key, each key's events in the order given and the keys in the order they first appear.
    ///
    /// An event with no key is a group of its own, since nothing orders it.
    private static func groupedByKey(_ events: [Event]) -> [[Event]] {
        var groups: [[Event]] = []
        var groupIndexByKey: [[UInt8]: Int] = [:]

        for event in events {
            guard !event.key.isEmpty else {
                groups.append([event])
                continue
            }

            if let index = groupIndexByKey[event.key] {
                groups[index].append(event)
            } else {
                groupIndexByKey[event.key] = groups.count
                groups.append([event])
            }
        }

        return groups
    }
}
