// Copyright (c) 2026 Zaid Rahhawi
// SPDX-License-Identifier: MIT
// See LICENSE for license information.

public import Events
public import Kafka
public import Logging
public import ServiceLifecycle

/// A service that hands one topic's events from Kafka to a handler, in its own consumer group.
///
/// A subscriber is a service that borrows its consumer: the composition root builds a
/// `KafkaConsumer` for the topic and the subscriber's group, builds the subscriber over it and
/// the handler, and runs both in its `ServiceGroup`.
///
/// ```swift
/// var consumerConfig = KafkaConsumerConfig()
/// consumerConfig.consumptionStrategy = .group(id: "catalog", topics: [KafkaTopic(rawValue: loanEventsTopic)])
/// consumerConfig.enableAutoOffsetStore = false
/// consumerConfig.autoOffsetReset = .earliest
///
/// let (consumer, messages, _) = try KafkaConsumer.makeConsumer(config: consumerConfig)
/// let loanEventSubscriber = KafkaEventSubscriber(
///     consumer: consumer,
///     messages: messages,
///     handler: loanEventHandler,
///     logger: logger
/// )
///
/// // The consumer comes before the subscriber, so the handler finishes its event before the
/// // consumer leaves the group.
/// let serviceGroup = ServiceGroup(services: [consumer, loanEventSubscriber], logger: logger)
/// ```
///
/// The consumer's configuration must set `enableAutoOffsetStore` to `false`, and leave
/// `enableAutoCommit` on. The subscriber stores an event's offset only once its handler returns,
/// and Kafka commits the stored offsets, so a committed offset never passes an event the handler
/// has not finished. With `enableAutoOffsetStore` left on, the subscriber stops with an error at
/// the first event.
public struct KafkaEventSubscriber: Service {
    private let consumer: KafkaConsumer
    private let messages: KafkaConsumer.Messages
    private let handler: any EventHandler
    private let retryDelay: Duration
    private let logger: Logger

    /// Creates a subscriber that hands what `consumer` receives to `handler`.
    ///
    /// - Parameters:
    ///   - consumer: The consumer whose offsets to store. The caller runs it.
    ///   - messages: The messages `KafkaConsumer.makeConsumer(config:)` returned beside `consumer`.
    ///   - handler: What handles each event.
    ///   - retryDelay: How long to wait before handing over an event its handler threw on.
    ///   - logger: Where a failed handling and a refused offset are logged.
    public init(
        consumer: KafkaConsumer,
        messages: KafkaConsumer.Messages,
        handler: some EventHandler,
        retryDelay: Duration = .seconds(1),
        logger: Logger
    ) {
        self.consumer = consumer
        self.messages = messages
        self.handler = handler
        self.retryDelay = retryDelay
        self.logger = logger
    }

    /// Hands each message to the handler, one at a time and in the order Kafka delivers them,
    /// until the task is shut down gracefully.
    ///
    /// While the handler throws, the same event is handed over again after the retry delay, and
    /// nothing behind it in the topic is read. Once the handler returns, the event's offset is
    /// stored. On graceful shutdown the event in hand finishes and its offset is stored; an
    /// event that is waiting to be retried is left for the next run.
    ///
    /// A message without a Kafka key arrives as an event with an empty key.
    ///
    /// - Throws: `CancellationError` when the task was cancelled, and any error that stops the
    ///   consumer from delivering at all. An error the handler throws is not rethrown.
    public func run() async throws {
        for try await message in messages.cancelOnGracefulShutdown() {
            let event = Event(key: message.key ?? [], value: message.value)

            guard await handleUntilFinished(event, from: message) else {
                // Shut down or cancelled while the event was unhandled: its offset is not
                // stored, so the next run receives it again.
                break
            }

            try storeOffset(of: message)
        }

        try Task.checkCancellation()
    }

    /// Hands the event over until the handler returns, pausing after each failure.
    ///
    /// - Returns: `false` when the subscriber was shut down or cancelled before the handler
    ///   returned, which leaves the event's offset unstored.
    private func handleUntilFinished(_ event: Event, from message: KafkaConsumer.Message) async -> Bool {
        let retryDelay = self.retryDelay

        while true {
            do {
                try await handler.handle(event)
                return true
            } catch {
                guard !Task.isCancelled else {
                    return false
                }

                logger.error(
                    "Handling the event failed: retrying",
                    metadata: [
                        "topic": "\(message.topic)",
                        "partition": "\(message.partition)",
                        "offset": "\(message.offset)",
                        "error": "\(error)",
                    ]
                )

                do {
                    try await cancelWhenGracefulShutdown {
                        try await Task.sleep(for: retryDelay)
                    }
                } catch {
                    return false
                }
            }
        }
    }

    /// Stores the offset of an event its handler has finished.
    ///
    /// librdkafka refuses to store an offset for a partition this consumer no longer holds, which
    /// happens when a rebalance takes the partition away while its event is being handled or
    /// retried. That is not a failure of the subscriber: the partition's new owner receives the
    /// event again, and the handler is safe to run twice. Every other error, such as a consumer
    /// configured without `enableAutoOffsetStore = false`, stops the subscriber.
    private func storeOffset(of message: KafkaConsumer.Message) throws {
        do {
            try consumer.storeOffset(message)
        } catch let error as KafkaError where error.code == .underlying {
            logger.warning(
                "The event's offset was not stored: it will be handed over again",
                metadata: [
                    "topic": "\(message.topic)",
                    "partition": "\(message.partition)",
                    "offset": "\(message.offset)",
                    "error": "\(error)",
                ]
            )
        }
    }
}
