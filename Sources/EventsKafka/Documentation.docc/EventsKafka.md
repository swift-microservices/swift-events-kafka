# ``EventsKafka``

The Kafka driver for `Events`: one topic's events through a `KafkaProducer` and a `KafkaConsumer`.

## Overview

``KafkaEventPublisher`` is an `EventPublisher` that sends through a swift-kafka-client producer,
and ``KafkaEventSubscriber`` is a `Service` that runs an `EventHandler` over what a consumer
receives. Both borrow their client: the composition root builds the producer and the consumer,
runs them as services, and builds the publisher and the subscriber over them. One producer
serves every topic a process publishes, and each subscriber has a consumer of its own, in its own
group.

Publishing returns once Kafka has acknowledged every event in the batch. A key's events are sent
in order, each after the one before it is acknowledged, and different keys at the same time, so a
batch costs about one round trip.

A subscriber hands its handler one event at a time. An event's offset is stored only once the
handler returns, and Kafka commits the stored offsets, so a committed offset never passes an event
the handler has not finished. While the handler throws, the same event is handed over again after
a pause, and nothing behind it is read.

This package adds no configuration of its own. Brokers, TLS, credentials and the consumer group
are set on swift-kafka-client's `KafkaProducerConfig` and `KafkaConsumerConfig`.

### Example

The composition root builds the clients, a publisher and a subscriber over them, and runs the
clients before what uses them:

```swift
var producerConfig = KafkaProducerConfig()
producerConfig.bootstrapServers = brokers
producerConfig.enableIdempotence = true
producerConfig.acks = -1

let (producer, _) = try KafkaProducer.makeProducer(config: producerConfig)
let loanEventPublisher = KafkaEventPublisher(producer: producer, topic: loanEventsTopic)

var consumerConfig = KafkaConsumerConfig()
consumerConfig.bootstrapServers = brokers
consumerConfig.consumptionStrategy = .group(id: "catalog", topics: [KafkaTopic(rawValue: loanEventsTopic)])
consumerConfig.enableAutoOffsetStore = false
consumerConfig.autoOffsetReset = .earliest

let (consumer, messages, _) = try KafkaConsumer.makeConsumer(config: consumerConfig)
let loanEventSubscriber = KafkaEventSubscriber(
    consumer: consumer,
    messages: messages,
    handler: loanEventHandler,
    logger: logger
)

let serviceGroup = ServiceGroup(services: [producer, consumer, loanEventSubscriber], logger: logger)
```

### What the clients must be configured with

- A consumer sets `enableAutoOffsetStore` to `false` and leaves `enableAutoCommit` on. With
  automatic storing left on, the subscriber stops with an error at the first event.
- A consumer sets `autoOffsetReset` to `.earliest`, so a new subscriber reads its topic from the
  oldest event, not from whenever it first started.
- A producer sets `enableIdempotence` to `true` and `acks` to `-1`, so an acknowledged event is
  held by every in-sync replica and a retried request never reorders a key's events.

## Topics

### Publishing

- ``KafkaEventPublisher``

### Subscribing

- ``KafkaEventSubscriber``
