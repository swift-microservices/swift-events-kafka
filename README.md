# Swift Events Kafka

[![Documentation](https://img.shields.io/badge/docc-read_documentation-blue)](https://swiftpackageindex.com/swift-microservices/swift-events-kafka/documentation)
[![Release](https://img.shields.io/github/v/release/swift-microservices/swift-events-kafka)](https://github.com/swift-microservices/swift-events-kafka/releases)
[![Swift versions](https://img.shields.io/endpoint?url=https%3A%2F%2Fswiftpackageindex.com%2Fapi%2Fpackages%2Fswift-microservices%2Fswift-events-kafka%2Fbadge%3Ftype%3Dswift-versions)](https://swiftpackageindex.com/swift-microservices/swift-events-kafka)
[![CI](https://github.com/swift-microservices/swift-events-kafka/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/swift-microservices/swift-events-kafka/actions/workflows/ci.yml)

The Kafka driver for [swift-events](https://github.com/swift-microservices/swift-events). It
publishes one topic's events through a swift-kafka-client `KafkaProducer` and delivers them to a
handler through a `KafkaConsumer`, at least once and in order by key.

- 🚀 Two types: `KafkaEventPublisher` is an `EventPublisher` over a producer, and
  `KafkaEventSubscriber` runs an `EventHandler` over a consumer
- 📦 Built on [swift-kafka-client](https://github.com/swift-server/swift-kafka-client) 1.0.0,
  with no configuration layer of its own
- ⚡ One producer for every topic, and a batch published in about one round trip
- 🔧 Swift 6.3, macOS 15 or Linux

🔗 Jump to:
- 📖 [Overview](#-overview)
- 🏁 [Getting Started](#-getting-started)
- 📘 [Documentation](#-documentation)
- 🧰 [Release Info](#-release-info)
- 🛠️ [Support](#%EF%B8%8F-support)

## 📖 Overview

swift-events gives a module `any EventPublisher` to publish one topic's events through, and an
`EventHandler` protocol to react to them. This package provides both for Kafka:
`KafkaEventPublisher` conforms to `EventPublisher`, and `KafkaEventSubscriber` is a
ServiceLifecycle `Service` that hands a consumer's events to a handler.

Both borrow their client. The composition root builds a `KafkaProducer` and a `KafkaConsumer`,
runs them as services, and builds the publisher and the subscriber over them.

**Key Features:**
- ✅ **Acknowledged publishing**: `publish` returns once Kafka has acknowledged every event in
  the batch, and otherwise throws Kafka's own `KafkaError`
- 🔑 **Ordered by key**: a key's events are sent one after another and share a partition, while
  different keys are sent at the same time
- 🔁 **At least once**: an event's offset is stored only once its handler returns, so a committed
  offset never passes an event the handler has not finished
- ⏸️ **Retry in place**: while a handler throws, the same event is handed over again after a
  pause, and nothing behind it is read
- 🛑 **Graceful shutdown**: the event in hand finishes and its offset is stored before the
  subscriber returns

## 🏁 Getting Started

### Prerequisites

- Swift version: Swift 6.3+
- Platforms: macOS 15+ or Linux
- A Kafka cluster

To install/upgrade Swift, see https://www.swift.org/install/

### Adding as a dependency

Add the package, and the libraries your composition root uses alongside it, to your
`Package.swift`:

```swift
dependencies: [
    .package(url: "https://github.com/swift-microservices/swift-events-kafka.git", from: "1.0.0"),
    .package(url: "https://github.com/swift-server/swift-kafka-client.git", from: "1.0.0"),
    .package(url: "https://github.com/apple/swift-log.git", from: "1.15.0"),
],
targets: [
    .executableTarget(
        name: "Catalog",
        dependencies: [
            .product(name: "EventsKafka", package: "swift-events-kafka"),
            .product(name: "Kafka", package: "swift-kafka-client"),
            .product(name: "Logging", package: "swift-log"),
        ]
    ),
]
```

Only the composition root needs this package. A target that publishes or handles events imports
only `Events`, from [swift-events](https://github.com/swift-microservices/swift-events), which
has no dependencies.

### Usage

#### Publishing

Build one producer for the process and a publisher per topic over it, then run the producer as a
service. A `ServiceGroup` stops its services in reverse order, so list the producer first: it
flushes after everything that publishes through it has stopped.

```swift
import EventsKafka
import Kafka
import Logging
import ServiceLifecycle

var producerConfig = KafkaProducerConfig()
producerConfig.bootstrapServers = ["localhost:9092"]
// Each message is written once, and acknowledged only once every in-sync replica holds it.
producerConfig.enableIdempotence = true
producerConfig.acks = -1

let (producer, _) = try KafkaProducer.makeProducer(config: producerConfig)
let loanEventPublisher = KafkaEventPublisher(producer: producer, topic: "loan-events")

// `loanEventRelay` is your own service: it publishes your outbox through `loanEventPublisher`.
let serviceGroup = ServiceGroup(services: [producer, loanEventRelay], logger: logger)
try await serviceGroup.run()
```

`publish` returns once Kafka has acknowledged every event. When it throws, which is with Kafka's
own `KafkaError`, some of the batch may have been delivered: publish the whole batch again.

#### Subscribing

Build a consumer for the topic in the subscriber's own group and a subscriber over it and its
messages, then run both as services. List the consumer before the subscriber, so the handler
finishes its event before the consumer leaves the group.

```swift
var consumerConfig = KafkaConsumerConfig()
consumerConfig.bootstrapServers = ["localhost:9092"]
consumerConfig.consumptionStrategy = .group(
    id: "catalog",
    topics: [KafkaTopic(rawValue: "loan-events")]
)
// The subscriber stores an offset once its handler returns; Kafka commits what is stored.
consumerConfig.enableAutoOffsetStore = false
// A new subscriber reads the topic from its oldest event.
consumerConfig.autoOffsetReset = .earliest

let (consumer, messages, _) = try KafkaConsumer.makeConsumer(config: consumerConfig)
// `LoanEventHandler` is your own `EventHandler`: it decodes an event and acts on it.
let loanEventSubscriber = KafkaEventSubscriber(
    consumer: consumer,
    messages: messages,
    handler: LoanEventHandler(catalog: catalog),
    logger: logger
)

let serviceGroup = ServiceGroup(services: [consumer, loanEventSubscriber], logger: logger)
try await serviceGroup.run()
```

Things to know before relying on it:

- **Set `enableAutoOffsetStore` to `false`.** Left on, Kafka would commit an event's offset
  before its handler finished, so the subscriber refuses to run that way: it stops with an error
  at the first event.
- **A handler that throws holds its partition.** The same event is handed over again every
  `retryDelay`, one second unless you pass another, and nothing behind it is read. To move past an
  event no retry can make acceptable, log it and return.
- **Handlers must be safe to run twice.** A restart, a rebalance or a republished batch hands an
  event over again.
- **One consumer per subscriber.** Each subscriber takes a consumer of its own, so a handler that
  is stuck on one topic does not hold another.

## 📘 Documentation

- [API Documentation](https://swiftpackageindex.com/swift-microservices/swift-events-kafka/documentation/eventskafka)
  - The full API reference, on Swift Package Index
- [swift-events: Publishing and subscribing](https://swiftpackageindex.com/swift-microservices/swift-events/documentation/events/publishingandsubscribing)
  - What publishing and handling an event promise
- [swift-kafka-client](https://github.com/swift-server/swift-kafka-client) - The producer, the
  consumer and their configuration

## 🧰 Release Info

- Versioning: [Semantic Versioning](https://semver.org). Not released yet: the public API may
  change until 1.0.0, and CI's API breakage check turns on from that release.
- Release notes: [GitHub Releases](https://github.com/swift-microservices/swift-events-kafka/releases)
- Dependencies: swift-kafka-client 1.0, swift-events, swift-service-lifecycle 2.13, swift-log
  1.15.

## 🛠️ Support

If you have any questions or need help, feel free to reach out by
[opening an issue](https://github.com/swift-microservices/swift-events-kafka/issues).

Pull requests are welcome. Keep a change focused, prove new behaviour with a test, and label the
pull request with its semantic version impact.

### Development

The delivery tests run against a real Kafka broker named by `KAFKA_HOST` and `KAFKA_PORT`, and
fail when `KAFKA_HOST` is unset: a driver test with no broker proves nothing. `scripts/test.sh`
provides one, an `apache/kafka` container through `docker` or `container`; with `KAFKA_HOST`
already set, it uses that broker instead.

```sh
scripts/test.sh                                                      # starts an ephemeral Kafka, runs swift test, stops it
swift-format lint --strict --recursive Package.swift Sources Tests  # what the soundness check runs
```

## License

MIT. See [LICENSE](LICENSE).
