# Repository guidelines

This package is the Kafka driver for swift-events. Read this before changing anything.

## What this package is

- One product, `EventsKafka`, of two types: `KafkaEventPublisher`, which conforms to
  swift-events' `EventPublisher`, and `KafkaEventSubscriber`, a `Service` that hands a
  consumer's events to an `EventHandler`.
- Application code names neither. A use case holds `any EventPublisher`, and a handler is an
  `EventHandler` the composition root gives to a `KafkaEventSubscriber`.
- It depends on swift-events, swift-kafka-client, swift-service-lifecycle and swift-log. Nothing
  else. swift-service-lifecycle belongs here and not in swift-events: a consumer loop has to
  run, and swift-kafka-client's own clients are services already.
- Both borrow their client. The composition root builds and runs the `KafkaProducer` and the
  `KafkaConsumer`; this package never builds, runs or closes one.
- `KafkaEventPublisher` sends a key's events in order with `sendAndAwait`, each after the one
  before it is acknowledged, and different keys at the same time. Any event Kafka does not
  acknowledge fails the batch with Kafka's own `KafkaError`, unwrapped.
- `KafkaEventSubscriber` is one loop: hand an event to the handler, retry it in place while the
  handler throws, store its offset once the handler returns. Kafka's automatic commit commits the
  stored offsets.

## What does not belong here

- A configuration layer. Brokers, TLS, credentials, groups and tuning are set on
  swift-kafka-client's own config types, by the application.
- A producer or consumer this package owns. Lifecycle is the composition root's.
- Payload encoding, typed events, an outbox or its relay. Those are the application's.
- Dead-letter topics, or skipping an event on the handler's behalf. A handler returns to move
  past an event.
- Handling more than one event at a time in one subscriber. Order by key depends on it.

## Swift

- Swift 6.3, strict concurrency, `Sendable` everywhere it is meaningful.
- Logger is the last parameter of every initializer that takes one and has no default.
- Tests use Swift Testing, go through `KafkaEventPublisher` and `KafkaEventSubscriber` as a
  composition root wires them, and run against a real Kafka; `scripts/test.sh` starts one. The
  delivery suite fails, rather than skips, when `KAFKA_HOST` is unset. Every behaviour the driver
  promises has a test: a batch arrives with each key's events in order, an event without a key
  arrives, a throwing handler is handed the event again before anything behind it, a handled
  event is not handed to its group again, and an unfinished event is handed to its group again
  after a restart.
- What the publisher does with no broker is proven without one: an unacknowledged batch throws
  a `KafkaError`, and an empty batch returns.
- Doc comments on every public declaration; the DocC catalog is the long-form explanation.
- Use the checked-in `.swift-format`, copied exactly from apple/swift-temporal-sdk at
  `508797b5468dbc532f77c317bf9df0cb3231f5c1`: four-space indentation, 150-column lines,
  and ordered imports. Format all tracked Swift files, including `Package.swift`, and run
  `swift-format lint --strict`. Public documentation remains a repository requirement even
  though this formatter does not enforce it.
- File headers use the compact license format in `.license_header_template`.

## Releases

- Every pull request carries exactly one label: `⚠️ semver/major`, `🆕 semver/minor`,
  `🔨 semver/patch`, or `semver/none`. The label check blocks merging without one.
- Releases are GitHub Releases, created by the Auto Release workflow: run it by hand on `main`
  and it computes the next version from the labels of the pull requests merged since the last
  release, tags it, and writes the notes from `.github/release.yml`. A major bump is refused
  there and is cut by hand.
- Consumers pin by tag, never by branch or path.
- Not released yet. `Package.swift` depends on swift-events' `main` branch until swift-events has
  a tag; replace it with the tagged URL before the first release. The API breakage check in
  `.github/workflows/ci.yml` is off until 1.0.0.

## CI

The standard library CI from the swift-microservices-architect skill
([A library's CI workflows](https://github.com/swift-microservices/swift-microservices-architect-skill/blob/main/skills/swift-microservices-architect/references/delivery.md#a-librarys-ci-workflows)).
Exceptions:

- `kafka_image: apache/kafka:4.1.0` runs the tests in the ci repository's `tests.yml` beside a
  Kafka service, one plaintext KRaft node, because swiftlang's `swift_package_test.yml` cannot
  attach one. The tests reach it through `KAFKA_HOST` and `KAFKA_PORT`.
- The Foundation linking check skips `EventsKafka`
  (`foundation_linking_check_excluded_products`): it depends on swift-kafka-client, which links
  full Foundation. Owned code imports no Foundation. Remove the exclusion when swift-kafka-client
  no longer requires full Foundation.
- `library.yml` is pinned to the ci commit that adds `kafka_image`, ahead of the release that
  carries it. Pin that release's commit once it is out.
