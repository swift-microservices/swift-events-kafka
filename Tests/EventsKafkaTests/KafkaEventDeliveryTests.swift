// Copyright (c) 2026 Zaid Rahhawi
// SPDX-License-Identifier: MIT
// See LICENSE for license information.

import Events
import Testing

/// What a publisher and a subscriber promise through a real broker: a batch arrives with each key's events in
/// order, an event is handed over again until its handler returns, and a group's offset never
/// passes an event its handler has not finished.
@Suite(
    .requiresKafka,
    .timeLimit(.minutes(2))
)
struct KafkaEventDeliveryTests {
    private static let borrowed = Event(key: Array("loan-1".utf8), value: [1])
    private static let returned = Event(key: Array("loan-1".utf8), value: [2])

    @Test("A published batch reaches a subscriber, each key's events in the order published")
    func batchArrivesOrderedByKey() async throws {
        let topic = TestKafka.uniqueName("ordered")
        let firstLoan = Array("loan-1".utf8)
        let secondLoan = Array("loan-2".utf8)
        let batch = [
            Event(key: firstLoan, value: [1]),
            Event(key: secondLoan, value: [4]),
            Event(key: firstLoan, value: [2]),
            Event(key: secondLoan, value: [5]),
            Event(key: firstLoan, value: [3]),
        ]
        let recorder = Recorder()

        try await TestKafka.publish(batch, to: topic)
        try await TestKafka.subscribe(to: topic, group: TestKafka.uniqueName("group")) { event in
            recorder.record(event)
        } until: {
            await recorder.waitForEvents(batch.count)
        }

        let received = recorder.events
        #expect(received.count == batch.count)
        #expect(received.filter { $0.key == firstLoan }.map(\.value) == [[1], [2], [3]])
        #expect(received.filter { $0.key == secondLoan }.map(\.value) == [[4], [5]])
    }

    @Test("An event without a key is published and arrives with an empty key")
    func eventWithoutAKeyArrives() async throws {
        let topic = TestKafka.uniqueName("keyless")
        let keyless = Event(key: [], value: [7])
        let recorder = Recorder()

        try await TestKafka.publish([keyless], to: topic)
        try await TestKafka.subscribe(to: topic, group: TestKafka.uniqueName("group")) { event in
            recorder.record(event)
        } until: {
            await recorder.waitForEvents(1)
        }

        #expect(recorder.events == [keyless])
    }

    @Test("An event whose handler throws is handed over again before anything behind it")
    func throwingHandlerIsHandedTheEventAgain() async throws {
        let topic = TestKafka.uniqueName("retried")
        let recorder = Recorder()

        try await TestKafka.publish([Self.borrowed, Self.returned], to: topic)
        try await TestKafka.subscribe(to: topic, group: TestKafka.uniqueName("group")) { event in
            // The first time it is handed anything, the handler fails.
            if recorder.record(event) == 1 {
                throw HandlingError()
            }
        } until: {
            await recorder.waitForEvents(3)
        }

        #expect(recorder.events == [Self.borrowed, Self.borrowed, Self.returned])
    }

    @Test("An event its handler finished is not handed to its group again")
    func handledEventIsPassed() async throws {
        let topic = TestKafka.uniqueName("handled")
        let group = TestKafka.uniqueName("group")

        let firstRun = Recorder()
        try await TestKafka.publish([Self.borrowed], to: topic)
        try await TestKafka.subscribe(to: topic, group: group) { event in
            firstRun.record(event)
        } until: {
            await firstRun.waitForEvents(1)
        }

        let secondRun = Recorder()
        try await TestKafka.publish([Self.returned], to: topic)
        try await TestKafka.subscribe(to: topic, group: group) { event in
            secondRun.record(event)
        } until: {
            await secondRun.waitForEvents(1)
        }

        #expect(firstRun.events == [Self.borrowed])
        #expect(secondRun.events == [Self.returned])
    }

    @Test("An event its handler never finished is handed to its group again after a restart")
    func unfinishedEventIsNotPassed() async throws {
        let topic = TestKafka.uniqueName("unfinished")
        let group = TestKafka.uniqueName("group")

        let firstRun = Recorder()
        try await TestKafka.publish([Self.borrowed], to: topic)
        try await TestKafka.subscribe(to: topic, group: group) { event in
            firstRun.record(event)
            throw HandlingError()
        } until: {
            await firstRun.waitForEvents(1)
        }

        let secondRun = Recorder()
        try await TestKafka.subscribe(to: topic, group: group) { event in
            secondRun.record(event)
        } until: {
            await secondRun.waitForEvents(1)
        }

        #expect(secondRun.events == [Self.borrowed])
    }
}

private struct HandlingError: Error {}
