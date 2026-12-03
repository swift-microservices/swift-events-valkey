// Copyright (c) 2026 Zaid Rahhawi
// SPDX-License-Identifier: MIT
// See LICENSE for license information.

import Events
import EventsValkey
import Testing
import Valkey

/// What a publisher and a subscriber promise through a real Valkey: a batch arrives in the order
/// published, an event is handed over again until its handler returns, an entry is acknowledged
/// only once its handler has finished, and a failed read is resumed.
@Suite(
    .requiresValkey,
    .timeLimit(.minutes(2))
)
struct ValkeyEventDeliveryTests {
    private static let borrowed = Event(key: Array("loan-1".utf8), value: [1])
    private static let returned = Event(key: Array("loan-1".utf8), value: [2])

    @Test("A published batch reaches a subscriber in the order published")
    func batchArrivesInOrder() async throws {
        let topic = TestValkey.uniqueName("ordered")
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

        try await TestValkey.publish(batch, to: topic)
        try await TestValkey.subscribe(to: topic, group: TestValkey.uniqueName("group")) { event in
            recorder.record(event)
        } until: {
            await recorder.waitForEvents(batch.count)
        }

        #expect(recorder.events == batch)
    }

    @Test("An event's bytes arrive unchanged, an empty key and bytes that are not UTF-8 included")
    func bytesArriveUnchanged() async throws {
        let topic = TestValkey.uniqueName("bytes")
        let batch = [
            Event(key: [], value: [0x00, 0xFF]),
            Event(key: [0x00, 0xFF], value: []),
        ]
        let recorder = Recorder()

        try await TestValkey.publish(batch, to: topic)
        try await TestValkey.subscribe(to: topic, group: TestValkey.uniqueName("group")) { event in
            recorder.record(event)
        } until: {
            await recorder.waitForEvents(batch.count)
        }

        #expect(recorder.events == batch)
    }

    @Test("An event whose handler throws is handed over again before anything behind it")
    func throwingHandlerIsHandedTheEventAgain() async throws {
        let topic = TestValkey.uniqueName("retried")
        let recorder = Recorder()

        try await TestValkey.publish([Self.borrowed, Self.returned], to: topic)
        try await TestValkey.subscribe(to: topic, group: TestValkey.uniqueName("group")) { event in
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
    func handledEventIsAcknowledged() async throws {
        let topic = TestValkey.uniqueName("handled")
        let group = TestValkey.uniqueName("group")

        let firstRun = Recorder()
        try await TestValkey.publish([Self.borrowed], to: topic)
        try await TestValkey.subscribe(to: topic, group: group) { event in
            firstRun.record(event)
        } until: {
            await firstRun.waitForEvents(1)
        }

        let secondRun = Recorder()
        try await TestValkey.publish([Self.returned], to: topic)
        try await TestValkey.subscribe(to: topic, group: group) { event in
            secondRun.record(event)
        } until: {
            await secondRun.waitForEvents(1)
        }

        #expect(firstRun.events == [Self.borrowed])
        #expect(secondRun.events == [Self.returned])
    }

    @Test("An event its handler never finished is handed to its group first after a restart")
    func unfinishedEventStaysPending() async throws {
        let topic = TestValkey.uniqueName("unfinished")
        let group = TestValkey.uniqueName("group")

        let firstRun = Recorder()
        try await TestValkey.publish([Self.borrowed], to: topic)
        try await TestValkey.subscribe(to: topic, group: group) { event in
            firstRun.record(event)
            throw HandlingError()
        } until: {
            await firstRun.waitForEvents(1)
        }

        let secondRun = Recorder()
        try await TestValkey.publish([Self.returned], to: topic)
        try await TestValkey.subscribe(to: topic, group: group) { event in
            secondRun.record(event)
        } until: {
            await secondRun.waitForEvents(2)
        }

        #expect(secondRun.events == [Self.borrowed, Self.returned])
    }

    @Test("Each group is handed every event")
    func eachGroupIsHandedEveryEvent() async throws {
        let topic = TestValkey.uniqueName("groups")
        let batch = [Self.borrowed, Self.returned]

        let catalog = Recorder()
        let billing = Recorder()
        try await TestValkey.publish(batch, to: topic)
        try await TestValkey.subscribe(to: topic, group: TestValkey.uniqueName("catalog")) { event in
            catalog.record(event)
        } until: {
            await catalog.waitForEvents(batch.count)
        }
        try await TestValkey.subscribe(to: topic, group: TestValkey.uniqueName("billing")) { event in
            billing.record(event)
        } until: {
            await billing.waitForEvents(batch.count)
        }

        #expect(catalog.events == batch)
        #expect(billing.events == batch)
    }

    @Test("A subscriber started before anything is published receives what is published later")
    func subscriberWaitsForItsTopic() async throws {
        let topic = TestValkey.uniqueName("later")
        let recorder = Recorder()

        try await TestValkey.subscribe(to: topic, group: TestValkey.uniqueName("group")) { event in
            recorder.record(event)
        } until: {
            // The subscriber creates the stream with its group, so a stream that exists is a subscriber that has started.
            try await TestValkey.withClient { client in
                while try await client.exists(keys: [ValkeyKey(topic)]) == 0 {
                    try await Task.sleep(for: .milliseconds(20))
                }
            }

            try await TestValkey.publish([Self.borrowed], to: topic)
            await recorder.waitForEvents(1)
        }

        #expect(recorder.events == [Self.borrowed])
    }

    @Test("A subscriber whose read Valkey fails carries on with what is published afterwards")
    func subscriberResumesAfterAFailedRead() async throws {
        let topic = TestValkey.uniqueName("resumed")
        let recorder = Recorder()

        try await TestValkey.subscribe(to: topic, group: TestValkey.uniqueName("group")) { event in
            recorder.record(event)
        } until: {
            try await TestValkey.publish([Self.borrowed], to: topic)
            await recorder.waitForEvents(1)

            // Deleting the stream takes its group with it, so the subscriber's read fails.
            try await TestValkey.withClient { client in
                try await client.del(keys: [ValkeyKey(topic)])
            }

            try await TestValkey.publish([Self.returned], to: topic)
            await recorder.waitForEvents(2)
        }

        #expect(recorder.events == [Self.borrowed, Self.returned])
    }

    @Test("Events older than the retention are trimmed when a batch is published")
    func oldEventsAreTrimmed() async throws {
        let topic = TestValkey.uniqueName("trimmed")
        // More than two stream nodes of entries, since trimming removes whole nodes.
        let old = [Event](repeating: Self.borrowed, count: 250)

        let length = try await TestValkey.withClient { client in
            let publisher = ValkeyEventPublisher(client: client, topic: topic, retention: .milliseconds(1))
            try await publisher.publish(old)
            // Long enough that every entry is older than the retention by the server's clock and by this one.
            try await Task.sleep(for: .milliseconds(500))
            try await publisher.publish([Self.returned])

            return try await client.xlen(ValkeyKey(topic))
        }

        #expect(length < old.count + 1, "Publishing trimmed none of the old entries.")
    }
}

private struct HandlingError: Error {}
