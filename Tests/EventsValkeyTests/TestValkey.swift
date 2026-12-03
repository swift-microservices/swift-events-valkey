// Copyright (c) 2026 Zaid Rahhawi
// SPDX-License-Identifier: MIT
// See LICENSE for license information.

import Events
import EventsValkey
import Logging
import ServiceLifecycle
import Synchronization
import Testing
import Valkey

#if canImport(FoundationEssentials)
import FoundationEssentials
#else
import Foundation
#endif

/// The Valkey server configured for the tests.
///
/// The server comes from `VALKEY_HOST` and `VALKEY_PORT`, with no TLS and no password.
/// `scripts/test.sh` starts one.
enum TestValkey {
    static let logger = Logger(label: "test")

    static var isConfigured: Bool {
        ProcessInfo.processInfo.environment["VALKEY_HOST"] != nil
    }

    static var address: ValkeyServerAddress {
        let environment = ProcessInfo.processInfo.environment
        let host = environment["VALKEY_HOST"] ?? "localhost"
        let port = environment["VALKEY_PORT"].flatMap(Int.init) ?? 6379
        return .hostname(host, port: port)
    }

    /// A name no other test, or earlier run, has used.
    static func uniqueName(_ prefix: String) -> String {
        "\(prefix)-\(UUID().uuidString.lowercased())"
    }

    /// Runs `operation` with a client that lives as long as the call.
    @discardableResult
    static func withClient<Value: Sendable>(
        _ operation: (ValkeyClient) async throws -> Value
    ) async throws -> Value {
        let client = ValkeyClient(address, logger: logger)

        return try await withThrowingTaskGroup(of: Void.self) { tasks in
            tasks.addTask {
                await client.run()
            }
            defer { tasks.cancelAll() }

            return try await operation(client)
        }
    }

    /// Publishes a batch through a client that lives as long as the call.
    static func publish(_ events: [Event], to topic: String, retention: Duration = .seconds(3600)) async throws {
        try await withClient { client in
            let publisher = ValkeyEventPublisher(client: client, topic: topic, retention: retention)
            try await publisher.publish(events)
        }
    }

    /// Subscribes to `topic` in `group` until `operation` returns, then shuts the subscriber and
    /// the client down gracefully, as a `ServiceGroup` does in a worker.
    static func subscribe(
        to topic: String,
        group: String,
        handle: @escaping @Sendable (Event) async throws -> Void,
        until operation: @escaping @Sendable () async throws -> Void
    ) async throws {
        let client = ValkeyClient(address, logger: logger)
        let subscriber = ValkeyEventSubscriber(
            client: client,
            topic: topic,
            group: group,
            handler: ClosureHandler(body: handle),
            retryDelay: .milliseconds(10),
            logger: logger
        )
        // Stopped last first: the subscriber acknowledges its event before the client closes.
        let serviceGroup = ServiceGroup(services: [client, subscriber], logger: logger)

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

/// Fails each test of a suite that needs Valkey when none is configured, rather than skipping it:
/// a driver test with no server proves nothing.
struct RequiresValkeyTrait: SuiteTrait, TestTrait, TestScoping {
    var isRecursive: Bool { true }

    func provideScope(
        for test: Test,
        testCase: Test.Case?,
        performing function: @concurrent @Sendable () async throws -> Void
    ) async throws {
        guard test.isSuite || TestValkey.isConfigured else {
            Issue.record("Set VALKEY_HOST to run against a Valkey server; scripts/test.sh starts one.")
            return
        }
        try await function()
    }
}

extension Trait where Self == RequiresValkeyTrait {
    /// Fails, rather than skips, each test when `VALKEY_HOST` is unset.
    static var requiresValkey: Self { Self() }
}
