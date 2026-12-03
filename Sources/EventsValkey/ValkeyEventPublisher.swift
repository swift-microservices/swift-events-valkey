// Copyright (c) 2026 Zaid Rahhawi
// SPDX-License-Identifier: MIT
// See LICENSE for license information.

public import Events
public import Valkey

#if canImport(FoundationEssentials)
import FoundationEssentials
#else
import Foundation
#endif

/// A publisher that appends one topic's events to a Valkey stream.
///
/// The publisher borrows its client: the composition root builds one `ValkeyClient` or
/// `ValkeyClusterClient`, runs it as a service, and builds a publisher per topic over it. A
/// topic is one stream, and the topic's name is the stream's key.
///
/// ```swift
/// let valkey = ValkeyClient(.hostname("localhost", port: 6379), logger: logger)
/// let loanEventPublisher = ValkeyEventPublisher(
///     client: valkey,
///     topic: "loan-events",
///     retention: .seconds(7 * 24 * 60 * 60)
/// )
///
/// // The client comes before what publishes through it, so it closes after they stop.
/// let serviceGroup = ServiceGroup(services: [valkey, loanEventRelay], logger: logger)
/// ```
///
/// Valkey holds a stream in memory and never drops an entry on its own, so the publisher trims
/// the stream as it publishes: entries older than `retention` are removed. A subscriber that
/// falls further behind than that loses those events.
public struct ValkeyEventPublisher: EventPublisher {
    private typealias Add = XADD<String, [UInt8]>

    private let client: any ValkeyClientProtocol
    private let stream: ValkeyKey
    private let retentionMilliseconds: Int64

    /// Creates a publisher of `topic` that sends through `client`.
    ///
    /// - Parameters:
    ///   - client: The client to send through, a `ValkeyClient` or a `ValkeyClusterClient`. The
    ///     caller runs it.
    ///   - topic: The topic the events go to, which is the key of its stream.
    ///   - retention: How long an event is kept. Older entries are trimmed when a batch is
    ///     published.
    public init(client: some ValkeyClientProtocol, topic: String, retention: Duration) {
        self.client = client
        self.stream = ValkeyKey(topic)

        let (seconds, attoseconds) = retention.components
        self.retentionMilliseconds = seconds * 1000 + attoseconds / 1_000_000_000_000_000
    }

    /// Appends the batch to the stream in one transaction, and returns once Valkey has stored it.
    ///
    /// Each event is one entry of two fields, `key` and `value`, appended in the order given.
    /// The batch is one `MULTI`/`EXEC`, so it costs one round trip and no other client's entry
    /// lands inside it. Its first entry carries the trim: entries older than the retention,
    /// by this process's clock, are removed a whole stream node at a time.
    ///
    /// An empty batch returns without sending.
    ///
    /// - Parameter events: The events to publish.
    /// - Throws: valkey-swift's own `ValkeyClientError` or `ValkeyTransactionError` when Valkey
    ///   did not store the batch. Publish the batch again.
    public func publish(_ events: [Event]) async throws {
        guard !events.isEmpty else {
            return
        }

        let now = Int64(Date.now.timeIntervalSince1970 * 1000)
        let oldestKept = max(0, now - retentionMilliseconds)
        let trim = Add.Trim(strategy: .minid, operator: .approximately, threshold: "\(oldestKept)")

        var commands: [any ValkeyCommand] = []
        commands.reserveCapacity(events.count)

        for (index, event) in events.enumerated() {
            let entry = Add(
                stream,
                trim: index == 0 ? trim : nil,
                idSelector: .autoId,
                data: [
                    Add.Data(field: "key", value: event.key),
                    Add.Data(field: "value", value: event.value),
                ]
            )
            commands.append(entry)
        }

        for result in try await client.transaction(commands) {
            _ = try result.get()
        }
    }
}
