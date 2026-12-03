// Copyright (c) 2026 Zaid Rahhawi
// SPDX-License-Identifier: MIT
// See LICENSE for license information.

public import Events
public import Logging
public import ServiceLifecycle
public import Valkey

/// A service that hands one topic's events from a Valkey stream to a handler, in its own group.
///
/// A subscriber is a service that borrows its client: the composition root builds one
/// `ValkeyClient` or `ValkeyClusterClient`, builds the subscriber over it and the handler, and
/// runs both in its `ServiceGroup`.
///
/// ```swift
/// let valkey = ValkeyClient(.hostname("localhost", port: 6379), logger: logger)
/// let loanEventSubscriber = ValkeyEventSubscriber(
///     client: valkey,
///     topic: "loan-events",
///     group: "catalog",
///     handler: loanEventHandler,
///     logger: logger
/// )
///
/// // The client comes before the subscriber, so the subscriber acknowledges the event in hand
/// // before the client closes.
/// let serviceGroup = ServiceGroup(services: [valkey, loanEventSubscriber], logger: logger)
/// ```
///
/// The subscriber creates its consumer group when it starts, reading the stream from its oldest
/// entry. An entry is acknowledged only once the handler returns, so an event the handler has not
/// finished stays in the group's pending list, and whichever subscriber starts next in that group
/// is handed it first.
///
/// Run one subscriber per group. A stream has no partitions: two subscribers running in one
/// group would share its events between them, and a key's events would no longer arrive in order.
public struct ValkeyEventSubscriber: Service {
    private typealias ReadGroup = XREADGROUP<String, String, String>

    /// Reads what this group was handed and has not acknowledged.
    private static let pendingEntries = "0"
    /// Reads what this group was never handed.
    private static let newEntries = ">"
    /// How many entries one read asks for.
    private static let readCount = 16
    /// How long a read for new entries waits at the server.
    ///
    /// It is also how long shutdown can take while the subscriber is idle: a read is never
    /// cancelled, so shutdown is noticed once the read in flight returns.
    private static let readBlockMilliseconds = 1000

    private let client: any ValkeyClientProtocol
    private let topic: String
    private let stream: ValkeyKey
    private let group: String
    private let handler: any EventHandler
    private let retryDelay: Duration
    private let logger: Logger

    /// Creates a subscriber that hands the events of `topic` to `handler`, in `group`.
    ///
    /// - Parameters:
    ///   - client: The client to read through, a `ValkeyClient` or a `ValkeyClusterClient`. The
    ///     caller runs it. The subscriber holds one of its pooled connections while it waits.
    ///   - topic: The topic to read, which is the key of its stream.
    ///   - group: The consumer group, one per service that reacts to the topic. Each group is
    ///     handed every event.
    ///   - handler: What handles each event.
    ///   - retryDelay: How long to wait before handing over an event its handler threw on, and
    ///     before reading again after Valkey failed.
    ///   - logger: Where a failed handling and a failed read are logged.
    public init(
        client: some ValkeyClientProtocol,
        topic: String,
        group: String,
        handler: some EventHandler,
        retryDelay: Duration = .seconds(1),
        logger: Logger
    ) {
        self.client = client
        self.topic = topic
        self.stream = ValkeyKey(topic)
        self.group = group
        self.handler = handler
        self.retryDelay = retryDelay
        self.logger = logger
    }

    /// Hands each event to the handler, one at a time and in the order published, until the
    /// task is shut down gracefully.
    ///
    /// The group's pending entries come first, then new ones. While the handler throws, the
    /// same event is handed over again after the retry delay, and nothing behind it is read.
    /// Once the handler returns, the entry is acknowledged. On graceful shutdown the event in
    /// hand finishes and is acknowledged; an event that is waiting to be retried stays pending
    /// for the next run. An idle subscriber notices shutdown within a second, when its read
    /// for new entries returns.
    ///
    /// When Valkey fails, the failure is logged and, after the retry delay, the subscriber
    /// starts again from the pending entries. A fault that does not pass, such as a missing
    /// permission, therefore shows as a repeating error in the log and never ends the service.
    ///
    /// - Throws: `CancellationError` when the task was cancelled. An error the handler throws,
    ///   and an error from Valkey, are not rethrown.
    public func run() async throws {
        let retryDelay = self.retryDelay

        while !Task.isShuttingDownGracefully {
            try Task.checkCancellation()

            do {
                try await handEntriesUntilShutdown()
            } catch let error as ValkeyClientError {
                // A cancelled task fails its read too, and that is not Valkey failing.
                try Task.checkCancellation()

                logger.error(
                    "Reading the topic failed: resuming from its pending entries",
                    metadata: [
                        "topic": "\(topic)",
                        "group": "\(group)",
                        "error": "\(error)",
                    ]
                )
                try? await cancelWhenGracefulShutdown {
                    try await Task.sleep(for: retryDelay)
                }
            }
        }
    }

    /// Creates the group if it is new, then hands over its pending entries followed by new
    /// ones, returning once the subscriber is shut down or cancelled.
    private func handEntriesUntilShutdown() async throws {
        try await createGroup()

        var position = Self.pendingEntries

        while !Task.isShuttingDownGracefully, !Task.isCancelled {
            let entries = try await readEntries(from: position)

            if entries.isEmpty, position == Self.pendingEntries {
                // Nothing is pending any more: carry on with what the group was never handed.
                position = Self.newEntries
                continue
            }

            for entry in entries {
                // Entries behind the one in hand stay pending for the next run.
                guard !Task.isShuttingDownGracefully, !Task.isCancelled else {
                    return
                }

                guard let event = Self.event(from: entry) else {
                    // A pending entry the publisher has trimmed comes back without its fields,
                    // and so does anything this driver did not write.
                    logger.warning(
                        "An entry holds no event: skipping it",
                        metadata: [
                            "topic": "\(topic)",
                            "group": "\(group)",
                            "id": "\(entry.id)",
                        ]
                    )
                    try await acknowledge(entry.id)
                    continue
                }

                guard await handleUntilFinished(event, id: entry.id) else {
                    return
                }

                try await acknowledge(entry.id)
            }
        }
    }

    /// Hands the event over until the handler returns, pausing after each failure.
    ///
    /// - Returns: `false` when the subscriber was shut down or cancelled before the handler
    ///   returned, which leaves the entry pending.
    private func handleUntilFinished(_ event: Event, id: String) async -> Bool {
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
                        "topic": "\(topic)",
                        "group": "\(group)",
                        "id": "\(id)",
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

    /// Creates the group at the stream's oldest entry.
    ///
    /// The stream is created with it if nothing was published yet. A group that exists is left as it is.
    private func createGroup() async throws {
        do {
            try await client.xgroupCreate(stream, group: group, idSelector: .id("0"), mkstream: true)
        } catch {
            guard Self.groupAlreadyExists(error) else {
                throw error
            }
        }
    }

    /// Reads up to a batch of entries for the group, waiting at the server only for new ones.
    ///
    /// The consumer's name is the group's name, so whichever subscriber runs in the group reads
    /// the one pending list.
    private func readEntries(from position: String) async throws -> [XREADGroupMessage] {
        let command = ReadGroup(
            groupBlock: ReadGroup.GroupBlock(group: group, consumer: group),
            count: Self.readCount,
            milliseconds: position == Self.newEntries ? Self.readBlockMilliseconds : nil,
            streams: ReadGroup.Streams(keys: [stream], ids: [position])
        )

        let reply = try await client.execute(command)
        return reply?.streams.first?.messages ?? []
    }

    /// Acknowledges an entry its handler has finished, which removes it from the pending list.
    private func acknowledge(_ id: String) async throws {
        try await client.xack(stream, group: group, ids: [id])
    }

    /// The event an entry holds, or `nil` when the entry has no `value` field.
    private static func event(from entry: XREADGroupMessage) -> Event? {
        guard let fields = entry.fields, let value = fields.first(where: { $0.key == "value" })?.value else {
            return nil
        }

        let key = fields.first(where: { $0.key == "key" })?.value
        return Event(key: key.map { Array($0) } ?? [], value: Array(value))
    }

    /// Whether Valkey refused to create a group because it already exists.
    private static func groupAlreadyExists(_ error: any Error) -> Bool {
        guard let error = error as? ValkeyClientError, error.errorCode == .commandError else {
            return false
        }

        return error.message?.hasPrefix("BUSYGROUP") == true
    }
}
