// Copyright (c) 2026 Zaid Rahhawi
// SPDX-License-Identifier: MIT
// See LICENSE for license information.

import Events
import EventsValkey
import Testing
import Valkey

/// What a publisher does with no server to reach, which needs no Valkey to prove.
@Suite(.timeLimit(.minutes(1)))
struct ValkeyEventPublisherTests {
    /// A client with nothing listening at its server, which gives up connecting after a moment.
    private let client: ValkeyClient

    init() {
        var configuration = ValkeyClientConfiguration()
        configuration.connectionPool.circuitBreakerTripAfter = .milliseconds(200)
        client = ValkeyClient(.hostname("127.0.0.1", port: 1), configuration: configuration, logger: TestValkey.logger)
    }

    @Test("A batch Valkey does not store fails with valkey-swift's error")
    func unstoredBatchThrowsValkeyClientError() async throws {
        let client = self.client
        let publisher = ValkeyEventPublisher(client: client, topic: "unreachable", retention: .seconds(3600))
        let batch = [Event(key: Array("loan-1".utf8), value: [1])]

        await withTaskGroup(of: Void.self) { tasks in
            tasks.addTask {
                await client.run()
            }
            defer { tasks.cancelAll() }

            await #expect(throws: ValkeyClientError.self) {
                try await publisher.publish(batch)
            }
        }
    }

    @Test("An empty batch returns without sending")
    func emptyBatchReturns() async {
        let publisher = ValkeyEventPublisher(client: client, topic: "unreachable", retention: .seconds(3600))

        await #expect(throws: Never.self) {
            try await publisher.publish([])
        }
    }
}
