# Swift Events Valkey

[![Documentation](https://img.shields.io/badge/docc-read_documentation-blue)](https://swiftpackageindex.com/swift-microservices/swift-events-valkey/documentation)
[![Release](https://img.shields.io/github/v/release/swift-microservices/swift-events-valkey)](https://github.com/swift-microservices/swift-events-valkey/releases)
[![Swift versions](https://img.shields.io/endpoint?url=https%3A%2F%2Fswiftpackageindex.com%2Fapi%2Fpackages%2Fswift-microservices%2Fswift-events-valkey%2Fbadge%3Ftype%3Dswift-versions)](https://swiftpackageindex.com/swift-microservices/swift-events-valkey)
[![CI](https://github.com/swift-microservices/swift-events-valkey/actions/workflows/main.yml/badge.svg?branch=main)](https://github.com/swift-microservices/swift-events-valkey/actions/workflows/main.yml)

The Valkey driver for [swift-events](https://github.com/swift-microservices/swift-events). It
publishes one topic's events to a Valkey stream and delivers them to a handler through a consumer
group, at least once and in the order published.

- 🚀 Two types: `ValkeyEventPublisher` is an `EventPublisher` over a Valkey client, and
  `ValkeyEventSubscriber` runs an `EventHandler` over a consumer group
- 📦 Built on [valkey-swift](https://github.com/valkey-io/valkey-swift) 1.6.0, with no
  configuration layer of its own
- ⚡ One client for every topic, and a batch published in one round trip
- 🔧 Swift 6.3, macOS 15 or Linux

🔗 Jump to:
- 📖 [Overview](#-overview)
- 🏁 [Getting Started](#-getting-started)
- 📘 [Documentation](#-documentation)
- 🧰 [Release Info](#-release-info)
- 🛠️ [Support](#%EF%B8%8F-support)

## 📖 Overview

swift-events gives a module `any EventPublisher` to publish one topic's events through, and an
`EventHandler` protocol to react to them. This package provides both for Valkey:
`ValkeyEventPublisher` conforms to `EventPublisher`, and `ValkeyEventSubscriber` is a
ServiceLifecycle `Service` that hands a stream's events to a handler.

Both borrow their client. The composition root builds a `ValkeyClient` or a `ValkeyClusterClient`,
runs it as a service, and builds the publisher and the subscriber over it.

A topic is a [stream](https://valkey.io/topics/streams-intro/), not a `PUBLISH`/`SUBSCRIBE`
channel. A channel stores nothing: an event published while its subscriber is restarting would be
lost, and an event whose handler throws could not be handed over again.

**Key Features:**
- ✅ **Stored before it returns**: `publish` returns once Valkey has stored every event in the
  batch, and otherwise throws valkey-swift's own error
- 🔢 **Ordered**: a subscriber is handed a topic's events in the order they were published, one
  at a time
- 🔁 **At least once**: an entry is acknowledged only once its handler returns, and an
  unacknowledged entry is the first thing the next subscriber in the group is handed
- ⏸️ **Retry in place**: while a handler throws, the same event is handed over again after a
  pause, and nothing behind it is read
- 🛑 **Graceful shutdown**: the event in hand finishes and is acknowledged before the subscriber
  returns, and an idle subscriber stops within a second
- 🩹 **Resumes by itself**: when Valkey fails, the subscriber logs it, waits, and carries on from
  its pending entries

### Compared with the Kafka driver

Valkey is the lighter broker, and it promises less than
[swift-events-kafka](https://github.com/swift-microservices/swift-events-kafka):

- **One subscriber per group.** A stream has no partitions, so a group cannot scale out and keep
  a key's events in order.
- **A stuck handler holds the whole topic** for its group, where Kafka holds one partition.
- **Acknowledged means in the primary's memory.** Replication is asynchronous, so a failover can
  lose an acknowledged event.
- **A batch can be duplicated whole.** Valkey has no idempotent producer: a batch whose reply was
  lost is published again.
- **Retention is the publisher's.** It is measured by the publisher's clock and does not cap
  memory.

Valkey is ahead in one place: a batch is one transaction, so it costs one round trip whatever its
keys.

## 🏁 Getting Started

### Prerequisites

- Swift version: Swift 6.3+
- Platforms: macOS 15+ or Linux
- A Valkey server, standalone or cluster

To install/upgrade Swift, see https://www.swift.org/install/

### Adding as a dependency

Add the package, and the libraries your composition root uses alongside it, to your
`Package.swift`:

```swift
dependencies: [
    .package(url: "https://github.com/swift-microservices/swift-events-valkey.git", from: "0.1.0"),
    .package(url: "https://github.com/valkey-io/valkey-swift.git", from: "1.6.0"),
    .package(url: "https://github.com/apple/swift-log.git", from: "1.15.0"),
],
targets: [
    .executableTarget(
        name: "Catalog",
        dependencies: [
            .product(name: "EventsValkey", package: "swift-events-valkey"),
            .product(name: "Valkey", package: "valkey-swift"),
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

Build one client for the process and a publisher per topic over it, then run the client as a
service. A `ServiceGroup` stops its services in reverse order, so list the client first: it closes
after everything that publishes through it has stopped.

```swift
import EventsValkey
import Logging
import ServiceLifecycle
import Valkey

// The address, TLS, credentials and pool size are set on valkey-swift's own configuration.
let valkey = ValkeyClient(.hostname("localhost", port: 6379), logger: logger)

let loanEventPublisher = ValkeyEventPublisher(
    client: valkey,
    topic: "loan-events",
    // Entries older than this are trimmed as batches are published.
    retention: .seconds(7 * 24 * 60 * 60)
)

// `loanEventRelay` is your own service: it publishes your outbox through `loanEventPublisher`.
let serviceGroup = ServiceGroup(services: [valkey, loanEventRelay], logger: logger)
try await serviceGroup.run()
```

`publish` returns once Valkey has stored the batch. When it throws, which is with valkey-swift's
own `ValkeyClientError` or `ValkeyTransactionError`, publish the whole batch again.

#### Subscribing

Build a subscriber over the client, the topic and the subscriber's own group, then run both as
services. List the client before the subscriber, so the subscriber acknowledges the event in hand
before the client closes.

```swift
// `LoanEventHandler` is your own `EventHandler`: it decodes an event and acts on it.
let loanEventSubscriber = ValkeyEventSubscriber(
    client: valkey,
    topic: "loan-events",
    group: "catalog",
    handler: LoanEventHandler(catalog: catalog),
    logger: logger
)

let serviceGroup = ServiceGroup(services: [valkey, loanEventSubscriber], logger: logger)
try await serviceGroup.run()
```

The subscriber creates its group when it starts, reading the topic from its oldest event. Each
group is handed every event, so give each service that reacts to a topic a group of its own.

Things to know before relying on it:

- **Run one subscriber per group.** Deploy it as one replica that stops before its replacement
  starts. Two subscribers running in one group share its events between them, and a key's events
  no longer arrive in order. If two do overlap, an event is handled twice, never lost.
- **A handler that throws holds its topic.** The same event is handed over again every
  `retryDelay`, one second unless you pass another, and nothing behind it is read. To move past an
  event no retry can make acceptable, log it and return.
- **Handlers must be safe to run twice.** A restart or a republished batch hands an event over
  again.
- **A Valkey fault never ends the subscriber.** A failed read is logged and retried, so a fault
  that does not pass, such as a missing permission, shows as a repeating error in the log. Alert
  on it.
- **A subscriber that falls behind the retention loses events.** Entries older than the
  publisher's `retention` are trimmed whether or not every group has read them.

#### Configuring Valkey

- **`maxmemory-policy noeviction`.** Under an `allkeys-*` policy Valkey can evict a whole stream.
  With `noeviction` a full server refuses the batch and `publish` throws.
- **`appendonly yes` and `appendfsync always`**, if an acknowledged event must survive a crash of
  the server. With the default `everysec` about two seconds of acknowledged events can be lost.
- **`min-replicas-to-write`**, with replicas, to bound what a failover can lose.
- **The connection pool.** A subscriber holds one pooled connection while it waits for events. A
  process with many subscribers raises `connectionPool.maximumConnectionHardLimit`, which is 20
  by default, or gives its subscribers a client of their own.
- **Permissions.** The driver creates its consumer group, trims its stream and publishes each
  batch in a transaction, so its Valkey user needs `XGROUP`, `XREADGROUP`, `XACK`, `XADD`, `MULTI`
  and `EXEC`.
- **Cluster.** A `ValkeyClusterClient` works: a topic is one key, so every command stays in one
  slot. A topic's load sits on one shard, and this package's tests run against a standalone
  server.

## 📘 Documentation

- [API Documentation](https://swiftpackageindex.com/swift-microservices/swift-events-valkey/documentation/eventsvalkey)
  - The full API reference, on Swift Package Index
- [swift-events: Publishing and subscribing](https://swiftpackageindex.com/swift-microservices/swift-events/documentation/events/publishingandsubscribing)
  - What publishing and handling an event promise
- [valkey-swift](https://github.com/valkey-io/valkey-swift) - The client and its configuration
- [Valkey streams](https://valkey.io/topics/streams-intro/) - Streams, consumer groups and the
  pending list

## 🧰 Release Info

- Versioning: [Semantic Versioning](https://semver.org). Not released yet: the public API may
  change until 1.0.0, and CI's API breakage check turns on from that release.
- Release notes: [GitHub Releases](https://github.com/swift-microservices/swift-events-valkey/releases)
- Dependencies: valkey-swift 1.6, swift-events, swift-service-lifecycle 2.13, swift-log 1.15.

## 🛠️ Support

If you have any questions or need help, feel free to reach out by
[opening an issue](https://github.com/swift-microservices/swift-events-valkey/issues).

Pull requests are welcome. Keep a change focused, prove new behaviour with a test, and label the
pull request with its semantic version impact.

### Development

The delivery tests run against a real Valkey server named by `VALKEY_HOST` and `VALKEY_PORT`, and
fail when `VALKEY_HOST` is unset: a driver test with no server proves nothing. `scripts/test.sh`
provides one, a `valkey/valkey` container through `docker` or `container`; with `VALKEY_HOST`
already set, it uses that server instead.

```sh
scripts/test.sh                                                      # starts an ephemeral Valkey, runs swift test, stops it
swift-format lint --strict --recursive Package.swift Sources Tests  # what the soundness check runs
```

## License

MIT. See [LICENSE](LICENSE).
