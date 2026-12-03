# Repository guidelines

This package is the Valkey driver for swift-events. Read this before changing anything.

## What this package is

- One product, `EventsValkey`, of two types: `ValkeyEventPublisher`, which conforms to
  swift-events' `EventPublisher`, and `ValkeyEventSubscriber`, a `Service` that hands a stream's
  events to an `EventHandler`.
- Application code names neither. A use case holds `any EventPublisher`, and a handler is an
  `EventHandler` the composition root gives to a `ValkeyEventSubscriber`.
- It depends on swift-events, valkey-swift, swift-service-lifecycle and swift-log. Nothing else.
- Both borrow their client, taken as `some ValkeyClientProtocol` and stored as `any`, so a
  `ValkeyClusterClient` works as well as a `ValkeyClient`. The composition root builds and runs
  the client; this package never builds, runs or closes one. A single `ValkeyConnection` also
  conforms and must not be passed: a waiting subscriber would block it.
- A topic is one stream, and the topic's name is the stream's key. An event is one entry of two
  fields, `key` and `value`, both raw bytes. The event's key is a field value, never a field
  name, because valkey-swift decodes field names as `String`.
- Streams, never `PUBLISH`/`SUBSCRIBE`. A channel stores nothing, so both rules of the
  swift-events contract would fail.
- `ValkeyEventPublisher` appends a batch as one `MULTI`/`EXEC` of `XADD`s. The first `XADD`
  trims with `MINID ~`, at now minus the required `retention`, by `Date.now`. A batch Valkey
  does not store fails with valkey-swift's own `ValkeyClientError` or `ValkeyTransactionError`,
  unwrapped.
- `ValkeyEventSubscriber` is one loop: create the group at `0` with `MKSTREAM` (a group that
  exists is left alone), read the pending entries from `0` until none are left, then read new
  ones with `>`, and `XACK` each entry once its handler returns. While the handler throws, the
  event is retried in place.
- The consumer's name is the group's name, with no parameter for it, so whichever subscriber
  starts in a group reads the group's one pending list, with no idle timer and no `XAUTOCLAIM`.
- When Valkey fails a read or an `XACK`, the subscriber logs it, waits `retryDelay` and starts
  again from the group and its pending entries. `run()` ends only on shutdown or cancellation.
- An entry with no `value` field, which is what a trimmed pending entry comes back as, is
  acknowledged and skipped with a warning.
- The read count (16) and the read's wait at the server (1 second) are constants.
- No Valkey command is ever cancelled. Shutdown is checked between reads, so an idle subscriber
  stops within the read's wait. Cancelling a command makes valkey-swift close its connection,
  and on macOS that path crashes the process (valkey-swift 1.6.0 with swift-nio 2.105), so the
  short wait replaced a cancelled read. Only the pauses, which are `Task.sleep`, are cancelled
  on shutdown.

## What does not belong here

- A configuration layer. The address, TLS, credentials and the pool are set on valkey-swift's
  own configuration, by the application.
- A client this package owns. Lifecycle is the composition root's.
- A lease or a lock that keeps a second subscriber out of a group. It was weighed and rejected:
  it cannot be made safe across a failover or a pause, and gives no more than an orchestrator
  running one replica. The README states the rule instead.
- A consumer name parameter, an idle timer, or claiming another consumer's entries.
- `cancelWhenGracefulShutdown` or any other cancellation around a Valkey command.
- `WAIT` or `WAITAOF` after publishing. A short count would need an error type of this
  package's own.
- An error type of any kind. valkey-swift's errors pass through.
- Payload encoding, typed events, an outbox or its relay. Those are the application's.
- Dead-letter streams, or skipping an event on the handler's behalf. A handler returns to move
  past an event.
- Handling more than one event at a time in one subscriber. Order depends on it.

## Swift

- Swift 6.3, strict concurrency, `Sendable` everywhere it is meaningful.
- Logger is the last parameter of every initializer that takes one and has no default.
- Tests use Swift Testing, go through `ValkeyEventPublisher` and `ValkeyEventSubscriber` as a
  composition root wires them, and run against a real Valkey; `scripts/test.sh` starts one. The
  delivery suite fails, rather than skips, when `VALKEY_HOST` is unset. Every behaviour the driver
  promises has a test: a batch arrives in the order published; an event's bytes arrive unchanged,
  an empty key and bytes that are not UTF-8 included; a throwing handler is handed the event
  again before anything behind it; a handled event is not handed to its group again; an
  unfinished event is handed to its group first after a restart; each group is handed every
  event; a subscriber started before anything is published receives what is published later; a
  subscriber whose read fails carries on; and events older than the retention are trimmed.
- What the publisher does with no server is proven without one: a batch that is not stored
  throws a `ValkeyClientError`, and an empty batch returns.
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
  a tag; replace it with the tagged URL before the first release. The API breakage check in the
  CI workflows is off until 1.0.0.

## CI

The standard library CI from the swift-microservices-architect skill
([A library's CI workflows](https://github.com/swift-microservices/swift-microservices-architect-skill/blob/main/skills/swift-microservices-architect/references/delivery.md#a-librarys-ci-workflows)):
`pull_request.yml` and `main.yml` call the ci repository's `library.yml`, which starts the
`valkey_image` beside the tests and sets `VALKEY_HOST` and `VALKEY_PORT`, so the delivery suite
runs in CI. The documentation check reads `.spi.yml`'s `documentation_targets`.
