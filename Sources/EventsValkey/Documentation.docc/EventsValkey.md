# ``EventsValkey``

The Valkey driver for `Events`: one topic's events through a Valkey stream.

## Overview

``ValkeyEventPublisher`` is an `EventPublisher` that appends to a stream, and
``ValkeyEventSubscriber`` is a `Service` that runs an `EventHandler` over what a consumer group
reads from it. Both borrow their client: the composition root builds a `ValkeyClient` or a
`ValkeyClusterClient`, runs it as a service, and builds the publisher and the subscriber over it.
One client serves every topic a process publishes and subscribes to.

A topic is one stream, and the topic's name is the stream's key. Publishing appends the batch in
one transaction and returns once Valkey has stored it, so a batch costs one round trip.

A subscriber hands its handler one event at a time, in the order published. An entry is
acknowledged only once the handler returns, so an event the handler has not finished stays in the
group's pending list, and the next subscriber to start in that group is handed it first. While
the handler throws, the same event is handed over again after a pause, and nothing behind it is
read.

The driver uses streams and not `PUBLISH`/`SUBSCRIBE`, which stores nothing: an event published
while its subscriber is away would be lost, and one whose handler throws could not be handed over
again.

This package adds no configuration of its own. The address, TLS, credentials and the connection
pool are set on valkey-swift's `ValkeyClientConfiguration`.

### Example

The composition root builds the client, a publisher and a subscriber over it, and runs the
client before what uses it:

```swift
let valkey = ValkeyClient(.hostname("localhost", port: 6379), logger: logger)

let loanEventPublisher = ValkeyEventPublisher(
    client: valkey,
    topic: "loan-events",
    retention: .seconds(7 * 24 * 60 * 60)
)
let loanEventSubscriber = ValkeyEventSubscriber(
    client: valkey,
    topic: "loan-events",
    group: "catalog",
    handler: loanEventHandler,
    logger: logger
)

let serviceGroup = ServiceGroup(services: [valkey, loanEventRelay, loanEventSubscriber], logger: logger)
```

### What the deployment must provide

- One running subscriber per group. A stream has no partitions, so two subscribers in one group
  share its events between them and a key's events no longer arrive in order. Deploy a
  subscriber as one replica that stops before its replacement starts.
- `maxmemory-policy noeviction` on the server. Under an `allkeys-*` policy Valkey can evict a
  whole stream; with `noeviction` a full server refuses the batch and `publish` throws.
- `appendonly yes` with `appendfsync always`, if an event Valkey has acknowledged must survive a
  crash of the server. With the default `everysec` about two seconds of acknowledged events can
  be lost.
- A connection for each subscriber. A subscriber holds one of the client's pooled connections
  while it waits for events, so a process with many subscribers raises
  `connectionPool.maximumConnectionHardLimit`, which is 20 by default.
- A Valkey user that may run `XGROUP`, `XREADGROUP`, `XACK`, `XADD`, `MULTI` and `EXEC`: the
  driver creates its consumer group, trims its stream and publishes each batch in a transaction.

### Where Valkey gives less than Kafka

- A group cannot scale out and keep a key's events in order, because a stream has no partitions.
- A handler that throws forever holds its whole topic for its group, not one partition.
- An acknowledged event is in the primary's memory. Replication is asynchronous, so a failover
  can lose it.
- A batch whose reply was lost is published again whole, since Valkey has no idempotent producer.
- Retention is the publisher's: it is measured by the publisher's clock, trims a whole stream
  node at a time, and does not cap memory.

## Topics

### Publishing

- ``ValkeyEventPublisher``

### Subscribing

- ``ValkeyEventSubscriber``
