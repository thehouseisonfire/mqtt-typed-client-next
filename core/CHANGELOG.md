# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

This is the core crate of [`mqtt-typed-client`](https://github.com/thehouseisonfire/mqtt-typed-client-next).
For the full, user-facing changelog see the
[workspace CHANGELOG](https://github.com/thehouseisonfire/mqtt-typed-client-next/blob/main/CHANGELOG.md).

## [Unreleased]

- `SubscriptionBuilder::with_pattern` supports reordered named wildcards
  and preserves existing parameter bindings across overrides.

## [0.5.0-rc.1] - 2026-12-29

- Queued subscription setup survives a session reset. Late grants update
  the cached QoS, and closed registrations no longer cause retry conflicts.
- The event loop checks RPC deadlines before publishing. MQTT 3.1.1 rejects
  unsupported publish properties locally. Transport loss during graceful
  draining reports `DisconnectReason::ShutdownInterrupted`.

- MQTT 5 rejects resumes without local state. Reconnect restores granted
  QoS before admitting waiting publishers. Shutdown skips restoration,
  drains the routing inbox and allows nonblocking connection drop.

- Restoration survives repeated reconnects and retained-message bursts.
  Failed subscriptions release their registrations and preserve existing
  QoS. RPC deadlines include reconnects. Aborted connections report a
  terminal state.

- Subscription setup waits for broker acceptance. Shutdown drains queued
  publishes with a configurable deadline.

- **Breaking** — rumqttc-next handles MQTT 3.1.1 and MQTT 5 in every build.
  Remove backend selection features from your Cargo manifest. See the
  [workspace changelog](https://github.com/thehouseisonfire/mqtt-typed-client-next/blob/main/CHANGELOG.md) for the migration details.

## [0.4.1] - 2026-07-27

Documentation only. `Transport`'s WebSocket-over-TLS advice was wrong on the
default backend and silently disabled encryption — see the
[workspace CHANGELOG](https://github.com/holovskyi/mqtt-typed-client/blob/main/CHANGELOG.md)
for the details and what to check in your own configuration.

## [0.4.0] - 2026-07-26

Core carries essentially the whole 0.4 release; the user-facing detail lives in
the [workspace CHANGELOG](https://github.com/holovskyi/mqtt-typed-client/blob/main/CHANGELOG.md).

### Added
- **MQTT 5 on upstream `rumqttc::v5`** — protocol chosen at connect
  (`?protocol=5` / `ProtocolVersion::V5`), v5 PUBLISH properties on send
  (`publish_with` + `PublishOptions`) and on receive (`Mqtt5Meta`), v5 reason
  codes, session expiry.
- **Typed request/response (RPC)** built on `response_topic` +
  `correlation_data`: `MqttRpcCaller`, `MqttRpcResponder`, `RpcRequest`,
  `PendingReply`, `RequestError`, `RpcOptions`, `CallOptions`; the push form
  `serve` / `serve_shared` with `ServeOptions` (bounded concurrency, handler
  timeout).
- **Shared subscriptions (`$share`)** on the subscription builder, with
  `ShareGroup` and the conflict errors that keep one filter's subscription
  identity consistent on a connection.
- **MQTT 5 subscribe options** — `with_no_local`, `with_retain_as_published`,
  `with_retain_handling`.
- **`TextSerializer` / `RawBytesSerializer`** for bare-value interop.
- **The backend seam**: `MqttBackend` / `MqttEventSource` / `MqttBackendFactory`
  plus the `Capabilities` lattice replacing the old `is_v5` checks, and a second
  implementation behind `backend-rumqttc-next` (the maintained rumqttc fork,
  EXPERIMENTAL, Rust 1.89+). Exactly one `backend-*` feature must be enabled.

### Changed (BREAKING)
- A backend feature is now mandatory (`backend-rumqttc` is in `default`, so only
  `--no-default-features` builds are affected).
- Every publish returns `Result<PublishReceipt, _>`; `IncomingMessage`,
  `DecodeFailure` and `SubscriptionError` are `#[non_exhaustive]`; the builder
  count-knobs take `usize` and reject `0`.
- Edition 2024 (MSRV stays 1.85.1).

## [0.3.0] - 2026-07-10

### Changed — public API de-leak (BREAKING)
- The public API no longer exposes `rumqttc` types (three documented exemptions:
  the semver-exempt `backend` module, the `rustls` re-export, and `QoS`'s optional
  rumqttc conversions). This includes own error types (`ConnectReasonCode`,
  `BackendError`, `ClientOperationError`, `UrlParseError`, all error enums
  `#[non_exhaustive]`), a `ConnectionOptions` facade with `SessionPolicy` /
  `ProtocolVersion` / own `Transport`/`TlsConfig` replacing `rumqttc::MqttOptions`,
  and protocol-neutral `QoS` in the public API. See the
  [workspace CHANGELOG](https://github.com/holovskyi/mqtt-typed-client/blob/main/CHANGELOG.md)
  for the full 0.2 → 0.3 migration table.

### Added
- Per-message metadata: `MessageMeta` (`qos`, `retain`, `dup`, plus a reserved
  `v5: Option<Mqtt5Meta>` slot, always `None` on MQTT 3.1.1) delivered with every
  message; `MessageMeta::new` is public.
- Configurable per-subscription backpressure: `SubscriptionConfig` gained
  `channel_capacity`, `slow_send_timeout`, and `max_parked_messages` (were
  hardcoded), with matching builder methods; `dropped_messages() -> u64` on the
  subscriber types reports messages dropped when the consumer cannot keep up.
- Connection state observability: `MqttClient::connection_state() ->
  watch::Receiver<ConnectionState>` reports the lifecycle via own
  `#[non_exhaustive]` protocol-neutral `ConnectionState` / `DisconnectReason` enums.
- `unstable-backend-api` feature: `ConnectionOptions::backend_tweak` for raw
  backend-options access (semver-exempt).

### Changed (BREAKING)
- Mid-layer `MqttSubscriber::receive()` now yields `ReceiveEvent` with named
  structs `IncomingMessage<T> { topic, meta, payload }` and
  `DecodeFailure<E> { topic, meta, error }` instead of tuples.
- `SubscriptionConfig` is now `#[non_exhaustive]`; `Subscriber::new` is now
  `pub(crate)`; `FromMqttMessage::from_mqtt_message` gained a
  `meta: Arc<MessageMeta>` argument.

### Fixed
- Slow-consumer message reordering: delivery is now strictly FIFO per subscriber
  (at most one in-flight send; buffer → grace → drop, drops never reorder).
- Zombie consumers on terminal event-loop death: subscriber channels are now
  closed on terminal death, so `receive()` yields `None` and consumer loops end.

## [0.2.0] - 2026-06-27

### Added
- Multi-serializer support: `MqttClient::clone_with_serializer::<S>()` and
  `clone_with_custom_serializer(serializer)`.

### Changed
- The topic engine was extracted into the standalone
  [`mqtt-topic-engine`](https://crates.io/crates/mqtt-topic-engine) crate; its
  public types remain available through `mqtt_typed_client_core::topic::*`
  (v0.1.0 submodule paths preserved via re-exports).
- Upgraded `rumqttc` from 0.24 to 0.25.1.

### Removed
- **BREAKING:** the incidentally-public matcher internals `TopicMatcherNode<T>`
  and the `Len` trait are no longer part of the public API.

## [0.1.0] - 2025-07-27

- Initial release (published as part of `mqtt-typed-client` 0.1.0).
