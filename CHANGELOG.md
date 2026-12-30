# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Runtime patterns may reorder named wildcards for subscriptions, publishers
  and Last Wills. Arguments keep their declared order and subscription
  filters follow their names across overrides. Anonymous wildcards remain
  positional. See [the example](examples/007_custom_patterns.rs).

## [0.5.0-rc.1] - 2026-12-29

### Fixed

- MQTT 5 connect returns `ConnectionEstablishmentError::MissingSessionState`
  when the broker resumes a session without matching local state.
- Subscriptions waiting for capacity retry after a session reset. The
  client observes late QoS grants for cancelled upgrades and removes
  closed registrations before checking for conflicting options.
- Publishers waiting for capacity stay blocked through restoration.
  MQTT 3.1.1 rejects MQTT 5 publish properties before queueing.
- Transport loss during shutdown draining now reports `ShutdownInterrupted`
  immediately. Shutdown during reconnect still waits for CONNACK.
- Routing continues parked deliveries under control queue pressure and
  drains accepted messages before terminal cleanup. MQTT 5 reads one packet
  per batch by default to preserve publishes preceding a broker DISCONNECT.
- Dropping a connection while reading its state no longer deadlocks.
- Subscription restoration keeps routing messages under backpressure and
  waits for outstanding acknowledgements across repeated reconnects.
  Failed upgrades preserve prior QoS. Failed or cancelled subscriptions
  are cleaned up even if the unsubscribe queue fills.
- RPC calls share one deadline across reconnects, publication and reply.
  The event loop discards expired requests before backend admission.
- Dropping the connection or cancelling shutdown reports
  `DisconnectReason::Aborted` and preserves any earlier terminal reason.
- Subscriptions and RPC setup now wait for SUBACK, preventing an immediate
  publish from overtaking its subscription. Rejection and timeout are typed
  errors. Configure the default five seconds via
  `MqttClientConfig::with_subscription_timeout`.
- Shutdown drains queued publishes across client clones before disconnecting.
  The whole operation defaults to five seconds. Use `shutdown_with_timeout`
  to change it. A missed deadline terminates the session with
  `MqttClientError::ShutdownTimeout`.

### Added

- Mosquitto is available on `127.0.0.1:1884` for local tests. CI runs the
  integration suites against both Mosquitto and EMQX.
- rumqttc-next reports invalid requests as
  `ClientOperationError::InvalidRequest`.

- **`TlsConfig::Pem(PemTls)`** — configure TLS from PEM bytes instead of a
  rustls `ClientConfig`:

  ```rust
  let tls = TlsConfig::Pem(PemTls::with_ca(std::fs::read("ca.pem")?));
  ```

  `TlsConfig::Rustls` still exists and still gives you full control, but it
  names a type from the backend's TLS stack; `PemTls` names nothing, so it is
  the variant to reach for first. `with_client_auth` takes a named
  `PemClientAuth { cert_chain, key }` rather than a bare pair of byte vectors,
  and every `Debug` impl on this path redacts the key and prints certificates as
  a byte count.

  The CA *replaces* the platform root store. To trust the platform roots
  while presenting a client certificate, use `TlsConfig::Rustls`.

  Example `004_hello_world_tls` now uses this and no longer needs
  `rustls-pemfile`, a `RootCertStore` or twenty lines of certificate parsing.

### Changed

- **Breaking** — all workspace crates now require Rust 1.89.0.
- **Breaking** — Wincode 0.6 replaces Bincode 2. Use the `wincode` feature
  (`wincode-serializer` in core), `WincodeSerializer`, and Wincode's
  `SchemaWrite` and `SchemaRead` derives. The default encoding now uses
  fixed-width integers and rejects trailing bytes. Coordinate upgrades
  across clients and migrate retained messages. See the
  [migration guide](README.md#migrating-from-bincode-2).

- Formatting now uses stable rustfmt. Run `cargo fmt --all -- --check`.
- **Breaking** — rumqttc-next 0.35 is the sole backend for MQTT 3.1.1 and
  MQTT 5. Remove `backend-rumqttc`, `backend-rumqttc-next` and `backend-mqtt5`
  from Cargo feature lists. Both protocols are always available.
  Raw option tweaks use `backend::unstable::rumqttc_v4_next` and
  `backend::unstable::rumqttc_v5_next`.
- Updated RON to 0.12, FlexBuffers to 26 and prost to 0.14. Protobuf users
  must build their message types with prost 0.14.
- The topic engine uses lru 0.19. Optional QoS conversions now target
  paho-mqtt 0.14 and ntex-mqtt 10 (Rust 1.97+).

### Removed

- Removed upstream rumqttc and the experimental mqtt5 adapter. This also
  removes the dependency on rustls-webpki 0.102 and its audit exceptions.
- **Breaking** — the topic engine's `rumqttc` feature and
  `QoS::to_rumqttc()` / `QoS::to_rumqttc_v5()` are gone. Use `.into()` for
  the shared rumqttc-next QoS type. The typed client enables these conversions
  automatically. Standalone engine users can enable `rumqttc-next`.

## [0.4.1] - 2026-07-27

Documentation only — no code changes, no API changes.

### Fixed

- **The WebSocket-over-TLS instructions were wrong, in a way that silently
  disabled encryption.** `Transport`'s documentation said to put a `ws://` URL
  in `host` even for `Transport::Wss`, "because the TLS is stated by the
  variant, not by the scheme". That holds on `backend-rumqttc-next`, which
  applies TLS itself. It does **not** hold on `backend-rumqttc`, the default
  backend: upstream rumqttc derives the mode from the URL scheme, so `ws://`
  makes it treat the connection as plaintext and **discard the TLS
  configuration entirely** — the connection succeeds, unencrypted, with no
  error and no warning.

  If you configured a WebSocket-over-TLS connection by following that advice on
  the default backend, your traffic was not encrypted. Check for `ws://` in
  `host` next to `Transport::Wss`.

  **Write the scheme that matches the variant** — `wss://` for
  `Transport::Wss`, `ws://` for `Transport::Ws`. `wss://` behaves correctly on
  both backends. `from_url` is unaffected: it cannot configure WebSocket at all
  (a separate known defect, [#12]).

  No code changed, because the fix is to stop giving the wrong instruction; the
  0.5 connection-target reshape makes the mismatched pair unrepresentable.

[#12]: https://github.com/holovskyi/mqtt-typed-client/issues/12

## [0.4.0] - 2026-07-26

### Added

- **Typed RPC services: `serve(handler)`.** An RPC endpoint declared with
  `response = Reply` gains `client.your_rpc().serve(handler)` — it replaces the
  hand-written `responder()` + `receive()` + `match` + `respond` loop with a
  handler that receives the decoded request (owned) and returns the reply; the
  library drives the loop, publishes the reply, and echoes correlation. Domain
  errors stay in the reply type (`response = Result<T, E>` → the handler returns
  the `Result`); there is no second error channel. Requests are handled with
  bounded concurrency (default 32, each on its own task so a panicking handler
  never kills the service); tune it with `serve_with(handler, ServeOptions)` —
  `concurrency_limit(1)` for a handler that drives a single non-shareable
  resource (a serial port, one device). The returned future is `'static`, so
  `tokio::spawn(client.your_rpc().serve(handler))` just works; dropping it aborts
  in-flight handlers. The pull `responder()`/`receive()`/`respond()` API is
  unchanged and remains the escape hatch for per-request v5 metadata. New public
  types: `ServeOptions`, `ServeOptionsBuilder`, `ReplyAddress`,
  `RpcRequest::into_parts`. See `examples/011_rpc_request_response.rs`.

- **Horizontally-scaled RPC services: `serve_shared(group, handler)`.** Combines
  `serve` with MQTT 5 shared subscriptions (`$share`): the broker load-balances
  requests across every member of the group, so running N **processes/replicas**
  scales one typed RPC service — no gateway, no correlation code. **MQTT 5 only**
  (fails fast with `CapabilityError::RequiresV5` on v4). This is not a work
  queue: a failed or panicking handler does not redeliver to another member
  (reliability comes from the caller timing out and retrying), and cross-member
  ordering is not provided. One responder per client + topic — scale across
  separate connections/processes, never two serves on one connection. Also
  available as `responder_shared(group)` for the pull API, and the `serve*` /
  `responder_shared` family on the static (`YourRpc::serve(&client, ..)`) layer.
  See `examples/015_rpc_serve_shared.rs`.

- **MQTT 5 shared subscriptions (`$share`).** The subscription builder gains
  `.shared(group)`: the broker load-balances the topic filter across a group,
  delivering each message to exactly one member instead of to every subscriber —
  the MQTT-native consumer group. The group is a runtime value (`&str`,
  `String`, or the new `ShareGroup` newtype), so it composes with
  deployment config. **MQTT 5 only** (fails fast with
  `CapabilityError::RequiresV5` on v4, the label naming `$share`). The group is
  part of the filter's subscription identity on a connection: a divergent group
  (or plain-vs-shared) on one filter is rejected with the new
  `SubscriptionError::ShareGroupConflict` — run several groups, or a worker group
  plus a plain observer, from separate connections. `no_local` combined with a
  shared subscription is an MQTT 5 protocol error and is rejected before any wire
  traffic (`SubscriptionError::NoLocalOnShared`); a raw `$share/…` *pattern*
  (which would subscribe on the wire but never match locally) is rejected with
  `SubscriptionError::SharePrefixInPattern`. Groups persist across reconnect. New
  public types: `ShareGroup`, `ShareGroupError`, `MqttClientError::ShareGroup`.
  See `examples/014_shared_subscriptions.rs`.

- **MQTT 5 subscribe options.** The subscription builder gains
  `with_no_local`, `with_retain_as_published`, and `with_retain_handling` (the
  per-filter v5 SUBSCRIBE knobs), reachable via
  `client.your_topic().subscription()`. They are **MQTT 5 only**: setting any of
  them and subscribing on a v4 connection fails fast with
  `CapabilityError::RequiresV5`, never a silent drop. Because one connection
  holds one subscription per topic filter, all subscribers to a filter must
  agree on their options — a divergent later subscriber is rejected with the new
  `SubscriptionError::OptionsConflict`. Options are persisted across reconnect.
  See `examples/013_subscribe_options.rs`.

- **Typed request/response (RPC) over MQTT 5.** Declare a reply type once with
  `#[mqtt_topic("devices/{id}/rpc/get_temp", response = TempReply)]` and get a
  typed `call` / `responder` pair built on the v5 `response_topic` +
  `correlation_data` primitives (handled for you). Caller: `let rpc =
  client.rpc().await?; let reply = rpc.get_temp().call("id", &query).await?;`.
  Responder: `client.get_temp().responder().await?` yields reply-capable
  requests (`request.respond(&reply).await?`). Per-call `CallOptions` (timeout,
  QoS) and caller-level `RpcOptions`. Remote application errors are modelled by
  the reply type itself — `response = Result<Reply, MyError>` — as distinct from
  `RequestError` (timeout / transport / decode). RPC is **v5-only**: `rpc()` /
  `responder()` fail fast with `CapabilityError::RequiresV5` on a v4 connection.
  `response =` suppresses the plain `publish`/`subscribe` surface by default (a
  plain publish would omit correlation); the `publisher`/`subscriber` flags
  re-add each side. New public types: `MqttRpcCaller`, `MqttRpcResponder`,
  `RpcRequest`, `RpcEvent`, `PendingReply`, `RequestError`, `RpcOptions`,
  `CallOptions`. See `examples/011_rpc_request_response.rs`.
- The `#[mqtt_topic(...)]` argument parser now accepts full types for
  `serializer =` (e.g. `serializer = Foo<Bar>`, previously "must be a simple
  path") in addition to the new `response =`. Purely additive.
- **MQTT 5 support on upstream `rumqttc::v5`.** Connect with protocol version 5
  (`?protocol=5` in the URL, or `ProtocolVersion::V5` in config) to get v5
  PUBLISH properties on both send and receive. No MSRV or edition bump; MQTT
  3.1.1 stays the default.
- `MqttPublisher::publish_with(data, PublishOptions)`, plus generated
  `Topic::publish_with` and typed-client `publish_with` wrappers. `PublishOptions`
  (builder-constructed) sets per-publish QoS/retain overrides and the MQTT 5
  properties: message expiry, user properties, content type, payload format,
  response topic, and correlation data. On a v4 connection a publish that carries
  any v5 property is rejected with `CapabilityError::RequiresV5`, never silently
  dropped.
- `Mqtt5Meta` on a received message exposes the inbound v5 PUBLISH properties
  (user properties, correlation data, response topic, content type, subscription
  identifiers, payload format, message expiry). See
  `examples/012_mqtt5_properties.rs` for a publish-and-read-back round trip.
- `SubscribeOptions` and `RetainHandling` types for MQTT 5 per-subscription
  options. The subscribe path threads them through to the v5 `Filter`, but no
  builder setter ships in 0.4 (the broker still receives only QoS); the types
  exist so a future option is an additive change, not a breaking one.
- Reserved `ReceiveEvent::SubscriptionGranted` / `SubscriptionLost` variants and
  the `SubscriptionGrant` / `SubscriptionLoss` / `SubReasonCode` payload types.
  These are never produced in 0.4; they reserve the shape for addressable
  subscription-outcome delivery. `ReceiveEvent` is `#[non_exhaustive]`, so a
  `match` with a wildcard arm keeps compiling.
- The typed-client facade (`client.your_topic()...`) is now generated for topics
  that override the serializer with `#[mqtt_topic("...", serializer = S)]`.
  Previously such topics got only the static methods
  (`YourTopic::publish(&client, ..)`); now `client.your_topic().publish(..)` /
  `.subscribe()` work too, with return types bound to the concrete serializer.
  Purely additive.
- `ServeOptions::handler_timeout(Duration)` bounds how long a single serve
  handler invocation may run. On elapse the in-flight task is dropped and no
  reply is published (the caller's own RPC deadline fires and it retries),
  bounding server resources against a handler wedged on a slow-or-dead
  dependency. Cancellation is at `.await` points, so blocking/CPU-bound handlers
  are not interrupted. Unset by default (unbounded).
- `ServeOptionsBuilder::sequential()` — a named alias for `concurrency_limit(1)`
  (strictly sequential, accept-ordered service for handlers that drive a single
  non-shareable resource).
- `CallOptions::with_timeout(Duration)` — a terse constructor for the common
  per-call deadline override (equivalent to
  `CallOptions::builder().timeout(d).build()`), so `call_with(&req,
  CallOptions::with_timeout(d))` reads cleanly without the full builder chain.

- **Second MQTT backend behind a feature: `backend-rumqttc-next`
  (EXPERIMENTAL).** The client's transport stack is now selected at compile time
  through a `backend-*` feature, and a second implementation ships alongside the
  default one: `rumqttc-v4-next` / `rumqttc-v5-next` 0.33.3, the maintained fork
  of rumqttc. Enable it *instead of* the default backend — the two are mutually
  exclusive and enabling both is a compile error:

  ```toml
  mqtt-typed-client = { version = "0.4", default-features = false,
                        features = ["backend-rumqttc-next", "macros", "json"] }
  ```

  **Caveats, all deliberate.** The fork's MSRV is 1.89, above this crate's
  1.85.1, so the feature is not covered by the MSRV job and is not part of the
  documented (docs.rs) configuration. The typed client API — topics, publish,
  subscribe, RPC, options — is the same either way and names no backend type.
  Three surfaces do differ, and docs.rs renders only the default backend's
  version of them: `QoS::to_rumqttc()` / `to_rumqttc_v5()` / `From<rumqttc::QoS>`
  exist only under `backend-rumqttc`; the semver-exempt
  `unstable-backend-api` escape hatch (`backend_tweak`, the backend re-export)
  necessarily has the shape of whichever backend is selected — two crates on the
  fork, one on upstream; and a v4 PUBLISH with a non-UTF-8 topic is dropped with
  a log line on the fork, where upstream fails the connection at decode.
  Otherwise the two are behaviourally equivalent: the feature buys no new
  capability yet, because the fork's manual-ack and publish-tracking facilities
  are not reachable through the current backend seam. The default
  (`backend-rumqttc`, upstream) remains the supported choice; the fork exists so
  the backend seam is proven by a real second implementation rather than by a
  single-implementation trait.

### Changed

- The `mqtt-typed-client`, `-core`, and `-macros` crates now compile on Rust
  edition 2024 (MSRV stays 1.85.1). No source changes were required. Editions are
  per-crate, so this is invisible to downstream code; `mqtt-topic-engine` stays on
  edition 2021.
- Subscriptions the broker rejects in a SUBACK are no longer silently ignored:
  the client now logs a `warn!` listing the failed reason codes, on both the
  initial subscribe and the automatic resubscribe after a session-less
  reconnect. The notice is connection-level, not per-subscriber: in 0.4 a SUBACK
  cannot be correlated back to the specific `subscribe()` call that triggered it,
  and QoS downgrades are not surfaced (both require request correlation, planned
  for a later release). No API change.

### Removed (BREAKING)

- **The deprecated `rumqttc-*` feature aliases are gone**, as 0.3 announced when
  it deprecated them: `rumqttc-websocket`, `rumqttc-use-rustls`,
  `rumqttc-use-rustls-no-provider`, `rumqttc-use-native-tls`, `rumqttc-proxy`.
  **Migration:** use the names they forwarded to — `websocket`, `tls-rustls`,
  `tls-rustls-no-provider`, `tls-native`, `proxy`. (`rumqttc-url` was already
  gone in 0.3 and has no successor: URL parsing is built in.) Beyond the
  deprecation running out, the names had become wrong: with two mutually
  exclusive backends, a feature called `rumqttc-use-rustls` names a backend the
  build may not be using.

### Changed (BREAKING)

- **A backend feature is now mandatory.** The MQTT backend is selected by a
  `backend-*` feature, exactly one of which must be enabled; `backend-rumqttc`
  is in `default`, so a normal build is unaffected. What breaks is building
  with defaults off: `cargo build --no-default-features`, or
  `--no-default-features --features json`, used to work and now fails with an
  error telling you to add `--features backend-rumqttc`.

- **Serializer re-exports now follow this crate's own features.** The root crate
  stopped inheriting the core crate's default features, which used to leak
  `bincode-serializer` and `json` in regardless of what you asked for. So under
  `default-features = false`, `mqtt_typed_client::BincodeSerializer` and
  `mqtt_typed_client::JsonSerializer` (crate root *and* prelude) now require the
  `bincode` / `json` features. A default build is unaffected — both are in
  `default`.

- Every publish now returns `Result<PublishReceipt, _>` instead of
  `Result<(), _>`. This covers `MqttPublisher::publish` / `publish_retain` /
  `publish_normal` and the generated `Topic::publish` / typed-client `publish`
  wrappers. `PublishReceipt` is `#[must_use]` and awaitable (it resolves to a
  `PublishOutcome`), reserving room for addressable acknowledgements without a
  future breaking release. **Migration:** a publish used only for its side effect
  (`publisher.publish(&data).await?;`) now triggers an `unused_must_use` warning;
  bind it to `_` (`let _ = publisher.publish(&data).await?;`) or await the
  receipt for its outcome. `clear_retained` still returns `Result<(), _>`.
- `IncomingMessage` and `DecodeFailure` are now `#[non_exhaustive]`. Off-crate
  code that built them with a struct literal must switch to `IncomingMessage::new`
  / `DecodeFailure::new`; field access is unaffected.
- `SubscriptionError` is now `#[non_exhaustive]` (and gains an `OptionsConflict`
  variant). Off-crate `match` statements over it must add a wildcard arm.
- Builder count-knobs now take `usize` and panic on `0` (with a named message)
  instead of taking `NonZeroUsize`: `ServeOptionsBuilder::concurrency_limit`,
  `RpcOptionsBuilder::response_channel_capacity`, and
  `SubscriptionBuilder::with_channel_capacity`. **Migration:** drop the
  `NonZeroUsize::new(n).unwrap()` wrapper and pass the bare literal
  (`.concurrency_limit(4)`); use `.sequential()` for the `1` case. The internal
  fields keep the `NonZeroUsize` invariant. Also, `command_channel_capacity` and
  `unsubscribe_channel_capacity` of `0` are now rejected at connect with
  `ConfigurationValue` (previously a deep tokio panic after CONNACK).

## [0.3.0] - 2026-07-10

### Changed — public API de-leak (BREAKING)

The public API no longer exposes `rumqttc` types, with three documented
exemptions: the semver-exempt `backend` module (`unstable-backend-api`
feature), the `rustls` re-export (TLS features), and the engine `QoS`'s
optional `to_rumqttc()`/`From<rumqttc::QoS>` conversions. This is the
prerequisite for the planned backend switch and MQTT 5 support (0.4) landing
WITHOUT another breaking release. Migration map:

| 0.2 | 0.3 |
| --- | --- |
| `use rumqttc::QoS` / re-exported `QoS` | `mqtt_typed_client::QoS` (protocol-neutral, same variants) |
| `config.connection: rumqttc::MqttOptions` | `config.connection: ConnectionOptions` (own type) |
| `.set_keep_alive(d)` | `config.connection.keep_alive = d` |
| `.set_clean_session(true/false)` | `config.connection.session = SessionPolicy::CleanPerConnection / ::Resume` |
| `.set_credentials(u, p)` | `config.connection.credentials = Some(Credentials { .. })` |
| `.set_transport(Transport::tls_with_config(c))` | `config.connection.transport = Transport::Tls(c.into())` |
| `.set_inflight(..)`, `.set_max_packet_size(..)`, other backend knobs | `backend_tweak(..)` behind the `unstable-backend-api` feature (SEMVER-EXEMPT) |
| `from_url` → `rumqttc::OptionError` | `from_url` → `UrlParseError` (own type) |
| URL params `inflight_num`, `request_channel_capacity_num`, `max_request_batch_num`, `pending_throttle_usecs`, `max_*_packet_size_bytes` | rejected with an explicit error pointing to the escape hatch |
| URL param `conn_timeout_secs` (never actually accepted by rumqttc's grammar) | rejected with a pointer to `ClientSettings.connection_timeout_millis` |
| native TLS via `set_transport(Transport::Tls(TlsConfiguration::Native))` | not spelled by `Transport::Tls` in 0.3 (rustls only); enable `tls-native` + `unstable-backend-api`, keep `Transport::Tcp` and set the backend transport in `backend_tweak` |
| `BrokerRejected { code: rumqttc::ConnectReturnCode }` | `BrokerRejected { code: ConnectReasonCode }` (v5-superset enum) |
| `MqttClientError::ClientOperation(rumqttc::ClientError)` | `ClientOperation(ClientOperationError)` |
| `Network(Box<rumqttc::ConnectionError>)` | `Network(BackendError)` (opaque, keeps Display + source chain) |
| feature `rumqttc-use-rustls` etc. | `tls-rustls`, `tls-rustls-no-provider`, `tls-native`, `websocket`, `proxy` (old names remain as deprecated aliases; removed in 0.4) |
| feature `rumqttc-url` | gone — URL parsing is built in |
| re-export `tokio_rustls` | gone (`rustls` is still re-exported under the TLS features) |

### Added
- `ConnectionOptions` with `SessionPolicy` (v5-shaped: `CleanPerConnection` /
  `Resume` / `ResumeFor` — the latter is MQTT 5 only and errors on v4),
  `ProtocolVersion` (`?protocol=4|5` in URLs; `V5` gives a clean "arrives in
  0.4" connect error), own `Transport`/`TlsConfig` enums.
- Connect-time validation instead of backend panics: sub-second `keep_alive`,
  `Resume` with an empty `client_id`, and unsupported transports now return
  `MqttClientError::ConfigurationValue`.
- `unstable-backend-api` feature: `ConnectionOptions::backend_tweak` gives raw
  access to backend options at connect time (semver-exempt), and
  `backend::rumqttc` re-exports the backend crate version-matched.
- All public error enums are `#[non_exhaustive]`; new `ConnectReasonCode`,
  `BackendError`, `ClientOperationError`, `UrlParseError` types.
- Configurable per-subscription backpressure: `SubscriptionConfig` gained
  `channel_capacity`, `slow_send_timeout`, and `max_parked_messages` (were
  hardcoded 500 / 2s / 100), with matching builder methods
  `with_channel_capacity` / `with_slow_send_timeout` / `with_max_parked_messages`.
- Drop visibility: `dropped_messages() -> u64` on the subscriber types reports
  messages dropped because the consumer could not keep up.
- Per-message metadata: `MessageMeta` (`qos`, `retain`, `dup`, and a reserved
  `v5: Option<Mqtt5Meta>` slot, always `None` on MQTT 3.1.1) is now delivered
  with every message. `#[mqtt_topic]` structs can add an optional `meta` field
  to receive it; `MessageMeta::new` is public so you can build one in your own
  tests.
- Arc-adaptive reserved fields in `#[mqtt_topic]`: `topic` and `meta` accept
  either the bare type (`TopicMatch` / `MessageMeta`, handed to you owned) or the
  shared `Arc<...>` (zero-copy — the recommended default).
- Connection state observability: `MqttClient::connection_state() ->
  watch::Receiver<ConnectionState>` reports the lifecycle
  (`Connected { session_present }` / `Reconnecting { attempt }` /
  `Disconnected { reason }`, terminal). `ConnectionState`/`DisconnectReason` are
  own `#[non_exhaustive]` protocol-neutral enums (v5 fields land additively).

### Fixed
- Slow-consumer message reordering: a message parked for a slow subscriber could
  be overtaken by a later message delivered directly. Delivery is now strictly
  FIFO per subscriber — at most one in-flight send, with later messages queued
  behind it (buffer → grace → drop policy; drops never reorder).
- Zombie consumers on terminal event-loop death: when the event loop exited on
  its own (broker DISCONNECT, or too many consecutive errors) the subscriber
  channels were never closed, so every consumer parked on `receive().await`
  forever — cleanup only ran on an explicit `MqttConnection::shutdown()`.
  Terminal death now runs the same cleanup, so `receive()` yields `None` and
  consumer loops terminate.

### Changed (BREAKING)
- `SubscriptionConfig` is now `#[non_exhaustive]` (MQTT 5 subscribe options
  arrive additively in 0.4): construct via `SubscriptionConfig::default()` +
  field assignment or the builder methods, not a struct literal.
- `Subscriber::new` is now `pub(crate)` (it was never meant to be called
  directly; subscribers come from `subscribe()`).
- Mid-layer `MqttSubscriber::receive()` now yields named structs instead of
  tuples: `ReceiveEvent::Message` carries `IncomingMessage<T> { topic, meta,
  payload }` (was `(Arc<TopicMatch>, T)`) and `ReceiveEvent::DecodeFailed`
  carries `DecodeFailure<E> { topic, meta, error }` (was `(Arc<TopicMatch>, E)`).
  Rewrite direct destructures (`Message((topic, val))` → `Message(msg)` then
  `msg.payload` etc.). Top-layer `#[mqtt_topic]` users are unaffected.
- `#[mqtt_topic]` reserves `payload`/`topic`/`meta` as field names: using one as
  a `{...}` wildcard **while also** declaring the same-named field is now a
  compile error (narrow — a `{meta}` wildcard with no `meta` field still
  compiles as a plain parameter). Only `{meta}` + a `meta` field is a new break;
  `{payload}`/`{topic}` collisions were already silently mis-binding.
- `FromMqttMessage::from_mqtt_message` gained a `meta: Arc<MessageMeta>` second
  argument (hand-written impls must add it; macro-generated impls update
  automatically).

### Changed
- crates.io `keywords`: replaced the redundant `tokio` with `typed` (identity
  term, less crowded) for `mqtt-typed-client` and `mqtt-typed-client-core`.
  Metadata-only; takes effect on the next published release.

## [0.2.0] - 2026-06-27

### Added
- Per-topic serializer override via the `mqtt_topic` macro attribute:
  `#[mqtt_topic("...", serializer = JsonSerializer)]`.
- `MqttClient::clone_with_serializer::<S>()` and `clone_with_custom_serializer(serializer)`.
- `CacheStrategy::capacity()` convenience method.
- Granular TLS / transport feature flags forwarding to `rumqttc`:
  `rumqttc-url`, `rumqttc-websocket`, `rumqttc-use-rustls`, `rumqttc-use-native-tls`,
  `rumqttc-proxy`. This lets you pick a TLS backend (rustls / native-tls) or build
  without TLS.
- `rumqttc-use-rustls-no-provider` feature — use rustls without bundling a crypto
  provider (e.g. `aws-lc-rs`), so you can bring your own (such as `ring`) and avoid
  the `aws-lc` cross-compilation pain on 32-bit / embedded targets.
- Re-exports so custom transports need no direct `rumqttc` dependency:
  `Transport` (always available, also in `prelude`), and — under a rustls feature —
  `tokio_rustls` and `rustls` (version-matched to the transport), for building a
  `ClientConfig` for `Transport::tls_with_config(...)`.
- New standalone crate `mqtt-topic-engine` — the topic pattern matching and routing
  engine, usable without the MQTT client.

### Changed
- **BREAKING (default features):** the default feature set now includes
  `rumqttc-url` and `rumqttc-use-rustls`, and `rumqttc` is pulled with
  `default-features = false`. If you relied on `rumqttc`'s default TLS being
  enabled implicitly, enable the corresponding `rumqttc-*` feature explicitly.
- The topic engine was extracted from `core` into the `mqtt-topic-engine` crate.
  Public types remain available through `mqtt_typed_client_core::topic::*`.
- Removed the `build.rs` documentation-generation step (supply-chain hardening —
  no build script). README and example docs are now embedded directly via
  `include_str!`, with example links pointing at absolute GitHub URLs so they
  resolve both on GitHub and on docs.rs.
- Upgraded `rumqttc` from 0.24 to 0.25.1. The public API surface used by this
  crate is unchanged; with default features (`rumqttc-use-rustls`) rustls now
  pulls `aws-lc-rs` as its crypto provider — use `rumqttc-use-rustls-no-provider`
  to opt out (see above).

### Removed
- **BREAKING:** the incidentally-public matcher internals `TopicMatcherNode<T>`
  and the `Len` trait are no longer part of the public API. They were never
  intended as a stable surface.

### Migration
- Recommended import path stays the curated root re-exports, e.g.
  `mqtt_typed_client_core::{CacheStrategy, TopicError, TopicPatternPath, ...}`.
- v0.1.0 submodule paths are preserved via backward-compat re-exports:
  `topic::error::*`, `topic::topic_router::*`, `topic::topic_pattern_item::*`,
  `topic::topic_matcher::TopicMatcherError`, `topic::topic_match::*`,
  `topic::topic_pattern_path::*`. `CacheStrategy` moved from
  `routing::subscription_manager` to `topic` (root re-export unchanged).
- `TopicMatchError` is now also available flat as `topic::TopicMatchError`.

## [0.1.0] - 2025-07-27

### Added
- Initial release of mqtt_typed_client
- Type-safe MQTT client with pattern-based routing
- Support for MQTT wildcard patterns (`+`, `#`)
- Automatic subscription management with graceful shutdown
- Pluggable serialization with BincodeSerializer included
- Comprehensive error handling with retry logic
- Production-ready async/await support built on tokio
- Memory-efficient implementation with proper backpressure handling

### Features
- `mqtt_topic` procedural macro for automatic code generation
- Structured subscribers with topic parameter extraction
- Last Will and Testament (LWT) message support
- Connection URL parsing and TLS support
- Subscription builder pattern for flexible configuration
- Typed client extensions for ergonomic API

[Unreleased]: https://github.com/thehouseisonfire/mqtt-typed-client-next/compare/v0.5.0-rc.1...HEAD
[0.5.0-rc.1]: https://github.com/thehouseisonfire/mqtt-typed-client-next/tree/v0.5.0-rc.1
[0.4.0]: https://github.com/holovskyi/mqtt-typed-client/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/holovskyi/mqtt-typed-client/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/holovskyi/mqtt-typed-client/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/holovskyi/mqtt-typed-client/releases/tag/v0.1.0
