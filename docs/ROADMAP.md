# Roadmap

*This document outlines the long-term vision for mqtt-typed-client development. Items are grouped by theme rather than strict version numbers.*

*Deep-dive research backing several of these items (MQTT v5, ack correlation, `no_std`) lives in [FUTURE_WORK_RESEARCH.md](./FUTURE_WORK_RESEARCH.md). The v5 line as released, plus what remains of it, is [ROADMAP_v5.md](./ROADMAP_v5.md); the forward-proof type/API design that 0.4 froze is [archive/PLAN_0.4_FOUNDATION.md](./archive/PLAN_0.4_FOUNDATION.md). [README.md](./README.md) maps the rest of this directory.*

## Core Protocol Enhancements

- [x] **MQTT 5 protocol support** — **DONE (shipped 0.4.0)**, on **upstream `rumqttc::v5`** (already in the
  0.3 dependency tree; no MSRV/edition bump), via Design A: one unified surface, protocol
  chosen at connect, internal `enum BackendClient { V4, V5 }`. Delivers user properties,
  session expiry, subscription identifiers, shared-subs `$share`, topic aliases (internal),
  correlation data / response topic, retain handling, receive-maximum, and v5 reason codes.
  Public v5 receive data rides `MessageMeta.v5` (the slot shipped in 0.3). See
  [archive/PLAN_0.4_FOUNDATION.md](./archive/PLAN_0.4_FOUNDATION.md). Shipped beyond the original
  scope: typed RPC (`call` / `responder` / `serve` / `serve_shared`) built on the
  correlation primitives, and `$share` on the subscription builder. **Not in 0.4:**
  enhanced AUTH exchange (upstream v5 encodes `Packet::Auth` but cannot decode
  one — `PacketType` has no `Auth` variant; "decode-only" here was backwards
  until 2026-07-26); addressable ack correlation
  (the ack track below).

- [x] **Add retain, qos, dup flags to incoming message metadata** — **DONE (shipped 0.3 as `MessageMeta`)**  
  Delivered as `MessageMeta` (`qos`, `retain`, `dup`, plus a reserved `v5` slot),
  available on every message and bindable via an optional `meta` field on
  `#[mqtt_topic]` structs — the auto-populated `topic: Arc<TopicMatch>` pattern
  this item anticipated.

- [x] **Subscription acknowledgment — non-addressable surfacing** — **DONE (shipped
  0.4.0)**, as a connection-level `warn!` on the failed reason codes rather than a
  typed event; the reserved `ReceiveEvent` variants stay unproduced.
  On upstream v5 the `SubAck` reason codes are observable in `Event::Incoming(SubAck)`
  (source-verified `v5/mqttbytes/v5/suback.rs:5-10,81-94`), so 0.4 stops silently dropping
  them and surfaces "broker rejected / downgraded a subscription (reason codes)" — on both
  the initial `subscribe()` and the reconnect-resubscribe path. **Non-addressable** at this
  layer (SubAck carries pkid + codes but not the topic filters, and the subscribe pkid is
  not soundly correlatable under load — FUTURE_WORK_RESEARCH.md §2). Forward-proofed: the
  reserved `ReceiveEvent::{SubscriptionGranted,SubscriptionLost}` variants
  ([archive/PLAN_0.4_FOUNDATION.md](./archive/PLAN_0.4_FOUNDATION.md) §9) become **addressable** per-subscriber
  when the ack track lands — with no signature change.

- [ ] **Addressable ack correlation — the ack track** (post-0.4, backend-gated)  
  Real publish→PUBACK/PUBCOMP futures, `subscribe()`→granted-QoS, and per-subscriber
  `SubscriptionLost` require a tracked-notice backend (the `rumqttc-v4-next` fork or the
  `mqtt5` crate). Upstream v5 `publish()`/`subscribe()` return `Ok(())` with no pkid
  (`v5/client.rs:113-125,268-279`), same as v4 — so this cannot ride upstream. Lands as an
  **additive third `BackendClient` arm** on the 0.4 foundation, filling the reserved
  `AckNotice` / `PublishReceipt::Tracked` / `SubscriptionGranted` slots — **no semver break**.
  ~~Blocked on the fork reaching crates.io~~ — **UNBLOCKED 2026-07-20**: `rumqttc-next`
  / `rumqttc-v4-next` ship `0.34.0-alpha` (plus stable `0.33.3`) on crates.io, carrying
  the tracked-notice API (`*_tracked` + the `notice` module). We ported the workspace onto
  the alpha on a local eval branch 2026-07-25 and the whole suite is green (see
  DESIGN_BACKEND_ABSTRACTION §10 for the structure recon + the breaking-change list).
  **Status 2026-07-26: the backend seam LANDED in 0.4.0** — `MqttBackend` plus two
  impls, with `backend-rumqttc-next` shipping as an opt-in feature on the fork's
  *stable* `0.33.3` (not the alpha). What did NOT land is the acks themselves: our
  own seam blocks them (`publish_raw` returns `()`, `BackendEvent::Message` has no
  ack-token slot), which is deliberate — see DESIGN_BACKEND_ABSTRACTION §11.3. **Two further gates found 2026-07-25
  while planning the extraction:** the fork requires Rust **1.89** against our declared
  1.85.1 (Cargo has no per-feature MSRV, so the MSRV CI job builds the default backend
  only), and `macros` must stop depending on `core` first or the mutually-exclusive
  backend features cannot resolve at all. **The "additive third `BackendClient` arm"
  framing above is superseded**: the enum becomes the `MqttBackend` trait, and the fork
  becomes a separate feature-gated impl rather than a third variant. Working plan, with
  the full commit sequence and the verified constraints, is `archive/PLAN_BACKEND_TRAIT.md`
  (revision 3). User-visible payoff beyond the acks themselves: this track is
  also what enables **end-to-end backpressure** (deferring the inbound ack so a slow
  consumer stops dropping messages under QoS ≥ 1 — see the backpressure item below and
  the `SubscriptionConfig` rustdoc) and a **direct RPC reply-topic-rejection diagnostic**
  (surfacing *which* SUBSCRIBE the broker refused, instead of the current
  every-call-times-out symptom documented on `MqttClient::rpc`).

## Performance & Optimization

- [ ] **Smart protocol compression support**  
  Implement adaptive compression based on message type and size. Use compositional approach separating serialization and compression layers for maximum flexibility.

- [ ] **End-to-end backpressure (deferred inbound ack)** (backend-gated — the ack track)
  Per-subscription backpressure today is buffer → grace → **local drop**
  (`SubscriptionConfig`, `subscription_manager.rs`), and the drop happens *after*
  the backend has already acked the message to the broker — so under QoS ≥ 1 a
  drop silently weakens at-least-once *delivery to the application* (the broker
  considers the message delivered and will not resend). The proper fix is to
  defer the inbound ack until the application consumes, turning a local drop into
  true end-to-end backpressure: the broker holds the message instead of the
  client dropping it. This needs the tracked-notice backend from the ack track
  above (a `DeferredAck` token), so it is backend-gated — not doable on upstream
  rumqttc's auto-ack. Until it lands, the local-drop-vs-QoS semantics are
  documented on the `SubscriptionConfig` rustdoc.
  **Both candidate backends now ship the primitive** (2026-07-24/25): `mqtt5` 0.38.0 has a
  TLA+-checked move-only `AckToken` (`with_deferred_ack` + `subscribe_with_ack`), and
  `rumqttc-v5-next` 0.34.0-alpha has `AckMode::Manual` + `ManualAck` with runtime-validated
  ack ids. Drop semantics are settled: **ack-on-drop**, matching upstream mqtt5 — a leaked
  Receive-Maximum slot deadlocks the whole connection, which is worse than one lost message.
  **Availability is per-connection, not per-backend** (2026-07-25): the primitive existing on a
  backend does not mean it is usable on a given connection. mqtt5 hard-errors at connect unless
  the session is persistent with a non-zero receive maximum (both v5-only properties), and on
  the fork the mechanism works on v3.1.1 but *unbounded* — v4 has no client-declared window. The
  narrowing model is `DESIGN_BACKEND_ABSTRACTION.md` §4b.

- [ ] **Deserialize-once for identically-typed subscribers** (low priority)
  When N subscribers match the *same concrete topic* with the *same* payload
  type `T` and serializer `F`, the payload is deserialized N times. The routing
  actor is type-erased at `Bytes` (`Subscriber<Bytes>`), so each typed
  `MqttSubscriber<T, F>` deserializes independently — this is deliberate,
  because two subscribers on one topic may legitimately request *different*
  types (a broad wildcard vs a narrow one) and the actor cannot know `T`.
  A deserialize-once cache keyed by `(TypeId, serializer)` would save the
  redundant work only in the identical-`(T, F)` case, at the cost of type-aware
  caching in the hot path. Marginal payoff (deserialization is usually cheap;
  the overlap case is a minority), real complexity — hence low priority. If ever
  built, `payload` would become an `Arc<T>` shared across those subscribers, at
  which point the macro's Arc-vs-bare field-type adaptation (already used for
  `topic`/`meta`) would extend to `payload` for free.

## Architecture Improvements

- [ ] **Carry the concrete topic into `MessageConversionError`** (post-0.3, DX)
  On a wildcard/pattern subscription, a payload that fails to deserialize at the
  structured (macro) layer produces a `MessageConversionError` with no topic —
  so the user knows the *pattern* (`sensors/+/data`) but not the *concrete*
  topic (`sensors/broken/data`) the bad message arrived on. The concrete
  `Arc<TopicMatch>` IS available at the failure site (the mid-level
  `MqttSubscriber::receive` even exposes it as `ReceiveEvent::DecodeFailed(
  DecodeFailure { topic, meta, error })`); the structured layer just drops it
  when wrapping into `MessageConversionError::PayloadDeserializationError`. Fix
  properly = thread
  the topic through ALL `MessageConversionError` variants, including the
  `TopicParameterMissing`/`TopicParameterParseError` ones constructed inside the
  macro-generated `from_mqtt_message` — so it touches the `macros/` proc-macro
  codegen, not just the enum. Deliberately deferred from 0.3 §2b as a
  self-contained change; workaround today is the mid-level `client.subscribe::<T>`.

- [ ] **Ergonomic consumption APIs on top of the pull loop** (post-0.3)  
  The core primitive stays the pull loop (`receive().await`) — it composes with
  `select!`, cancellation, backpressure, and stack-local state. On top of it,
  consider (in this order of preference):
  1. **`Stream` adapter** — `subscriber -> impl futures::Stream<Item = …>`,
     giving the whole `StreamExt` toolbox (`for_each`, `filter_map`,
     `buffered(n)` for *controlled* concurrency) and idiomatic async ergonomics.
  2. **Callback subscription** — thin sugar only: ONE task per subscription
     awaiting the handler **sequentially** (preserves the per-subscriber FIFO
     guarantee), returning a guard/handle to stop it. **Never spawn a task
     per message** — that reintroduces the slow-consumer reordering bug fixed in
     0.3 §5, plus unbounded concurrency. Callbacks also make it easy to silently
     ignore `Err`/lag notices and push users toward `Arc<Mutex<>>` for shared
     state, so they rank below the `Stream` adapter.
  Decision pending; revisit after the 0.3 receive-API shape (lag/deserialize
  surfacing) settles.

- [ ] **Migrate to edition 2024** (housekeeping, a future release)
  `core`, `macros`, and the workspace root are on edition 2021 but already
  carry MSRV 1.85.1 — which is exactly what edition 2024 requires — so the
  usual "stay on 2021 for a lower MSRV" reason no longer applies to them and
  the migration cost is near zero. No 2024 feature is needed today, so this is
  pure housekeeping (`cargo fix --edition` + review the temporary-scope / RPIT
  capture semantic changes), deferred to a future release. Note: the 0.4 upstream-v5
  backend does **not** force this — `rumqttc` 0.25.1 is edition 2021 / MSRV 1.64, so the
  v5 work is decoupled from the edition migration (unlike the `-next` fork, which is
  edition 2024 / MSRV 1.89). Keep
  `mqtt-topic-engine` on edition 2021 deliberately: it publishes standalone
  with MSRV 1.82, and a low MSRV has value for embedded/standalone consumers
  (2024 would force it up to 1.85).

- [ ] **`with_pattern`: allow parameter reordering** (easy win, [#4](https://github.com/holovskyi/mqtt-typed-client/issues/4))
  Runtime pattern override (`with_pattern` / `get_publisher_to` / `last_will_to`)
  currently requires the wildcard parameters in the **same order** as the macro
  declaration (`check_pattern_compatibility` compares the wildcard sequence with
  ordered `.eq`). Relax to a **set/multiset** comparison of parameter name+type so
  a deployment can reorder a fixed variable set (common in config-driven topic
  templates). Safe for the typed API — binding is by name, so positional
  `publish(..)` is unaffected. Low effort, no public API change; not tied to the
  v5+RPC launch.

- [x] **Built-in `TextSerializer` + `RawBytesSerializer` for interop** — **DONE
  (shipped 0.4.0)**, with `examples/016_custom_payload_formats.rs` as the
  demonstration; issue [#8](https://github.com/holovskyi/mqtt-typed-client/issues/8)
  is closed.
  A survey of real rumqttc consumers shows the dominant payload shape when talking
  to an existing (non-Rust) MQTT system is a **bare** value — `21.5`, `ON`, a
  comma-separated `255,0,0`, or opaque bytes — which JSON (quotes) and bincode
  (length-prefix) do not match. Ship `TextSerializer` (blanket over `Display +
  FromStr`, reusing the topic-param machinery) and `RawBytesSerializer` (identity
  over `Vec<u8>`/`Bytes`), plus an example demonstrating custom formats (incl. a
  comma-separated compound via `Display`/`FromStr`) and a short "choosing a
  serializer" note. Additive; independent of the deferred serializer-strategy
  review (ROADMAP_v5 §4b) and can land first.

- [ ] **Property-based subscription filtering** (speculative, MQTT 5, demand unproven)
  Filter a subscription by inbound MQTT 5 **user property**, e.g.
  `client.sensor_topic().subscription().where_property("region", "eu-west").subscribe()`
  — deliver only messages whose user properties match. MQTT brokers do **not**
  filter on user properties server-side (topics only), so this is a **client-side**
  post-routing predicate on the typed subscriber. Prior art is client-side too:
  Go router libs expose `WithUserProperty(keyPattern, valuePattern)`
  (`vitalvas/mqttv5`, `gonzalop/mq`). None of the analyzed Rust rumqttc consumers
  filter by user property, so demand is **unproven** — parked as a hypothesis, not
  a committed item. If real interest appears, it composes cleanly on the existing
  typed subscriber + `Mqtt5Meta` (no wire/protocol change). Do not build on spec.

- [ ] **Create minimal library version for embedded devices**  
  Possibly with no_std mode support.

- [ ] **Consider using other low-level MQTT libraries**  
  Explore alternatives to rumqttc for different use cases.

## RPC Hardening & Safety

*Non-launch-blocking follow-ups on the shipped RPC surface (`DESIGN_RPC.md`).
None is a bug; each closes a footgun/diagnostic gap where the "type-safe, no
surprises" story does not yet cover a common mistake. The two proper fixes for
the ack-related symptoms are backend-gated (the ack track above); the three
below are self-contained and not.*

- [ ] **Unguessable RPC correlation token** (RPC hardening, no new dep, [#10](https://github.com/holovskyi/mqtt-typed-client/issues/10))
  The reply-correlation token is a per-caller monotone `AtomicU64` from 0
  (`caller.rs:150-163`), 8 BE bytes on the wire — trivially guessable *by design*
  (uniqueness within a caller is all it needs; the unique response topic
  separates callers). Combined with a non-secret response topic, a principal with
  publish rights on `rpc/reply/*` can inject a forged reply that, if it decodes as
  the response type, is accepted (`DESIGN_RPC §11a`). Harden the *blind-guessing*
  half of that vector by seeding the token from the std `RandomState` entropy
  source **already used for `instance_id`** (`caller.rs:308-317`) instead of a
  counter — **no `rand`/`uuid` dependency** (verified absent from the tree; the
  `RandomState` source rides `std`). Does not fix topic disclosure — only
  unguessability; reply-topic integrity ultimately still rests on broker ACLs.
  Small, self-contained.

- [ ] **Guard against accidental broadcast responders** (RPC safety / DX, [#11](https://github.com/holovskyi/mqtt-typed-client/issues/11))
  Two plain `responder()` / `serve()` on the same request topic both receive
  every request (normal MQTT fan-out), both run the handler (duplicated work,
  possibly duplicated side effects), and both reply — the caller silently keeps
  the first reply and drops the second (`caller.rs:253-266`). The load-balanced
  intent is `responder_shared` / `serve_shared` (`$share`), but nothing steers a
  user there. Minimum: loud rustdoc on `responder()`/`serve()` ("multiple
  instances on one topic broadcast; for a worker pool use the `*_shared` family").
  Stronger (design TBD): a `debug!`/runtime hint, since the footgun is invisible
  at compile time — the macro generates both surfaces identically. This is the one
  place the library's "type-safe, no footguns" story does not cover a common
  mistake.

- [ ] **RPC idempotency key for at-least-once execution** (RPC reliability, 0.5 design)
  A request defaults to QoS 1 and is not retracted on timeout (MQTT has no
  unsend), so a caller that times out and retries can make the handler run ≥ 1
  times, possibly concurrently (`DESIGN_RPC §4`). The correlation token does
  **not** identify "the same logical request across retries" — a retry is a fresh
  `call` with a fresh token — so the library cannot dedup on its own. Proposed:
  (a) let the caller attach a stable idempotency key via `CallOptions` (v5 user
  property); (b) surface it on `RpcRequest`; (c) optional dedup (LRU + TTL) inside
  `serve`. Additive, no wire change. Pair with a user-facing note that RPC over
  MQTT is at-least-once *execution* on retry (today only in `DESIGN_RPC §4`).
  Full exactly-once stays out of scope (application-level state). Optional
  companion knob: `CallOptions::message_expiry` (v5) to bound staleness
  broker-side (`DESIGN_RPC §8`).
## Known Defects

*Not planned work — shipped behaviour that is wrong or misleading, recorded so
it is not rediscovered. Each names where the fix belongs.*

- [ ] **The documented WebSocket-over-TLS recipe silently disables TLS on the
  default backend** (found 2026-07-27, while planning the connection-target
  reshape)
  `Transport`'s rustdoc says to "use the `ws://` scheme even for `Wss` — the TLS
  is stated by the variant, not by the scheme"
  (`core/src/client/connection_options.rs:300-313`). That is true on the fork
  and **false on upstream rumqttc, which is the default backend and what
  docs.rs renders.** Upstream hands the request to
  `client_async_tls_with_connector`, which selects the mode from the URI scheme:
  `uri_mode` maps `ws` → `Mode::Plain` (`tungstenite-0.26.2/src/client.rs:144-150`)
  and `wrap_stream` then returns a plain stream, **discarding the TLS connector**
  (`async-tungstenite-0.29.1/src/tokio/rustls.rs:34-36`). No error is raised. The
  fork is the opposite — it runs `tls_connect` itself and its `Broker::websocket`
  *rejects* `wss://`.
  Net: `wss://` in `host` works on both backends; `ws://` + `Transport::Wss` —
  the spelling the docs recommend — gives an **unencrypted** connection on the
  default one. The reshape makes this unrepresentable from 0.5 (the target holds
  the parts and each backend renders its own scheme), but the wrong advice is
  already published. **Decide: 0.4.x doc patch, or wait for 0.5.**

- [ ] **`from_url` cannot configure WebSocket, and `host` is not a host there**
  ([#12](https://github.com/holovskyi/mqtt-typed-client/issues/12))
  A WebSocket connection needs the whole `ws://host:port/path` URL in
  `ConnectionOptions::host` — the endpoint has a path, and neither backend can
  reconstruct one from a bare host. But `from_url` stores `url.host_str()`, so
  `from_url("ws://broker:8000/mqtt?client_id=c")` silently drops the scheme and
  the path and yields options that do not connect: a clear `ConfigurationValue`
  error at connect on `backend-rumqttc-next`, an opaque failure inside the event
  loop on the default backend. Documented on `Transport`, `host` and `from_url`
  as of 0.4; **not** fixed there, because the honest fix is the one
  `DESIGN_BACKEND_ABSTRACTION.md` §11.1 already names — the connection target
  wants to be **one value**, not `host` + `port` + `transport`, which the fork
  proved by moving the WebSocket target into its `Broker` type. Fix it with §5
  step 2, not before: a point patch to `from_url` would harden exactly the shape
  that is due to change.
