# Roadmap

*This document outlines the long-term vision for mqtt-typed-client development. Items are grouped by theme rather than strict version numbers.*

*Deep-dive research backing several of these items (MQTT v5, ack correlation, `no_std`) lives in [FUTURE_WORK_RESEARCH.md](./FUTURE_WORK_RESEARCH.md). The 0.4 protocol plan is [PLAN_0.4.md](./PLAN_0.4.md); its forward-proof type/API design is [PLAN_0.4_FOUNDATION.md](./PLAN_0.4_FOUNDATION.md).*

## Core Protocol Enhancements

- [ ] **MQTT 5 protocol support** (0.4) — on **upstream `rumqttc::v5`** (already in the
  0.3 dependency tree; no MSRV/edition bump), via Design A: one unified surface, protocol
  chosen at connect, internal `enum BackendClient { V4, V5 }`. Delivers user properties,
  session expiry, subscription identifiers, shared-subs `$share`, topic aliases (internal),
  correlation data / response topic, retain handling, receive-maximum, and v5 reason codes.
  Public v5 receive data rides `MessageMeta.v5` (the slot shipped in 0.3). See
  [PLAN_0.4_FOUNDATION.md](./PLAN_0.4_FOUNDATION.md). **Not in 0.4:** enhanced AUTH exchange
  (upstream v5 is decode-only); addressable ack correlation (the ack track below).

- [x] **Add retain, qos, dup flags to incoming message metadata** — **DONE (shipped 0.3 as `MessageMeta`)**  
  Delivered as `MessageMeta` (`qos`, `retain`, `dup`, plus a reserved `v5` slot),
  available on every message and bindable via an optional `meta` field on
  `#[mqtt_topic]` structs — the auto-populated `topic: Arc<TopicMatch>` pattern
  this item anticipated.

- [ ] **Subscription acknowledgment — non-addressable surfacing** (0.4)  
  On upstream v5 the `SubAck` reason codes are observable in `Event::Incoming(SubAck)`
  (source-verified `v5/mqttbytes/v5/suback.rs:5-10,81-94`), so 0.4 stops silently dropping
  them and surfaces "broker rejected / downgraded a subscription (reason codes)" — on both
  the initial `subscribe()` and the reconnect-resubscribe path. **Non-addressable** at this
  layer (SubAck carries pkid + codes but not the topic filters, and the subscribe pkid is
  not soundly correlatable under load — FUTURE_WORK_RESEARCH.md §2). Forward-proofed: the
  reserved `ReceiveEvent::{SubscriptionGranted,SubscriptionLost}` variants
  ([PLAN_0.4_FOUNDATION.md](./PLAN_0.4_FOUNDATION.md) §9) become **addressable** per-subscriber
  when the ack track lands — with no signature change.

- [ ] **Addressable ack correlation — the ack track** (post-0.4, backend-gated)  
  Real publish→PUBACK/PUBCOMP futures, `subscribe()`→granted-QoS, and per-subscriber
  `SubscriptionLost` require a tracked-notice backend (the `rumqttc-v4-next` fork or the
  `mqtt5` crate). Upstream v5 `publish()`/`subscribe()` return `Ok(())` with no pkid
  (`v5/client.rs:113-125,268-279`), same as v4 — so this cannot ride upstream. Lands as an
  **additive third `BackendClient` arm** on the 0.4 foundation, filling the reserved
  `AckNotice` / `PublishReceipt::Tracked` / `SubscriptionGranted` slots — **no semver break**.
  Blocked on the fork reaching crates.io (see PLAN_0.4.md §"Ack track"); fallback ladder
  own-publish ≫ mqtt5.

## Performance & Optimization

- [ ] **Smart protocol compression support**  
  Implement adaptive compression based on message type and size. Use compositional approach separating serialization and compression layers for maximum flexibility.

- [ ] **Advanced backpressure handling is planned for future releases**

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

- [ ] **Built-in `TextSerializer` + `RawBytesSerializer` for interop** ([#8](https://github.com/holovskyi/mqtt-typed-client/issues/8))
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