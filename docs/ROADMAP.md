# Roadmap

*This document outlines the long-term vision for mqtt-typed-client development. Items are grouped by theme rather than strict version numbers.*

*Deep-dive research backing several of these items (MQTT v5, ack correlation, `no_std`) lives in [FUTURE_WORK_RESEARCH.md](./FUTURE_WORK_RESEARCH.md). The v5 line as released, plus what remains of it, is [ROADMAP_v5.md](./ROADMAP_v5.md); the forward-proof type/API design that 0.4 froze is [archive/PLAN_0.4_FOUNDATION.md](./archive/PLAN_0.4_FOUNDATION.md). [README.md](./README.md) maps the rest of this directory.*

## Core Protocol Enhancements

- [x] **MQTT 5 protocol support** shipped in 0.4.0. The current client selects
  MQTT 3.1.1 or MQTT 5 at connect time with rumqttc-next.
  MQTT 5 delivers user properties,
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

- [x] **Subscription acknowledgement**. Initial subscriptions and RPC setup
  wait for a successful SUBACK. Rejections carry the broker reason.
  The client also checks acknowledgements when restoring subscriptions.

- [ ] **Publish receipts and subscription events**
  Surface tracked publish completion through individual receipts, granted
  QoS and per-subscriber events. See [the MQTT 5 roadmap](ROADMAP_v5.md).

## Performance & Optimization

- [ ] **Smart protocol compression support**  
  Implement adaptive compression based on message type and size. Use compositional approach separating serialization and compression layers for maximum flexibility.

- [ ] **End-to-end backpressure (deferred inbound ack)**
  Per-subscription backpressure today is buffer → grace → **local drop**
  (`SubscriptionConfig`, `subscription_manager.rs`), and the drop happens *after*
  the backend has already acked the message to the broker — so under QoS ≥ 1 a
  drop silently weakens at-least-once *delivery to the application* (the broker
  considers the message delivered and will not resend). The proper fix is to
  defer the inbound ack until the application consumes, turning a local drop into
  true end-to-end backpressure: the broker holds the message instead of the
  client dropping it. Expose manual acknowledgements from rumqttc-next and
  account for session persistence and MQTT 5 Receive Maximum.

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

- [x] **Rust baseline** — the workspace requires Rust 1.89.0. The root,
  core and macros use edition 2024. The topic engine uses edition 2021.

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
  comma-separated `255,0,0`, or opaque bytes — which JSON (quotes) and Wincode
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

## RPC Hardening & Safety

*Non-launch-blocking follow-ups on the shipped RPC surface (`DESIGN_RPC.md`).
None is a bug; each closes a footgun/diagnostic gap where the "type-safe, no
surprises" story does not yet cover a common mistake. The two proper fixes for
the ack-related symptoms require acknowledgement tracking; the three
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

- [ ] **`from_url` cannot configure WebSocket, and `host` is not a host there**
  ([#12](https://github.com/holovskyi/mqtt-typed-client/issues/12))
  WebSocket connections need the complete endpoint URL in
  `ConnectionOptions::host`. Currently `from_url` drops the scheme and path.
  Preserve both when implementing [connection targets](PLAN_0.5_CONNECTION_TARGET.md).
