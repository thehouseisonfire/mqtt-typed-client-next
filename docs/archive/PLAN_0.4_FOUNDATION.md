# 0.4 Foundation Design

> **ARCHIVED — the design it specifies shipped in 0.4.0 (2026-07-26).** All ten
> forward-proof points are in the released API. It stays readable as the
> rationale for shapes that are now semver-frozen: why `PublishReceipt` is an
> `IntoFuture` with a nameable future, why subscribe-grant rides `ReceiveEvent`
> instead of a `SubscribeReceipt`, and why `IncomingMessage`/`DecodeFailure` are
> `#[non_exhaustive]`. Those constraints are still binding.
>
> **One shape below did NOT ship as written.** This file spells
> `correlation_data` as `Option<Bytes>` (§ the `PublishOptions` sketch, the
> reserved-slot table, and the `Mqtt5Meta` sketch). What shipped is
> `Option<Vec<u8>>` — `core/src/client/publish_options.rs:34,147,180` and
> `core/src/message_meta.rs`. That was deliberate: keeping `bytes::Bytes` off
> the public API, consistent with the 0.3 rumqttc de-leak, which also removed
> `pub use bytes::Bytes`. Do not "fix" the code to match this document.

*Design for the 0.4 "forward-proof foundation" of `mqtt-typed-client`.
Supersedes the fork-first framing of the current `docs/PLAN_0.4.md` §3/§6 for the
protocol-support axis (see the retire note at the end). Every source claim is cited
`file:line`; upstream citations are against `rumqttc 0.25.1` as vendored in
`~/.cargo/registry/.../rumqttc-0.25.1/`.*

## 0. Governing decisions (locked) and the one correction they enable

**0.4 = MQTT 5 wire support on UPSTREAM `rumqttc::v5`** (the `v5` module already
present in `rumqttc 0.25.1` — `lib.rs:113` `pub mod v5;`), **not** the `-next` fork.
Public API is **Design A** (`DUAL_PROTOCOL_API_DESIGN_2026.md:9-14`): one unified
surface, protocol chosen at connect, an internal `enum BackendClient { V4, V5 }`, no
protocol type-parameter, no split public modules, macro stays protocol-agnostic.

**The decisive correction this unlocks (point 1 depends on it):** the
diamond-dependency lesson in `DUAL_PROTOCOL_API_DESIGN_2026.md:25-32` (sqlx #950,
rustls #1877) is about **two separate backend crates** (`rumqttc-v4-next` +
`rumqttc-v5-next`). Upstream ships **both protocols inside one crate**:
`rumqttc::AsyncClient` (v4, `client.rs`) and `rumqttc::v5::AsyncClient`
(v5, `v5/client.rs:48`) are two modules of a single dependency. Therefore:

- There is **no diamond risk at all** in 0.4. Both protocols are always compiled in;
  `BackendClient` is a **runtime enum**, never a cargo switch. This is strictly
  *more* forward-proof than Design A assumed, because Design A's runtime-enum choice
  was defended *against* a diamond that upstream does not even create.
- The ack-track (fork / `mqtt5`) is the *only* thing that reintroduces a second
  backend crate, and it lands as a **third `BackendClient` variant** later (point 1c),
  gated behind an additive feature — the exact place the runtime enum was designed to
  absorb.

**Engineering boundary applied throughout:** we forward-proof *only* the points whose
later change would be a semver break (enum shapes, signatures, field presence, return
types). We do **not** build additive-only features ahead (RPC layer, shared-sub
helpers, ack notices) — we only prove the base does not block them.

## 1. `BackendClient` + `BackendEvent`

### (a) The 0.4 sketch

`BackendClient` is a private runtime enum owned by `MqttClient` in place of the bare
`AsyncClient` field (`async_client.rs:31`). Both arms are always present.

```rust
// core/src/client/backend.rs  (new)
#[derive(Clone, Debug)]
pub(crate) enum BackendClient {
    V4(rumqttc::AsyncClient),
    V5(rumqttc::v5::AsyncClient),
    // Reserved: a third crate-backed arm (fork / mqtt5) lands here additively.
    // Never matched in 0.4; see 1c.
}

pub(crate) enum BackendEventLoop {
    V4(rumqttc::EventLoop),
    V5(rumqttc::v5::EventLoop),
}
```

The two client methods we actually call — `publish` and `subscribe` — are the only
ones that need arms. Both upstream v5 calls are fire-and-forget and enqueue-only,
exactly like v4 (`v5/client.rs:97-125` `publish_with_properties`/`publish` return
`Result<(), ClientError>` after `request_tx.send_async`; `v5/client.rs:268-279`
`subscribe_with_properties`/`subscribe` likewise). A small private declarative macro
stamps the near-identical arms, as the cost sketch anticipated
(`DUAL_PROTOCOL_API_DESIGN_2026.md:103-105`):

```rust
impl BackendClient {
    pub(crate) async fn publish_raw(
        &self, topic: &str, qos: QoS, retain: bool, payload: Bytes,
        props: PublishPropsWire,   // internal normalized carrier, see point 2
    ) -> Result<(), ClientOperationError> {
        match self {
            BackendClient::V4(c) => c
                .publish_bytes(topic, qos.to_rumqttc(), retain, payload)
                .await
                .map_err(ClientOperationError::from_backend_v4),
            BackendClient::V5(c) => c
                .publish_bytes_with_properties(
                    topic, qos.to_rumqttc_v5(), retain, payload, props.into_v5(),
                ).await
                .map_err(ClientOperationError::from_backend_v5),
        }
    }
    // subscribe_raw: analogous; V5 arm builds rumqttc::v5::Filter (subscribe.rs:101-108)
}
```

Note `to_rumqttc_v5()`: upstream's v5 `QoS` is a **distinct enum**
(`v5/mqttbytes/mod.rs:13`) from the top-level `QoS` (`mqttbytes/mod.rs`, re-exported
`lib.rs:142`), so `mqtt-topic-engine/src/qos.rs` gains a v5 converter parallel to
`to_rumqttc()` at `qos.rs:50-56` (feature-gated identically to the existing `rumqttc`
feature).

**`BackendEvent`** is the normalized event out of both event loops — the single type
`MqttClient::run` (`async_client.rs:166-306`) matches on, replacing the two direct
`rumqttc::Event` matches at `async_client.rs:132-149` and `:194-260`:

```rust
// core/src/client/backend.rs
pub(crate) enum BackendEvent {
    /// CONNACK observed (bootstrap or reconnect). `session_present` drives the
    /// resubscribe decision (point 8); `reason` is our own facade code.
    Connected { session_present: bool, reason: ConnectReasonCode },
    Rejected { code: ConnectReasonCode },
    /// One inbound PUBLISH, already normalized. `meta.v5` is Some only on the V5 arm.
    Message { topic: Bytes, payload: Bytes, meta: RawMeta },
    /// Broker- or client-initiated disconnect.
    Disconnected { initiator: DisconnectInitiator },
    /// Any other successful poll (progress; resets the error counters).
    Progress,
    /// A poll error (drives backoff/termination at async_client.rs:261-289).
    PollError(BackendError),

    // === RESERVED, never constructed in 0.4 ===
    /// Ack-correlation notice from a tracked backend (fork/mqtt5). The oneshot
    /// resolution path lands here without reshaping the enum. See point 5.
    #[allow(dead_code)]
    AckNotice(AckNotice),
}
```

`RawMeta` (`message_meta.rs:55-60`) grows an optional v5 payload carrier; see point 4.

The two normalizations:

```rust
impl BackendEvent {
    fn from_v4(ev: rumqttc::Event) -> Option<Self> {
        use rumqttc::{Event::*, Packet, Outgoing};
        match ev {
            Incoming(Packet::ConnAck(a)) => Some(BackendEvent::classify_connack(
                a.session_present, ConnectReasonCode::from_v4(a.code))),
            Incoming(Packet::Publish(p)) => Some(BackendEvent::Message {
                topic: p.topic, payload: p.payload,
                meta: RawMeta { qos: p.qos.into(), retain: p.retain, dup: p.dup, v5: None },
            }),
            Incoming(Packet::Disconnect) => Some(/* BrokerDisconnected */),
            Outgoing(Outgoing::Disconnect) => Some(/* CleanShutdown */),
            _ => Some(BackendEvent::Progress),
        }
    }

    fn from_v5(ev: rumqttc::v5::Event) -> Option<Self> {
        use rumqttc::v5::{Event::*, Incoming, Outgoing};   // Incoming = v5 Packet (v5/mod.rs:34)
        match ev {
            Incoming(Incoming::ConnAck(a)) => Some(BackendEvent::classify_connack(
                a.session_present, ConnectReasonCode::from_v5(a.code))),   // connack.rs:36-41, 6-33
            Incoming(Incoming::Publish(p)) => Some(BackendEvent::Message {
                topic: p.topic, payload: p.payload,
                meta: RawMeta {
                    qos: p.qos.into(), retain: p.retain, dup: p.dup,
                    v5: p.properties.map(Mqtt5MetaWire::from),   // publish.rs:13, 125-135 → point 4
                },
            }),
            Incoming(Incoming::Disconnect(_)) => Some(/* BrokerDisconnected */),
            Outgoing(Outgoing::Disconnect) => Some(/* CleanShutdown */),
            _ => Some(BackendEvent::Progress),
        }
    }
}
```

Both event enums are structurally `{ Incoming(Incoming), Outgoing(Outgoing) }`
(`eventloop.rs:92-95`; `v5/eventloop.rs:89-92`) with `Outgoing` shared from the crate
root — so the two arms differ only in the packet namespace, confirming the
"near-identical arms" estimate.

**Correction — CONNACK rejection is a poll ERROR, not an `Ok(Incoming(ConnAck))`.**
The sketch above shows the `ConnAck` arm classifying success-vs-rejection via
`classify_connack`, implying a non-success CONNACK arrives as a normal incoming
packet. In `rumqttc 0.25.1` it does not: a non-success CONNACK is returned from
`poll()` as `Err(ConnectionError::ConnectionRefused(code))` (v4 `eventloop.rs:501-502`;
v5 `v5/eventloop.rs:432`, where the code is a `ConnectReturnCode`, `v5/eventloop.rs:53`)
and the `Ok(Incoming(ConnAck))` branch only ever carries `Success`. Therefore
`BackendEvent::Rejected` must be produced by **classifying the poll `Err` arm
per-protocol, before boxing into the opaque `BackendError`** (otherwise the reason
code is lost inside `BackendError`); `classify_connack` on the `Ok` path stays only as
belt-and-braces. See PLAN_0.4_IMPL Step 1.2 / Step 2 for the concrete mapping.

### (b) Populated vs reserved in 0.4

| Element | 0.4 |
|---|---|
| `BackendClient::V4`, `::V5` | populated, both compiled |
| `BackendEvent::{Connected,Rejected,Message,Disconnected,Progress,PollError}` | populated |
| `BackendEvent::AckNotice`, `AckNotice`, the reserved third `BackendClient` arm | defined, never constructed |
| `RawMeta.v5` | `Some` on V5 messages, `None` on V4 |

### (c) Deferred-plugs-in-here proof

**Ack-track (fork / `mqtt5`) lands with no break:** add `BackendClient::Tracked(...)`
behind an additive `backend-tracked` feature and a `BackendEvent::AckNotice`
constructor in that arm's normalizer. `run()` already has a catch-all `_ => Progress`;
the new variant is matched only where the ack layer consumes it. Because
`BackendEvent` is a private type, adding a variant is not even a public-API event.
Falsifiable claim: **nothing about the v4/v5 arms or the six live `BackendEvent`
variants changes when the tracked backend is added** — the third backend only *adds*
an arm and *fills* the reserved variant.

## 2. `PublishOptions`

### (a) 0.4 sketch — `#[non_exhaustive]`, private fields, builder

The full v5 `PublishProperties` (`publish.rs:125-135`) is mirrored 1:1 so the wire
mapping is total:

```rust
// core/src/client/publish_options.rs  (new)
#[derive(Clone, Debug, Default)]
pub struct PublishOptions {
    // v4-relevant, ship-active in 0.4:
    qos: Option<QoS>,
    retain: Option<bool>,
    // v5-only, ship-active in 0.4 when connected V5 (else capability error, point 7):
    message_expiry: Option<Duration>,          // → message_expiry_interval: Option<u32>
    user_properties: Vec<(String, String)>,    // → user_properties: Vec<(String,String)>
    content_type: Option<String>,              // → content_type: Option<String>
    payload_format: Option<PayloadFormat>,     // → payload_format_indicator: Option<u8>
    // v5 RPC hooks — active in 0.4 (this is what makes RPC land with zero core change):
    response_topic: Option<String>,            // → response_topic: Option<String>
    correlation_data: Option<Bytes>,           // → correlation_data: Option<Bytes>
    // reserved knob (populated when topic-alias management ships; 0.4 leaves None):
    topic_alias: Option<TopicAliasControl>,    // → topic_alias: Option<u16>
}

#[non_exhaustive]
#[derive(Clone, Copy, Debug)]
pub enum PayloadFormat { Unspecified, Utf8 }   // → 0u8 / 1u8

impl PublishOptions {
    pub fn builder() -> PublishOptionsBuilder { .. }
}

#[derive(Default)]
pub struct PublishOptionsBuilder { inner: PublishOptions }
impl PublishOptionsBuilder {
    // shipped in 0.4:
    pub fn qos(mut self, q: QoS) -> Self { .. }
    pub fn retain(mut self, r: bool) -> Self { .. }
    pub fn message_expiry(mut self, d: Duration) -> Self { .. }
    pub fn user_property(mut self, k: impl Into<String>, v: impl Into<String>) -> Self { .. }
    pub fn content_type(mut self, s: impl Into<String>) -> Self { .. }
    pub fn payload_format(mut self, f: PayloadFormat) -> Self { .. }
    pub fn response_topic(mut self, t: impl Into<String>) -> Self { .. }        // RPC hook
    pub fn correlation_data(mut self, d: impl Into<Bytes>) -> Self { .. }        // RPC hook
    pub fn build(self) -> PublishOptions { self.inner }
    // RESERVED (method not emitted in 0.4): topic_alias(..)
}
```

Fields are **private** (not `pub`) so the type is a `#[non_exhaustive]` struct only in
spirit — private fields already make it non-constructible off-crate and every field
additive. (The builder is the sole constructor; `#[non_exhaustive]` on the struct is
redundant given private fields but harmless if you prefer to add it.)

The internal carrier `PublishPropsWire` (used by `BackendClient::publish_raw`, point 1)
is a private mirror with `into_v5() -> rumqttc::v5::PublishProperties` and a
`has_v5_fields()` predicate (point 7). The V4 arm ignores everything except qos/retain.

### (b) Field-by-field wire map (`publish.rs:125-135`)

| `PublishOptions` field | v5 `PublishProperties` field | 0.4 status |
|---|---|---|
| `qos`, `retain` | (packet header, not props) | active, v4+v5 |
| `message_expiry: Duration` | `message_expiry_interval: Option<u32>` (secs, saturating) | active (v5) |
| `user_properties` | `user_properties: Vec<(String,String)>` | active (v5) |
| `content_type` | `content_type: Option<String>` | active (v5) |
| `payload_format` | `payload_format_indicator: Option<u8>` | active (v5) |
| `response_topic` | `response_topic: Option<String>` | active (v5) — RPC |
| `correlation_data` | `correlation_data: Option<Bytes>` | active (v5) — RPC |
| `topic_alias` | `topic_alias: Option<u16>` | **reserved** (builder method not shipped) |
| — | `subscription_identifiers: Vec<usize>` | receive-only; never set on outbound (spec) |

### (c) Proof

RPC (deferred) needs exactly `response_topic` + `correlation_data` on outbound
publishes (`FASTMQTT_API_IDEAS_2026.md:28-36`). Both are **active builder methods in
0.4**, so the RPC layer is pure composition over existing API — proven in point 3c.
Topic-alias management (deferred, additive) lands by shipping the reserved
`topic_alias(..)` builder method + populating the already-present field: additive, no
break because the field and the `#[non_exhaustive]`-equivalent private-field
discipline already exist.

## 3. Generated `publish` grows an options slot

### (a) 0.4 sketch — the one macro change

Today the macro emits, on the wrapper (`codegen_typed_client.rs:139-145`) and the
struct-inherent impl (`codegen.rs:308-316`):

```rust
pub async fn publish(&self, /*topic params*/, data: &Payload)
    -> Result<(), MqttClientError> { .. }
```

0.4 makes **two** changes, both designed to break existing `#[mqtt_topic]` users
**exactly once at the 0.4 major and never again**:

1. Return type `Result<(), MqttClientError>` → `Result<PublishReceipt, MqttClientError>`
   (point 5).
2. Emit an additional `publish_with` method carrying `PublishOptions`. `publish` stays
   argument-compatible and delegates.

```rust
// generated (wrapper + struct-inherent), 0.4:
#[allow(clippy::ptr_arg)]
pub async fn publish(&self, #(#method_params,)* data: &#payload_type)
    -> Result<::mqtt_typed_client_core::PublishReceipt, MqttClientError>
{
    #struct_name::publish_with(&self.client #(, #param_args)*, data, Default::default()).await
}

pub async fn publish_with(
    &self, #(#method_params,)* data: &#payload_type,
    opts: ::mqtt_typed_client_core::PublishOptions,
) -> Result<::mqtt_typed_client_core::PublishReceipt, MqttClientError> {
    #struct_name::publish_with(&self.client #(, #param_args)*, data, opts).await
}
```

`get_publisher_method_params` (`codegen.rs:589-600`) is reused verbatim; the
reserved-field set (`analysis.rs:13` `["payload","topic","meta"]`) is untouched — no
new reserved binding is needed because options are a *method parameter*, not a struct
field.

### (b) Which spelling, and why not the alternatives

- **Rejected `impl Into<Option<PublishOptions>>` single-method overload.** Two trailing
  args (`data`, `opts`) can't be defaulted by a single `Into<Option<_>>` at one call
  site, and `Into<Option<_>>` inference at the call site is a known ergonomics/turbofish
  trap.
- **Rejected keeping `publish` unchanged + only adding `publish_with` (no return-type
  change).** Then the ack-future (point 5) can never flow through `publish` without a
  *second* break later. We take the return-type hit once, now.
- **Chosen: `publish` (unchanged args, new return) + additive `publish_with(.., opts)`.**
  Existing `client.thing().publish(&data).await?;` compiles unchanged (the `?` discards
  the `PublishReceipt`); only code that binds `let () = …publish(…).await?` breaks,
  which is a deliberate one-time 0.4 major break.

**Two honest caveats:** (1) `PublishReceipt` is `#[must_use]` (point 5), so a discarded
`publish(&data).await?;` statement compiles but emits an `unused_must_use` **warning** at
every existing call site — a nudge, not an error, but "compiles unchanged" is imprecise.
(2) The break also hits the hand-written public `MqttPublisher` methods
(`publisher.rs:68,73,81,113`: `publish`, `publish_retain`, `publish_normal`,
`clear_retained`). Decision: **`clear_retained` stays `Result<(), _>`** — it is inherently
fire-and-forget and a receipt there is semantically odd; only the message-carrying
`publish*` methods gain the receipt.

### (c) Proof — RPC calls in with no core change

A future `RpcClient` (separate module or downstream crate) implements request/response
purely by:

```rust
let opts = PublishOptions::builder()
    .response_topic(self.reply_topic.clone())
    .correlation_data(corr_id)
    .build();
some_generated_client.request_topic().publish_with(&req, opts).await?;
// then await the correlation on its own response subscription (fastmqtt shape)
```

Falsifiable claim: **RPC requires no change to `macros/`, to `MqttClient`, or to
`BackendClient`** — it needs `publish_with` (shipped 0.4), `response_topic`/
`correlation_data` in `PublishOptions` (shipped 0.4, point 2), and the receive-side
`correlation_data`/`response_topic` in `Mqtt5Meta` (shipped 0.4, point 4). All three
are present at 0.4. The guardrail fastmqtt recommends ("error if caller pre-set
response_topic", `FASTMQTT_API_IDEAS_2026.md:36`) is an RPC-layer concern, not a base
concern.

## 4. `Mqtt5Meta` — receive side filled

### (a) 0.4 sketch

`Mqtt5Meta` is already defined empty and `#[non_exhaustive]` (`message_meta.rs:49-51`),
always `None` in 0.3 (`message_meta.rs:25`, `:34-41`). Fill it from inbound v5
`PublishProperties` (`publish.rs:125-135`):

```rust
#[non_exhaustive]
#[derive(Debug, Clone)]
pub struct Mqtt5Meta {
    pub user_properties: Vec<(String, String)>,        // user_properties
    pub correlation_data: Option<Bytes>,               // correlation_data     (RPC)
    pub response_topic: Option<String>,                // response_topic       (RPC)
    pub content_type: Option<String>,                  // content_type
    pub subscription_identifiers: Vec<usize>,          // subscription_identifiers
    pub payload_format: Option<PayloadFormat>,         // payload_format_indicator
    pub message_expiry: Option<Duration>,              // message_expiry_interval
    // topic_alias intentionally NOT surfaced: it is a connection-scoped wire
    // optimization the library resolves internally; exposing it would leak
    // transport detail. Reserved-absent, not reserved-present.
}
```

Population happens in the `from_v5` normalizer (point 1a) via
`RawMeta.v5 -> Arc<MessageMeta>` promotion in the routing actor (the existing
`handle_send` promotion path referenced at `message_meta.rs:56`). `RawMeta`
(`message_meta.rs:55-60`) gains `v5: Option<Mqtt5MetaWire>`; the v4 path sets it `None`
(`async_client.rs:233-237` gains `v5: None`). Note: `RawMeta` currently derives `Copy`
(`message_meta.rs:55`); a `Vec`/`String`-bearing `v5` field **drops `Copy`**. `RawMeta` is
`pub(crate)`, so no public break — only internal `Copy`-reliant uses need adjustment.

### (b) Populated vs reserved

All seven fields are **populated on V5** and the whole `Mqtt5Meta` is `None` on V4
(`MessageMeta.v5`, `message_meta.rs:25`). No reserved-empty fields inside `Mqtt5Meta`
in 0.4 — every listed field maps to a real inbound property. Future additive fields
(e.g. a decoded topic-alias view, should we ever expose it) are safe because the struct
is `#[non_exhaustive]`.

### (c) macro `meta` binding unchanged — proof

The macro binds the whole `MessageMeta` to a struct field named `meta` (reserved,
`analysis.rs:13`); it never destructures `Mqtt5Meta`. Users read
`msg.meta.v5.as_ref().and_then(|v| v.correlation_data.clone())`. Filling `Mqtt5Meta`
fields therefore touches **zero macro code** — the receive-side plumbing is
`Option<Mqtt5Meta>` end to end, and `#[non_exhaustive]` guarantees each new field is
additive. Falsifiable: `grep` for `Mqtt5Meta` in `macros/` returns nothing; the binding
is by field name `meta`, type-opaque.

## 5. Ack-result type

### (a)/(e) The trade-off, stated, and the pick

Both upstream backends resolve a publish the instant it is enqueued (v4 `client.rs`
`publish`; v5 `v5/client.rs:113-125`, `:222-249` — all return `Result<(), ClientError>`
right after `send_async`, no PUBACK correlation; upstream v5 SubAck/PubAck reason codes
exist on the wire — `puback.rs:5-16`, `suback.rs:5-10` — but are dropped, never
surfaced, identical to v4). So in 0.4 there is **no real ack** on either backend; the
reason code is always synthesized `Success`. The fork/`mqtt5` ack-track is what later
produces *real* reason codes (`RUMQTTC_NEXT_AUDIT_2026.md:34`,
`MQTT5_CRATE_EVALUATION_2026.md:64-66`).

Two candidate shapes:

- **Option A — `publish() -> Result<(), MqttClientError>` (unit), add
  `publish_tracked()` later.** Simplest; ack-track is a purely additive method → no
  break. But it *permanently bifurcates* `publish` vs `publish_tracked`, the exact
  split MQTTnet/paho regret (`DUAL_PROTOCOL_API_DESIGN_2026.md:74,79-80`), and `publish`
  itself never gains acks.
- **Option B — `publish() -> Result<PublishReceipt, MqttClientError>` (chosen).** The
  outer `Result` is the enqueue outcome (channel closed/full → `ClientOperationError`,
  `error.rs:96-118`). `PublishReceipt` is an opaque, droppable handle you may `await`
  for the delivery outcome. This matches the locked intent "`publish()` returns a future
  resolving to a v5-shaped result; `Success` on v4" (`PLAN_0.4.md:43-46`,
  `DUAL_PROTOCOL_API_DESIGN_2026.md:64-66`).

```rust
// core/src/client/receipt.rs  (new)
#[must_use = "drop to fire-and-forget; await to observe the delivery outcome"]
pub struct PublishReceipt {
    inner: ReceiptInner,   // private
}
enum ReceiptInner {
    /// 0.4 upstream: enqueue already succeeded; outcome is synthesized.
    Immediate(PublishOutcome),
    /// RESERVED: resolves when the tracked backend's PUBACK/PUBCOMP notice
    /// fires. Never constructed in 0.4.
    #[allow(dead_code)]
    Tracked(/* oneshot::Receiver<AckNotice> */),
}

impl std::future::IntoFuture for PublishReceipt {
    type Output = Result<PublishOutcome, MqttClientError>;
    type IntoFuture = PublishReceiptFuture;   // owned, opaque, private innards — pinned in 0.4
    fn into_future(self) -> Self::IntoFuture { .. }   // Immediate resolves now
}

// core/src/client/receipt.rs — the nameable associated type, pinned NOW so the
// Track B switch stays additive. Its innards (Ready vs oneshot-awaiting) are private.
pub struct PublishReceiptFuture { /* private */ }
impl std::future::Future for PublishReceiptFuture {
    type Output = Result<PublishOutcome, MqttClientError>;
    fn poll(..) -> Poll<Self::Output> { .. }
}

#[non_exhaustive]
#[derive(Debug, Clone)]
pub struct PublishOutcome {
    /// The PUBACK/PUBCOMP reason code. Always `Success` on 0.4 (synthesized).
    pub reason: PubReasonCode,
    /// v5 ack properties (user props on the PUBACK). Always `None` in 0.4.
    pub v5: Option<Mqtt5AckMeta>,
}

/// Our facade reason code, v5-shaped superset (mirrors the CONNACK-superset
/// pattern already used by ConnectReasonCode at error.rs:16-63; wire source
/// puback.rs:5-16 / pubcomp.rs). v4 and upstream-v5-0.4 only ever yield Success.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PubReasonCode {
    Success,
    NoMatchingSubscribers,       // v5 only
    UnspecifiedError,            // v5 only
    ImplementationSpecificError, // v5 only
    NotAuthorized,               // v5 only
    TopicNameInvalid,            // v5 only
    QuotaExceeded,               // v5 only
    PayloadFormatInvalid,        // v5 only
}
```

Key ergonomics that make this non-breaking-forever and fire-and-forget-friendly:

- **Enqueue is eager** (inside `publish().await`), so **dropping the receipt = today's
  fire-and-forget** — the publish is already on the wire. Existing `publish(x).await?;`
  is byte-for-byte the same behavior.
- **`#[must_use]`** nudges but does not force awaiting.
- When the ack-track lands, `ReceiptInner::Tracked` is constructed instead of
  `Immediate`; `into_future` awaits the real notice; **`PublishReceipt`,
  `PublishOutcome`, `PubReasonCode` signatures are unchanged**, and the reserved
  `Success`-only codes start carrying real values. All three types are
  `#[non_exhaustive]`.

### (b) Populated vs reserved

| Element | 0.4 |
|---|---|
| `PublishReceipt`, `ReceiptInner::Immediate`, `IntoFuture` | populated |
| `PublishOutcome { reason: Success, v5: None }` | always synthesized |
| `PubReasonCode::Success` | the only value ever produced |
| other `PubReasonCode` variants, `ReceiptInner::Tracked`, `Mqtt5AckMeta` | defined, never produced |

### (c) Proof

Ack-track: swap the receipt's inner from `Immediate` to `Tracked` in the tracked
backend arm and start populating non-`Success` codes. Because `into_future`'s `Output`
type is fixed and `PubReasonCode`/`PublishOutcome` are `#[non_exhaustive]`, **no user
signature changes**. Falsifiable: the diff to enable real acks touches only (i) the
`BackendClient::Tracked` publish arm, (ii) `ReceiptInner`'s private constructor — zero
public signatures.

**Correction — the `IntoFuture` associated type is public and must be pinned now.**
`IntoFuture::IntoFuture` is a *nameable* public associated type, so it is itself part
of the public surface: shipping `type IntoFuture = std::future::Ready<..>` in 0.4 would
make Track B's switch to a oneshot-awaiting future a semver break. The "zero public
signatures" claim above holds **only because** 0.4 pins an owned opaque
`PublishReceiptFuture` (private innards) up front — the §5 sketch above. With that type
in place the Track B switch changes only `PublishReceiptFuture`'s private innards, and
stays additive/non-breaking as claimed.

## 6. Subscribe-options

### (a) 0.4 sketch

Per-filter v5 options exist on the wire as `rumqttc::v5::Filter` (`subscribe.rs:101-108`:
`nolocal`, `preserve_retain`, `retain_forward_rule`) and `SubscribeProperties`
(`subscribe.rs:195-199`: `id` = subscription identifier, `user_properties`). `$share`
is not a struct field — it is a `$share/{group}/{filter}` prefix on `Filter.path`.
The 0.4 slot:

```rust
// core/src/client/subscribe_options.rs  (new)
#[derive(Clone, Debug, Default)]
pub struct SubscribeOptions {
    qos: Option<QoS>,                       // shipped (already threaded via SubscriptionConfig)
    // v5 per-filter, RESERVED in 0.4 (fields present, builder methods withheld):
    no_local: Option<bool>,                 // → Filter.nolocal
    retain_as_published: Option<bool>,      // → Filter.preserve_retain
    retain_handling: Option<RetainHandling>,// → Filter.retain_forward_rule (subscribe.rs:182-193)
    subscription_id: Option<usize>,         // → SubscribeProperties.id
    share_group: Option<String>,            // → "$share/{group}/" path prefix
    user_properties: Vec<(String, String)>, // → SubscribeProperties.user_properties
}

#[non_exhaustive]
#[derive(Clone, Copy, Debug)]
pub enum RetainHandling { OnEverySubscribe, OnNewSubscribe, Never }  // maps 1:1, subscribe.rs:182-193
```

It threads through by **augmenting the existing `SubscriptionConfig`** consumed by
`subscribe_with_config` (`async_client.rs:344-362`) and the subscription builder
(`subscription_builder.rs`), and by widening `SubscriptionManager`'s subscribe call
sites (`subscription_manager.rs:442-448`, `:497-500`) to pass a `SubscribeOptions` into
`BackendClient::subscribe_raw`. The generated `subscription()` builder
(`codegen_typed_client.rs:191-194`) already returns a `SubscriptionBuilder`; new option
setters land on it additively.

**Impl note:** `v5::subscribe_with_properties(topic, qos, props)` internally builds
`Filter::new(topic, qos)` (`v5/client.rs:258`) and **cannot** set
`nolocal`/`preserve_retain`/`retain_forward_rule`. To thread the reserved per-filter
knobs the V5 `subscribe_raw` arm must use the `subscribe_many` path with a hand-built
`rumqttc::v5::Filter`, not `subscribe_with_properties`. Internal only — no public break.

### (b) Populated vs reserved

- **Shipped:** `qos` (existing behavior).
- **Reserved (fields defined, builder setters withheld until the merge/conflict rules of
  `FASTMQTT_API_IDEAS_2026.md:44-50` are written):** `no_local`, `retain_as_published`,
  `retain_handling`, `subscription_id`, `share_group`, `user_properties`.

Withholding the *setters* (not the fields) is the forward-proof move: the type shape and
its threading through `subscribe`/builder are locked in 0.4; turning a knob on later is
adding a builder method (additive) plus a `BackendClient::subscribe_raw` V5-arm branch.

### (c) Proof

Shared subscriptions land by shipping the `share_group(..)` setter + prefixing the path
in the V5 subscribe arm + a capability check on V4 (point 7). Per-subscription v5 options
(`FASTMQTT_API_IDEAS_2026.md:44`) land by shipping the withheld setters and the merge
rules. Both are additive because `SubscribeOptions` is `Default`,
non-exhaustive-by-private-fields, and already flows to the backend. Falsifiable: the
subscribe call path already carries a `SubscribeOptions` in 0.4 even though only `qos`
is set — verify by the fact that `subscribe_raw`'s V5 arm builds a full `Filter` from it.

## 7. Capability-error mechanism

### (a) 0.4 sketch — one typed path, earliest validation

```rust
// core/src/client/error.rs  (additive variant on the #[non_exhaustive] enum, error.rs:208)
#[non_exhaustive]
#[derive(Debug, Clone, thiserror::Error)]
pub enum CapabilityError {
    #[error("`{feature}` requires MQTT 5, but this connection negotiated MQTT 3.1.1")]
    RequiresV5 { feature: &'static str },
    #[error("`{feature}` is not supported by the active backend")]
    UnsupportedByBackend { feature: &'static str },   // reserved for fork/mqtt5-gated features
}

// MqttClientError gains (additive; enum is #[non_exhaustive], error.rs:208-249):
//   #[error("Unsupported capability: {0}")]
//   Capability(#[from] CapabilityError),
```

**Where validation fires (earliest feasible, per the hardening rule
`DUAL_PROTOCOL_API_DESIGN_2026.md:89-91`):**

1. **Connect time** — already the precedent: `to_backend_v4` rejects
   `ProtocolVersion::V5`, `ResumeFor`, sub-second keep-alive
   (`connection_options.rs:400-436`). In 0.4, `ResumeFor` on a V4 connect becomes
   `CapabilityError::RequiresV5 { feature: "session expiry" }` instead of the current
   stringly `ConfigurationValue`.
2. **Publish time** — in `BackendClient::publish_raw` (point 1a), before enqueue: if
   `self` is `V4` and `props.has_v5_fields()` (any of `message_expiry`/`user_properties`/
   `content_type`/`payload_format`/`response_topic`/`correlation_data`/`topic_alias`
   set), return `CapabilityError::RequiresV5 { feature: "publish property: <name>" }`.
   **Never silently drop** (`DUAL_PROTOCOL_API_DESIGN_2026.md:89`, the MQTT.js/MQTTnet
   regret at `:74,79`). This is the load-bearing check: setting `response_topic` on a v4
   connection is a typed error, not a dropped field.
3. **Subscribe time** — same predicate for `SubscribeOptions` v5 knobs / `$share` on a
   V4 connection.

Because 0.4 has *real* v5, on a V5 connection none of these fire — the check is
specifically the v4-degradation guard.

### (b) Populated vs reserved

- `CapabilityError::RequiresV5` — **active** in 0.4 (fires on v5-props-over-v4 at
  connect/publish/subscribe).
- `CapabilityError::UnsupportedByBackend` — **reserved**: it is the single path for
  future backend-gated features (enhanced AUTH `MQTT5_CRATE_EVALUATION_2026.md:75`,
  ack-track semantics, QUIC) to say "needs another backend."

### (c) Proof

Shared-subs, AUTH, and ack-track all **reuse this one type**: each new capability adds a
call to the same `RequiresV5`/`UnsupportedByBackend` constructor at its earliest
validation point, and `MqttClientError::Capability` is already a variant. Because
`MqttClientError` (`error.rs:208`) and `CapabilityError` are `#[non_exhaustive]`, adding
the `Capability` variant now and new `CapabilityError` variants later are both
non-breaking. Falsifiable: there is exactly one error path for "feature needs a stronger
protocol/backend," and it is validated before any wire I/O.

## 8. Session semantics

### (a) 0.4 sketch — `SessionPolicy` → both backends, and the resubscribe decision

`SessionPolicy` (`connection_options.rs:42-62`) and its documented v4 mapping already
exist. 0.4 adds the v5 conversion parallel to `to_backend_v4`
(`connection_options.rs:397-465`):

```rust
pub(crate) fn to_backend_v5(&self)
    -> Result<rumqttc::v5::MqttOptions, MqttClientError>
{
    let mut o = rumqttc::v5::MqttOptions::new(id, host, port);
    match self.session {
        SessionPolicy::CleanPerConnection => {              // v5/mod.rs:259, :329
            o.set_clean_start(true);
            o.set_session_expiry_interval(Some(0));
        }
        SessionPolicy::Resume => {
            if self.client_id.is_empty() {                  // same rule as v4 (:430)
                return Err(/* ConfigurationValue: empty client_id */);
            }
            o.set_clean_start(false);
            o.set_session_expiry_interval(Some(u32::MAX));  // "never expires"
        }
        SessionPolicy::ResumeFor(d) => {                    // NOW SUPPORTED on v5
            o.set_clean_start(false);
            let secs = d.as_secs().min(u32::MAX as u64) as u32; // round/saturate
            o.set_session_expiry_interval(Some(secs));
        }
    }
    // keep_alive, credentials, transport, last_will: analogous to v4 arm.
    Ok(o)
}
```

`to_backend_v4` keeps rejecting `ResumeFor` (`connection_options.rs:420-427`) — but as
`CapabilityError::RequiresV5 { feature: "session expiry" }` in 0.4. The
`backend::BackendOptions` escape-hatch enum (`connection_options.rs:585-589`) gains its
reserved `V5(&mut rumqttc::v5::MqttOptions)` arm (it is already `#[non_exhaustive]` for
exactly this).

### (b) The resubscribe-decision flow — already correct, and why

The critical correctness point (`DUAL_PROTOCOL_API_DESIGN_2026.md:50-51`, `:65-66`:
"auto-resubscribe logic that is right on v4 is wrong on v5"): the decision to resubscribe
must consult the **CONNACK `session_present` flag**, never the configured
`clean_session`/`SessionPolicy`. Our `run()` loop already does this — it branches on the
*incoming* `ConnAck.session_present` (`async_client.rs:194-225`): resubscribe when
`session_present == false`, skip when `true`. That is protocol-agnostic and stays correct
under v5 `clean_start=false` + finite expiry: if the broker expired the session it sends
`session_present=false` and we resubscribe; if it kept it, `true` and we don't.

0.4 preserves this by having **`BackendEvent::Connected { session_present }` carry the
CONNACK flag from both arms** (point 1a). The resubscribe call
(`subscription_manager.rs:489-521`) is unchanged in *trigger*; the only forward-proofing
is that the flag now originates from `BackendEvent`, not a direct `rumqttc::ConnAck`
match. The known resubscribe *failure-surfacing* gap (`PLAN_0.4.md:60-100`, §2c) is **out
of scope for this foundation** — it rides the ack-track, not the protocol base — but the
base does not block it because `ReceiveEvent` is already `#[non_exhaustive]` (its home).

### (c) Proof

Falsifiable claim: **no code path decides resubscription from `SessionPolicy`/
`clean_session` config** — `grep` the run loop; the only inputs to the resubscribe branch
are `ConnAck.session_present` and `ConnAck.code` (`async_client.rs:194-225`). Therefore v5
session expiry cannot desync resubscription. `ResumeFor` becoming representable on v5 is
additive (a config that previously errored now succeeds — never a break).

## 9. Subscribe-grant channel (subscribe-side ack, forward-proofed)

### (a) Why this is NOT a `SubscribeReceipt` — the category difference

Publish-ack is a **one-shot** (1 message → 1 PUBACK → a receipt is the right shape,
point 5). Subscribe-grant is a **recurring lifecycle signal**: a `Subscriber<T>`
outlives the SUBACK that created it, and after every session-less reconnect
`handle_resubscribe_all` re-issues SUBSCRIBE per broker filter
(`subscription_manager.rs:489-521`) — so over one subscriber's lifetime there are **N
SUBACKs** (initial + each reconnect), each of which may re-grant a different QoS or
reject outright (the §2c hole, `PLAN_0.4.md:60-100`). Grants are also **per broker
filter, fanned out**: overlapping typed subscribers share one wire subscription
(`PLAN_0.3.md:129-130`), so a grant/loss must be *broadcast* to every subscriber of
that filter — a one-shot receipt keyed to one `subscribe()` call cannot represent that.

Ecosystem confirms: thin protocol clients (1 `subscribe()` = 1 wire SUBSCRIBE) return
the grant; every **managed reconnecting client** — which we are — surfaces grants as
events/callbacks/stream elements. HiveMQ, the one from-scratch dual-protocol design
with no regrets, puts the SUBACK **in the message stream itself**. MQTTnet's managed
layer, which lacked a crisp recurring-ack story, was deleted in v5. So the grant's home
is the subscriber's **`ReceiveEvent` stream** (already `#[non_exhaustive]`,
`routing/subscriber.rs:53`), and `subscribe()`'s return type **never changes**.

### (b) 0.4 sketch — reserved variants + concrete payload types

```rust
// core/src/routing/subscriber.rs — additive variants on the existing enum (:53)
#[non_exhaustive]
pub enum ReceiveEvent<M, E> {
    Message(M),
    DecodeFailed(E),
    Lagged { missed: u64 },

    // === RESERVED in 0.4, never constructed (upstream drops SUBACK codes;
    // constructed by the ack-track backend via BackendEvent::AckNotice) ===
    /// The broker (re-)granted this subscription. Fired on the initial SUBACK
    /// and after every reconnect-resubscribe.
    SubscriptionGranted(SubscriptionGrant),
    /// The broker refused this subscription (initial or on resubscribe).
    /// The stream stays open but will receive no further messages.
    SubscriptionLost(SubscriptionLoss),
}

// core/src/routing/grant.rs (new) — CONCRETE types. No new generic parameter may
// ever be added to ReceiveEvent<M, E> — THAT would be the semver break.
#[non_exhaustive]
#[derive(Debug, Clone)]
pub struct SubscriptionGrant {
    pub qos: QoS,          // granted maximum QoS — may be lower than requested
    pub requested: QoS,    // for downgrade detection
}

#[non_exhaustive]
#[derive(Debug, Clone)]
pub struct SubscriptionLoss {
    pub reason: SubReasonCode,   // v5-shaped superset, same pattern as PubReasonCode
}

#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubReasonCode {   // wire source: v5 suback.rs:5-10; v4 0x80 → UnspecifiedError
    UnspecifiedError, ImplementationSpecificError, NotAuthorized,
    TopicFilterInvalid, PacketIdentifierInUse, QuotaExceeded,
    SharedSubscriptionsNotSupported, SubscriptionIdentifiersNotSupported,
    WildcardSubscriptionsNotSupported,
}
```

**Active in 0.4: nothing on this path.** `subscribe()` keeps returning
`Result<MqttTopicSubscriber, MqttClientError>` (`codegen_typed_client.rs:179-189`); the
three types are defined and re-exported but never constructed — exactly
`PubReasonCode`'s posture (point 5). No behavior change, no call-site break.

### (c) Deferred-plugs-in-here proof

When the ack-track lands: (i) its normalizer constructs the reserved
`BackendEvent::AckNotice` (point 1) carrying the correlated SUBACK; (ii) the
subscription-manager actor maps filter → affected subscriber IDs (the same
`mqtt-topic-engine` reverse-mapping §2c already needs, `PLAN_0.4.md:90-95`) and pushes a
grant/loss into each subscriber's stream — the delivery is private (`Subscriber` already
has the side-channel precedent: `take_lag` over `Arc<AtomicU64>`,
`routing/subscriber.rs:123-144`); (iii) the reserved variants start being produced.
**Diff touches the tracked-backend arm, the actor, and `Subscriber::recv` internals —
zero public signatures.** The initial `subscribe()` and every reconnect-resubscribe flow
through the identical path, closing the §2c reconnect hole with the same machinery — no
receipt design can say that. Later, a `MqttTopicSubscriber::grant_status()` accessor
(fetch-on-demand sugar) is a new inherent method reading the same internal state:
additive by definition, spelling decidable when it ships.

**Macro implications: zero.** The generated `subscribe()`/`subscription()` signatures are
untouched; the grant vocabulary lives entirely in `core` types the macro never names —
same argument as `Mqtt5Meta` (point 4). The `publish` return-type change (point 3)
remains the *sole* macro break in 0.4.

**Consumer caveat (document honestly):** per MQTT spec the broker may deliver matching
PUBLISHes **before** the SUBACK, so `SubscriptionGranted` is not guaranteed to precede
the first `Message`. The enum's own docs already forbid `while let
Some(ReceiveEvent::Message(m))` and mandate a wildcard arm (`routing/subscriber.rs:26-42`),
so existing correct consumers are undisturbed when the variants go live and the "I don't
care about the grant" case stays free.

## 10. `IncomingMessage` / `DecodeFailure` — close the last additive-field gap

`IncomingMessage<T>` (`client/subscriber.rs:19-27`) and `DecodeFailure<E>` (`:32-40`) are
the **only** public receive types with public fields and **no `#[non_exhaustive]`** —
constructible off-crate via struct literal, re-exported at `client.rs:36` / `lib.rs:146`.
Every sibling receive type (`ReceiveEvent`, `MessageMeta`, `Mqtt5Meta`,
`ConnectReasonCode`, the connection-state enums) already carries the attribute; these two
were missed. For the four named deferred features the gap is dodged because v5 receive
data lives in `meta` — but any future per-message handle (a manual-ack token, an
RPC-server `respond()` handle bound to the message) would naturally add a field to
`IncomingMessage`, and that is a semver break the foundation must prevent.

**0.4 fix (near-free now, hard break later):** add `#[non_exhaustive]` to both structs and
a `::new()` test constructor mirroring `MessageMeta::new`. They take the point-3
return-type break anyway, so this rides the same 0.4 major.

## Feature-flag story

- **v4 and v5 are BOTH always compiled** — they are modules of the single `rumqttc`
  dependency (`lib.rs:113`), so there is no cargo gate and no diamond. `BackendClient`
  dispatches at runtime on `ConnectionOptions.protocol` (`connection_options.rs:65-73`).
  This is the Design A runtime enum, now *cheaper* than Design A assumed (§0).
- **Transport features stay additive and type-shape-invariant** — `websocket`,
  `tls-rustls*`, `tls-native`, `proxy` (`core/Cargo.toml:22-26`) already forward to the
  backend and never change public types. v5's rustls/proxy live under the *same* rumqttc
  feature flags (`v5/eventloop.rs:18,31`), so no new transport feature is needed.
- **`mqtt-topic-engine`'s `rumqttc` interop feature** (`mqtt-topic-engine/Cargo.toml:35`)
  needs **only additive converters** — a `to_rumqttc_v5()` and
  `From<rumqttc::v5::mqttbytes::QoS>` alongside the existing `to_rumqttc()`/
  `From<rumqttc::QoS>` (`qos.rs:50-56`, `:92-99`), because upstream v5 has a distinct
  `QoS` type (`v5/mqttbytes/mod.rs:13`). **No new engine feature and no `-next` variant**
  (the `-next` variant in `PLAN_0.4.md:119` was a fork artifact; upstream needs none).
  The engine version still bumps only if the §2c resubscribe return-type change lands —
  which is *not* in this foundation.
- **Reserved additive feature (not built in 0.4):** `backend-tracked` (fork / `mqtt5`) —
  strips *in* a third `BackendClient` arm, never changes a public type
  (`DUAL_PROTOCOL_API_DESIGN_2026.md:11-12,96`). The `unstable-backend-api` escape hatch
  (`connection_options.rs:577-590`) already models the additive-`V5`-arm pattern.

## Files touched + line estimate

| File | Change | ~lines |
|---|---|---|
| `core/src/client/backend.rs` **(new)** | `BackendClient`, `BackendEventLoop`, `BackendEvent`, both normalizers, `publish_raw`/`subscribe_raw` stamping macro | 180-210 |
| `core/src/client/async_client.rs` | field `AsyncClient`→`BackendClient` (`:31`); connect branches on protocol to `to_backend_v4/_v5` + v5 `AsyncClient::new` (`:78-82`); `establish_connection`/`run` consume `BackendEvent` (`:127-306`) | 70-100 (mostly moved, not added) |
| `core/src/client/publish_options.rs` **(new)** | `PublishOptions` + builder + `PayloadFormat`, `PublishPropsWire` | 90-120 |
| `core/src/client/receipt.rs` **(new)** | `PublishReceipt`, `PublishOutcome`, `PubReasonCode`, `IntoFuture` | 60-90 |
| `core/src/client/subscribe_options.rs` **(new)** | `SubscribeOptions` + `RetainHandling` (reserved setters) | 50-70 |
| `core/src/message_meta.rs` | fill `Mqtt5Meta` (`:49-51`), `RawMeta.v5` (`:55-60`) + `Mqtt5MetaWire::from(v5 props)` | 40-60 |
| `core/src/client/publisher.rs` | `client: BackendClient`; `publish*` return `PublishReceipt`; thread `PublishOptions` (`:13-123`) | 40-60 |
| `core/src/client/connection_options.rs` | `to_backend_v5` + `BackendOptions::V5` (`:585-589`); `ResumeFor`→`CapabilityError` | 60-80 |
| `core/src/client/error.rs` | `CapabilityError`, `MqttClientError::Capability`, `ConnectReasonCode::from_v5`, `from_backend_v5` (`:16-118,208-249`) | 40-60 |
| `core/src/routing/subscription_manager.rs` | subscribe call sites take `SubscribeOptions`, call `BackendClient` (`:442-448,:497-500`) | 20-30 |
| `core/src/routing/grant.rs` **(new)** | `SubscriptionGrant`, `SubscriptionLoss`, `SubReasonCode` (reserved, point 9) | 30-40 |
| `core/src/routing/subscriber.rs` | reserved `ReceiveEvent::{SubscriptionGranted,SubscriptionLost}` variants (`:53`) | 10-15 |
| `core/src/client/subscriber.rs` | `#[non_exhaustive]` + `::new()` on `IncomingMessage`/`DecodeFailure` (`:19-40`, point 10) | 10-15 |
| `core/src/connection.rs` | hold `BackendClient` for shutdown | 10-15 |
| `mqtt-topic-engine/src/qos.rs` | `to_rumqttc_v5` + `From<v5 QoS>` (`:49-56,:92-99`) | 15-25 |
| `macros/src/codegen.rs` + `codegen_typed_client.rs` | `publish` return type + `publish_with` (`codegen.rs:308-316`, `codegen_typed_client.rs:139-145`); subscription builder option setters | 40-60 |
| `core/src/lib.rs` | re-export `PublishOptions`, `PublishReceipt`, `PublishOutcome`, `PubReasonCode`, `SubscribeOptions`, `CapabilityError` | 10 |

**Total ≈ 725-1050 gross, of which 250-350 is moved/reshaped rather than net-new.**
Net-new is dominated by the four new type files (point 2/5/6) and the `backend.rs`
normalizers — consistent with the research's ~400-550 estimate for the *incremental* work
once the new-type surface (which the research counted partly in 0.3) is excluded. The
macro change is the single ~40-60 line touch the research flagged as the only `macros/`
change (`DUAL_PROTOCOL_API_DESIGN_2026.md:113` said "Untouched: macros/ entirely" — that
referred to the *backend swap*; the deliberate one-time macro change here is the
`publish`/`publish_with` slot, point 3, and is the sole exception).

## 0.4 ships / 0.4 reserves / never-in-base

| # | Point | 0.4 SHIPS | 0.4 RESERVES | NEVER in base |
|---|---|---|---|---|
| 1 | BackendClient/Event | `V4`+`V5` arms, 6 live `BackendEvent` variants, both normalizers | `AckNotice` variant, 3rd backend arm | per-protocol cargo gate; protocol type-param |
| 2 | PublishOptions | qos, retain, message_expiry, user_properties, content_type, payload_format, response_topic, correlation_data | `topic_alias` field (setter withheld) | public struct fields |
| 3 | generated publish | `publish` (new return) + `publish_with(opts)` | — | required `opts` param; `Into<Option>` overload |
| 4 | Mqtt5Meta | all 7 receive fields (Some on v5, None on v4) | (future additive fields via `#[non_exhaustive]`) | cfg-gating the `v5` field |
| 5 | ack-result | `PublishReceipt`+`IntoFuture`, `PublishOutcome{Success}` | non-`Success` `PubReasonCode`, `ReceiptInner::Tracked`, `Mqtt5AckMeta` | `publish`→unit return; a permanent `publish_tracked` split |
| 6 | SubscribeOptions | `qos` | no_local, retain_as_published, retain_handling, subscription_id, share_group, user_properties (fields, setters withheld) | per-filter options as separate public method |
| 7 | Capability-error | `CapabilityError::RequiresV5` + `MqttClientError::Capability`, validated at connect/publish/subscribe | `UnsupportedByBackend` | silent drop of v5 data on v4 |
| 8 | Session | `to_backend_v5` clean_start+expiry, `ResumeFor` on v5, session_present-driven resubscribe | `BackendOptions::V5` escape arm | resubscribe keyed on config instead of CONNACK |
| 9 | Subscribe-grant | `subscribe()` return unchanged; `SubscriptionGrant`/`SubscriptionLoss`/`SubReasonCode` types defined | `ReceiveEvent::{SubscriptionGranted,SubscriptionLost}` variants; `grant_status()` accessor | new generic on `ReceiveEvent<M,E>`; `subscribe()`→grant in return; one-shot `SubscribeReceipt` |
| 10 | Receive structs | `#[non_exhaustive]` + `::new()` on `IncomingMessage`/`DecodeFailure` | (future additive fields) | public-field struct literal off-crate |

## Retire note

The old **A/B/C v5 framing in `FUTURE_WORK_RESEARCH.md`** (three mutually-exclusive
strategies for adding MQTT 5) is **superseded by Design A** as fixed in
`DUAL_PROTOCOL_API_DESIGN_2026.md:9-14` and by this document. Concretely: (1) the v5 base
is **upstream `rumqttc::v5`**, not the `-next` fork — so `PLAN_0.4.md:102-135` (§6 backend
swap) and `:29-59` (§3 fork-gated ack surfacing) are **re-scoped**: they describe the
*ack-track*, which this foundation deliberately **defers** and merely keeps unblockable
(points 1c, 5c). (2) There is **no per-protocol cargo feature** and **no `-next` interop
variant** in `mqtt-topic-engine` — both were fork artifacts. (3) The ack-track (fork or
`mqtt5`) is no longer a *prerequisite* for MQTT 5; it is an **additive third
`BackendClient` arm** layered on top of this foundation. Anyone reading the A/B/C sections
or `PLAN_0.4.md` §6 as the protocol plan should be redirected here.
