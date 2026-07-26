# 0.4 Implementation Plan — Track A (upstream `rumqttc::v5`)

> **ARCHIVED — Track A shipped in 0.4.0 (2026-07-26).** Steps 1–5 landed on
> 2026-07-11 and step 6 (the release) was deferred at the time, so that the v5
> line could be released as one "MQTT 5, fully typed, with RPC" story rather
> than as a thin cut; it was cut on 2026-07-26. This doc is kept intact as the
> historical implementation record. The roadmap is
> [ROADMAP_v5.md](../ROADMAP_v5.md).

*Implementation-level companion to [PLAN_0.4_FOUNDATION.md](./PLAN_0.4_FOUNDATION.md)
(the frozen design of record) and [PLAN_0.4.md](./PLAN_0.4.md) (scope + order of
work). This doc turns the 10 forward-proof points and the 6-step order into
concrete, file-level sub-tasks against the code as it exists TODAY. It does NOT
redesign; where it deviates from a FOUNDATION assumption or corrects a drifted
citation, it says so explicitly (see "Citation corrections" and "Deviations"
at the end). Internal working doc; lives under `docs/PLAN_*` which is excluded
from the published package — it does not ship.*

## Scope guard (READ FIRST)

- **Track A only.** 0.4 = MQTT 5 wire support on the **upstream** `rumqttc::v5`
  module (already in the tree, `rumqttc 0.25.1`, verified `lib.rs:113 pub mod v5;`).
  Both v4 and v5 are always compiled; `BackendClient` is a **runtime enum**, no
  cargo gate, no diamond (FOUNDATION §0).
- **Track B (ack track) is OUT OF SCOPE.** Its reserved slots are *added but never
  wired*: `BackendClient::Tracked`, `BackendEvent::AckNotice`,
  `ReceiptInner::Tracked`, `ReceiveEvent::{SubscriptionGranted,SubscriptionLost}`,
  `SubReasonCode`, the per-filter `SubscribeOptions` v5 knobs, the `topic_alias`
  knob. Every one of these compiles, is re-exported where the design says, and is
  `#[allow(dead_code)]`/unreachable in 0.4. See the "Reserve-only checklist".
- **The one deliberate breaking change:** generated `publish()` and the
  hand-written `MqttPublisher::publish*` methods change return type
  `Result<(), MqttClientError>` → `Result<PublishReceipt, MqttClientError>`. This
  spans `core` + `macros` + `examples` + `README` and is sequenced as a single
  atomic step (Step 3). `clear_retained` stays `Result<(), _>` (FOUNDATION §3c
  caveat 2).

## Ground-truth field/type map (what the swap touches)

The bare backend client `rumqttc::AsyncClient` is held in **four** places today.
All flip to `BackendClient` together (the atomic field-swap, Step 1.4):

| Holder | File:line (today) | Field |
|---|---|---|
| `MqttClient<F>` | `async_client.rs:31` | `client: AsyncClient` |
| `MqttPublisher<T,F>` | `publisher.rs:14` | `client: AsyncClient` |
| `SubscriptionManagerActor<T>` | `subscription_manager.rs:173` | `client: AsyncClient` |
| `MqttConnection` | `connection.rs:16` | `client: AsyncClient` |

The event loop `rumqttc::EventLoop` is held/threaded through
`Established.event_loop` (`async_client.rs:47`) and the `run`/`establish_connection`
signatures (`:113-129`, `:166-170`) → becomes `BackendEventLoop`.

Backend call sites that must dispatch through `BackendClient`:
- publish: `publisher.rs:98-105` (`publish_with_retain_override`) and
  `publisher.rs:114-122` (`clear_retained`).
- subscribe: `subscription_manager.rs:445-448` (initial) and `:497-500`
  (resubscribe); unsubscribe `:379-380`, `:540-541`.
- disconnect: `connection.rs:55`.

---

## Step 1 — Backend enum + config converters + error/QoS `From` + capability error

Implements FOUNDATION **§1 / §7 / §8**. Goal: introduce the backend abstraction
and the v5 config/QoS/error plumbing, wired V4-first so the tree stays green, then
light up the V5 construction branch.

### 1.1 QoS v5 converters — `mqtt-topic-engine/src/qos.rs` — ACTIVE (§1)
- Add `pub fn to_rumqttc_v5(self) -> rumqttc::v5::mqttbytes::QoS` next to
  `to_rumqttc` (`qos.rs:49-56`), same `#[cfg(feature = "rumqttc")]` gate.
- Add `impl From<rumqttc::v5::mqttbytes::QoS> for QoS` next to the existing
  `From<rumqttc::QoS>` (`qos.rs:91-100`). Upstream v5 `QoS` is a **distinct enum**
  (`v5/mqttbytes/mod.rs:13`), so this cannot reuse the v4 impl.
- No new engine feature; the `rumqttc` interop feature already pulls the whole
  crate (v4+v5).

### 1.2 Capability-error type — `core/src/client/error.rs` — ACTIVE + RESERVED (§7)
- New `#[non_exhaustive] pub enum CapabilityError` with `thiserror`:
  - `RequiresV5 { feature: &'static str }` — **ACTIVE**.
  - `UnsupportedByBackend { feature: &'static str }` — **RESERVED** (fork/mqtt5).
- Add variant to `MqttClientError` (the `#[non_exhaustive]` enum at
  `error.rs:208-249`): `Capability(#[from] CapabilityError)`.
- Add `ConnectReasonCode::from_v5(code: rumqttc::v5::mqttbytes::v5::ConnectReturnCode)`
  next to `from_v4` (`error.rs:65-77`). The facade enum (`error.rs:16-63`) is
  already the v5 superset — this is a pure mapping, no enum change.
- Add `ClientOperationError::from_backend_v5(err: rumqttc::v5::ClientError)` and a
  `MqttClientError::from_backend_v5_client_error` mirror of
  `from_backend_client_error` (`error.rs:257-259`). (`ClientOperationError`
  `error.rs:96-118` is protocol-neutral; only the source enum type differs.)
- **Also add `ConnectionEstablishmentError::from_backend_v5`** (NOT only the
  `ClientOperationError` one above). The existing `from_backend` (`error.rs:195-205`)
  special-cases `ConnectionError::ConnectionRefused(code) → BrokerRejected { code }`;
  the v5 mirror does the same but takes `rumqttc::v5::ConnectionError` and maps its
  `ConnectionRefused(ConnectReturnCode)` (`v5/eventloop.rs:53`) via
  `ConnectReasonCode::from_v5`. This is what lets the poll-error arm recover the
  rejection reason code instead of losing it inside the opaque `BackendError` — see
  B2 below and Step 2.2. Without it, a rejected v5 CONNACK (which arrives as a poll
  `Err`, never as `Ok(Incoming(ConnAck))`) degrades to an opaque `PollError`.

### 1.3 `to_backend_v5` + `BackendOptions::V5` — `core/src/client/connection_options.rs` — ACTIVE (§8)
- Add `pub(crate) fn to_backend_v5(&self) -> Result<rumqttc::v5::MqttOptions, MqttClientError>`
  parallel to `to_backend_v4` (`connection_options.rs:397-465`):
  - `SessionPolicy::CleanPerConnection` → `set_clean_start(true)` +
    `set_session_expiry_interval(Some(0))`.
  - `SessionPolicy::Resume` → empty-`client_id` guard (same rule as `:430`) +
    `set_clean_start(false)` + `set_session_expiry_interval(Some(u32::MAX))`.
  - `SessionPolicy::ResumeFor(d)` → **NOW SUPPORTED**: `set_clean_start(false)` +
    `set_session_expiry_interval(Some(d.as_secs().min(u32::MAX as u64) as u32))`.
  - keep_alive / credentials / transport / last_will: mirror the v4 arm. Reuse
    `backend_transport()` (`:467-534`) — v5 rustls/proxy live under the *same*
    rumqttc feature flags, but `rumqttc::Transport` and `rumqttc::v5` share the
    crate-root `Transport`, so a v5-typed transport builder or a shared helper is
    needed (see Deviation D5). **`last_will` needs a v5-specific conversion (M6c):**
    v5 `LastWill` is a **distinct type** (`v5/mqttbytes/v5/connect.rs:358`) from the
    v4 `LastWill`, so the will QoS must go through `QoS::to_rumqttc_v5()` (Step 1.1)
    and build the v5 `LastWill`, not reuse the v4 one.
- Change the `to_backend_v4` `ResumeFor` rejection (`:420-427`) from a stringly
  `ConfigurationValue` to `CapabilityError::RequiresV5 { feature: "session expiry" }`.
- `backend` escape-hatch module (`:577-590`): add the
  `V5(&'a mut rumqttc::v5::MqttOptions)` arm to `BackendOptions` (already
  `#[non_exhaustive]` for exactly this). **ACTIVE (M5):** `to_backend_v5` RUNS the
  `BackendOptions::V5` tweak loop, symmetric to the v4 loop at `:458-462`, so the
  arm is constructed and matched in 0.4 — it is NOT reserve-only. **Existing tweak
  closures gain a wildcard/`V5` arm** for the new variant (any closure that
  exhaustively matches `BackendOptions` breaks to compile until it handles `V5`).

### 1.4 `backend.rs` new module + the atomic field swap — `core/src/client/backend.rs` (new) + 4 holders — ACTIVE + RESERVED (§1)
- New file `core/src/client/backend.rs` (add `pub(crate) mod backend;` to
  `client.rs:1-20`):
  ```rust
  #[derive(Clone, Debug)]   // LOAD-BEARING: MqttClient derives Clone+Debug and
  pub(crate) enum BackendClient {   // get_publisher clones the client (async_client.rs:322);
      V4(rumqttc::AsyncClient),     // both v4 and v5 AsyncClient are Clone+Debug.
      V5(rumqttc::v5::AsyncClient),
      // RESERVED (Track B), never matched in 0.4:
      // Tracked(...),  // add behind `backend-tracked` feature later
  }
  pub(crate) enum BackendEventLoop { V4(rumqttc::EventLoop), V5(rumqttc::v5::EventLoop) }
  ```
- `impl BackendClient` methods that dispatch the two calls we actually make. A
  small private declarative macro stamps the near-identical arms. **These ship with
  INTERIM signatures in Step 1** (so Step 1 compiles standalone — `PublishPropsWire`
  and `SubscribeOptions` do not exist until Steps 3/4), then are widened later:
  - `publish_raw(&self, topic, qos, retain, payload: Bytes) -> Result<(), MqttClientError>`
    **(interim, Step 1)** — V4 arm calls `publish_bytes` (`v5/client.rs` equivalents
    at v4 `client.rs`); V5 arm calls `publish_bytes_with_properties`
    (`v5/client.rs:222`) with **empty** `PublishProperties::default()` for now.
    **Widened in Step 3.3/3.5** to `publish_raw(.., payload: Bytes, props: PublishPropsWire)`
    (the V5 arm passes `props.into_v5()`; the capability check lands then).
  - `subscribe_raw(&self, topic, qos) -> Result<(), MqttClientError>`
    **(interim, Step 1)** — V4 arm `subscribe(topic, qos)`; V5 arm builds a
    `rumqttc::v5::Filter` (`v5/mqttbytes/v5/subscribe.rs:102`) from `qos` alone and
    uses `subscribe_many` (`v5/client.rs:341`) NOT `subscribe_with_properties` (see
    FOUNDATION §6 impl note — `subscribe_with_properties` can't set per-filter knobs).
    **Widened in Step 4.1** to `subscribe_raw(.., opts: &SubscribeOptions)` (the V5
    arm builds the full `Filter` from `opts`).
  - `unsubscribe(&self, topic) -> Result<(), MqttClientError>` — both arms.
  - `disconnect(&self) -> Result<(), MqttClientError>` — both arms.
- **Atomic swap** (single change set, tree green after): flip the four
  `client: AsyncClient` fields (table above) to `BackendClient`; flip
  `Established.event_loop`/`run`/`establish_connection` `EventLoop` →
  `BackendEventLoop`. Wire `connect_with_config` (`async_client.rs:78-82`) to
  branch on `config.connection.protocol`:
  - `ProtocolVersion::V4` → `to_backend_v4()` + `rumqttc::AsyncClient::new` →
    `BackendClient::V4` / `BackendEventLoop::V4`.
  - `ProtocolVersion::V5` → `to_backend_v5()` + `rumqttc::v5::AsyncClient::new`
    (`v5/client.rs:56`) → `BackendClient::V5` / `BackendEventLoop::V5`.
- `SubscriptionManagerActor::spawn` (`subscription_manager.rs:188-193`) now takes
  `BackendClient`; its four call sites (`:379`, `:447`, `:499`, `:540`) route
  through the new dispatch methods. `MqttConnection::new`/`shutdown`
  (`connection.rs:23-70`) hold `BackendClient` and call `self.client.disconnect()`.
- **Build-green note:** this is the one wide touch. Done as one change set it is
  NOT a red window — the V4 path is preserved byte-for-byte behind the wrapper; the
  V5 arms compile immediately because the whole v5 module is already in the dep tree.
  **But Step 1 compiles ONLY with the interim `publish_raw`/`subscribe_raw`
  signatures above** (no `PublishPropsWire`, no `SubscribeOptions` — those types are
  born in Steps 3/4). The widening is explicitly sequenced: `publish_raw` grows its
  `props: PublishPropsWire` param in **Step 3.3/3.5**, `subscribe_raw` grows its
  `opts: &SubscribeOptions` param in **Step 4.1**. Land 1.1–1.3 first (purely
  additive, green), then 1.4 as the single wrapping commit, still green on the
  interim signatures.

### 1.5 `BackendEvent` type (defined here, consumed in Step 2) — `core/src/client/backend.rs` — ACTIVE + RESERVED (§1)
Define the enum now so Step 2 only adds the normalizers/consumer:
```rust
pub(crate) enum BackendEvent {
    Connected { session_present: bool, reason: ConnectReasonCode },
    Rejected  { code: ConnectReasonCode },
    Message   { topic: Bytes, payload: Bytes, meta: RawMeta },
    Disconnected { initiator: DisconnectInitiator },
    Progress,
    PollError(BackendError),
    // ACTIVE internal, added in Step 5.1 (needs SubReasonCode from Step 4.2, so it
    // joins the enum then, not in Step 1): SubAckObserved { codes: Vec<SubReasonCode> }
    #[allow(dead_code)]
    AckNotice(AckNotice),   // RESERVED (Track B), never constructed in 0.4
}
```
`AckNotice` is a RESERVED stub type (empty/private-fielded). `DisconnectInitiator`
is a small `{ Broker(Option<DisconnectReasonCode>), Client }` enum mapping to the
existing `DisconnectReason::{BrokerDisconnected, CleanShutdown}`
(`connection_state.rs:52-68`). **The `Broker` arm carries the v5 disconnect reason
code (M4, ACTIVE in 0.4):** v4 has no such code (`None`); v5 delivers
`Incoming::Disconnect(Disconnect { reason_code, .. })`, so the code populates
`DisconnectReason::BrokerDisconnected {}` — see Step 2.5.

### Step 1 tests
- **unit** `qos.rs`: round-trip `to_rumqttc_v5` and `From<v5 QoS>` for all three
  levels; assert distinct-enum mapping (mirror the existing v4 test posture).
- **unit** `connection_options.rs` (extend the `tests` mod at `:592-706`):
  - `to_backend_v5` maps each `SessionPolicy` arm to the right
    `clean_start`+`session_expiry_interval` (assert via the `unstable-backend-api`
    accessor or a thin `#[cfg(test)]` getter — v5 `MqttOptions` getters exist).
    **Also assert `last_will`, `credentials`, and `keep_alive` are carried onto the
    v5 `MqttOptions` (M6c), not just `SessionPolicy`** — in particular the will maps
    to a v5 `LastWill` (distinct type, `v5/mqttbytes/v5/connect.rs:358`) with its QoS
    routed through `to_rumqttc_v5()`.
  - `ResumeFor` now `Ok` on v5, still `Err(CapabilityError::RequiresV5)` on v4
    (update the existing `to_backend_validates_instead_of_panicking` ResumeFor case
    at `:698-704` — **this test breaks and must change**: the error type is now
    `MqttClientError::Capability`, not `ConfigurationValue`).
  - empty-`client_id` + `Resume` guard on v5.
- **unit** `error.rs`: `ConnectReasonCode::from_v5` mapping for the v5 CONNACK
  codes (`v5/mqttbytes/v5/connack.rs:7`).
- **Existing test that breaks:** `from_url_protocol_param` (`connection_options.rs:636-651`)
  asserts `to_backend_v4()` for a `protocol=5` URL errors with `"0.4"` in the
  message. In 0.4 a `protocol=5` connection is *valid* — this assertion must be
  rewritten to check that V5 now routes to `to_backend_v5` (and drop the "arrives
  in 0.4" wording; also update `connection_options.rs:71` doc and `:197` doc).

---

## Step 2 — v5 event-loop normalization → `BackendEvent`; populate `Mqtt5Meta`

Implements FOUNDATION **§1 (normalizers) / §4**. The `run` loop stops matching
`rumqttc::Event` directly and matches the normalized `BackendEvent`.

### 2.1 The two normalizers — `core/src/client/backend.rs` — ACTIVE (§1)
- `BackendEvent::from_v4(ev: rumqttc::Event) -> Option<BackendEvent>` — replaces
  the direct matches at `async_client.rs:132-149` (bootstrap) and `:194-260`
  (run). `Incoming(Publish(p))` → `Message { meta: RawMeta { .., v5: None } }`.
- `BackendEvent::from_v5(ev: rumqttc::v5::Event) -> Option<BackendEvent>` — uses
  `rumqttc::v5::Incoming` (= `Packet`, `v5/mod.rs:34`) and the crate-root
  `Outgoing`. `Incoming(Publish(p))` → `Message { meta: RawMeta { .., v5:
  p.properties.map(Mqtt5MetaWire::from) } }`.
- **Non-UTF-8 topic normalization (v5 only) — APPROVED policy.** v5
  `Publish.topic` is `Bytes` (`v5/mqttbytes/v5/publish.rs:10`) whereas v4 `topic`
  is `String`; the whole downstream pipeline (`RawMessageType`,
  `dispatch_incoming_message`, `ArcStr`) is `String`. DECISION: `from_v5`
  normalizes the topic to `String`/`ArcStr` by validating UTF-8 **once** at the
  normalizer boundary. On invalid bytes (a spec-violating broker) — **drop the
  message and `warn!`** (do NOT panic, do NOT silently swallow); `from_v5` returns
  `None`/`Progress` for that event so `run` keeps going. `RawMessageType` and the
  rest of the pipeline stay untouched (String throughout). This is the single UTF-8
  gate for v5 inbound topics.
- `classify_connack(session_present, reason)` helper → `Connected` vs `Rejected`
  (Success vs not), shared by both. **Belt-and-braces only:** in `rumqttc 0.25.1` a
  non-success CONNACK never reaches this helper — it arrives as a poll `Err`
  (`ConnectionError::ConnectionRefused(code)`, v4 `eventloop.rs:501-502`; v5
  `v5/eventloop.rs:432`), and `Ok(Incoming(ConnAck))` only carries `Success`. So
  `Rejected` is really produced in the poll-**error** arm (Step 2.2), and
  `classify_connack` defends against a hypothetical future where a non-success code
  ever shows up on the `Ok` path.

### 2.2 `BackendEventLoop::poll` + consume in `run`/`establish_connection` — `async_client.rs` — ACTIVE (§1/§8)
- `BackendEventLoop::poll(&mut self) -> Result<BackendEvent, BackendError>`:
  match arm calls `ev_loop.poll().await`, then `from_v4`/`from_v5`. **Decision (was
  "Result vs BackendEvent — pick one"): keep `Result`** — `run` at `:192-291`
  switches on `Ok/Err`, so a `Result<BackendEvent, BackendError>` keeps the backoff
  arm `:261-289` intact. **The rejection classification happens in the `Err`
  mapping, per-protocol, BEFORE boxing into the opaque `BackendError`
  (`error.rs:85`, a `Box<dyn Error>`):** match the poll `Err`; if it is
  `ConnectionError::ConnectionRefused(code)` (v4 `eventloop.rs:501-502` / v5
  `v5/eventloop.rs:432`), route it — either surface a `BackendEvent::Rejected { code }`
  (mapping via `ConnectReasonCode::from_v4`/`from_v5`), or keep the `Err` route and
  let `establish_connection` classify it via `ConnectionEstablishmentError::from_backend`
  /`from_backend_v5` (Step 1.2). Every other poll `Err` boxes into `PollError(BackendError)`
  as today. The reason code must NOT be allowed to disappear into the opaque
  `BackendError`.
- Rewrite `establish_connection` (`:127-162`) to consume `BackendEvent`:
  `Connected{session_present}` → `Established`; a `ConnectionRefused` poll error →
  `ConnectionEstablishmentError::BrokerRejected` via `from_backend`/`from_backend_v5`
  (this is where the real rejection is caught, since it is a poll `Err` not an
  `Ok(Incoming(ConnAck))`), and any surfaced `Rejected{code}` maps there too. **This
  is the bootstrap ConnAck match** and is a SEPARATE site from `run` (Deviation D1) —
  FOUNDATION's file table folds it into "establish_connection/run consume BackendEvent".
- Rewrite `run` (`:166-306`) to match `BackendEvent`:
  `Connected{session_present:false}` → resubscribe (`:203-208`) + state;
  `Connected{true}` → state only (`:213-224`); `Message` → dispatch (`:226-244`);
  `Disconnected{initiator}` → `break` with the mapped `DisconnectReason`
  (`:245-254`); `Progress` → reset counters (`:255-260`); `PollError` → backoff
  (`:261-289`). The resubscribe TRIGGER is unchanged — it still keys on the
  CONNACK `session_present` carried by `BackendEvent::Connected` (FOUNDATION §8b;
  no code decides resubscription from config — verified, `async_client.rs` has no
  `SessionPolicy` read in the loop).

### 2.3 Fill `Mqtt5Meta` + `RawMeta.v5` + `Mqtt5MetaWire` — `core/src/message_meta.rs` — ACTIVE (§4)
- Fill `Mqtt5Meta` (empty at `message_meta.rs:49-51`) with the 7 receive fields
  mapped from v5 `PublishProperties` (`publish.rs:126-134`, verified — see
  citation corrections): `user_properties`, `correlation_data`, `response_topic`,
  `content_type`, `subscription_identifiers`, `payload_format` (from
  `payload_format_indicator: Option<u8>`), `message_expiry` (from
  `message_expiry_interval: Option<u32>` → `Duration`). `topic_alias` intentionally
  NOT surfaced (FOUNDATION §4a). Keep `#[non_exhaustive]`.
- Add `PayloadFormat` enum (`Unspecified`/`Utf8`, `#[non_exhaustive]`) — shared
  with `PublishOptions` (Step 3); put it in `message_meta.rs` or a small shared
  module and re-export.
- `RawMeta` (`message_meta.rs:55-60`): add `v5: Option<Mqtt5MetaWire>`. **Drop
  `Copy`** from the derive (`:55`) — a `Vec`/`String`-bearing field forbids it;
  keep `Clone`. `RawMeta` is `pub(crate)`, so no public break (Deviation D3 for
  the internal fallout).
- New private `Mqtt5MetaWire` carrier + `impl From<rumqttc::v5::mqttbytes::v5::PublishProperties>
  for Mqtt5MetaWire`, and the `Mqtt5MetaWire -> Mqtt5Meta` promotion. Promotion
  runs where `MessageMeta` is built: `subscription_manager.rs:587-591`
  (`MessageMeta::new` in `handle_send`). **Add an ADDITIVE
  `MessageMeta::with_v5(qos, retain, dup, Option<Mqtt5Meta>)` (M7) — do NOT extend
  `MessageMeta::new`**, which is a documented public test-constructor
  (`message_meta.rs:8-10,29-41`); changing its signature is a public break. Have
  `handle_send` call `with_v5` passing `raw_meta.v5` (and `new` stays as the
  v5-`None` shorthand it already is).

### 2.4 RawMeta literal sites — ACTIVE (§4, mechanical)
- `async_client.rs:233-237` → now inside `from_v4`/`from_v5`; v4 sets `v5: None`,
  v5 sets `v5: p.properties.map(...)`.
- `subscription_manager.rs` test literals at `:853-857` (and any other `RawMeta {`
  literal) gain `v5: None`. **These tests break to compile** (Deviation D4).

### 2.5 v5 DISCONNECT reason code — `core/src/client/backend.rs` + `connection_state.rs` — ACTIVE (M4)
- `connection_state.rs:57-60` documents `DisconnectReason::BrokerDisconnected {}` as
  `#[non_exhaustive]` with "the v5 disconnect reason code arrives here additively in
  0.4." **Wire it ACTIVE in 0.4** — it rides the Step-2 normalizer already being
  written: `from_v5`'s `Incoming(Disconnect(d))` arm reads `d.reason_code` (upstream
  delivers `Incoming::Disconnect(Disconnect { reason_code, .. })`) and carries it on
  `DisconnectInitiator::Broker(Some(code))`; `from_v4`'s `Incoming(Disconnect)` arm
  has no code → `Broker(None)`. Map the wire code to a facade
  `DisconnectReasonCode` (v5-shaped, `#[non_exhaustive]`) and populate the
  `BrokerDisconnected {}` field. `run`'s disconnect arm (Step 2.2) threads the code
  from `DisconnectInitiator::Broker` into `DisconnectReason::BrokerDisconnected`.
- **unit** `backend.rs`: `from_v5` on `Incoming(Disconnect)` with a reason code
  populates `Broker(Some(code))`; `from_v4` yields `Broker(None)`.

### Step 2 tests
- **unit** `message_meta.rs`: `Mqtt5MetaWire::from(PublishProperties)` maps every
  field (incl. `payload_format_indicator` 0/1 → `PayloadFormat`,
  `message_expiry_interval` secs → `Duration`); `v5: None` yields
  `MessageMeta.v5 == None`.
- **unit** `backend.rs` (M1): `from_v5` on an `Incoming(Publish)` whose `topic`
  bytes are invalid UTF-8 drops the message (returns `None`/`Progress`, no
  `Message`) and emits a `warn!` — assert via a tracing capture layer; assert it
  does NOT panic.
- **unit** `backend.rs`: `from_v4`/`from_v5` classify a **successful** ConnAck
  (`session_present` true/false → `Connected`), Publish (topic/payload/meta),
  Disconnect (broker vs clean), and map everything else to `Progress`. Construct
  `rumqttc::v5::Event` values directly. **Do NOT** test an
  `Ok(Incoming(ConnAck))`-with-rejection path — it is impossible in `rumqttc 0.25.1`
  (rejection is a poll `Err`, see B2). `classify_connack` on a synthetic non-success
  code may still be unit-tested in isolation as the belt-and-braces guard.
- **unit** bootstrap REJECTION (ties to B2), on **BOTH** arms: a poll
  `Err(ConnectionError::ConnectionRefused(code))` maps to
  `ConnectionEstablishmentError::BrokerRejected { code }` — v4 via `from_backend`
  (`error.rs:195-205`), v5 via `from_backend_v5` (Step 1.2), with the reason code
  preserved (`ConnectReasonCode::from_v4`/`from_v5`), NOT flattened into an opaque
  `PollError(BackendError)`.
- **integration** (needs the dev broker, see "Broker access"): connect V5
  (`?protocol=5`), publish a message with user properties + content_type +
  correlation_data via `publish_with` (available after Step 3) and assert the
  subscriber sees them in `msg.meta.v5` — **round-trip test**. Gate behind the
  broker (ignored by default, same as any broker-touching test).

---

## Step 3 — Publish path: `PublishOptions` + generated `publish_with` + `PublishReceipt` + `#[non_exhaustive]` receive structs

Implements FOUNDATION **§2 / §3 / §5 / §10**. Contains **the one deliberate
breaking change** — sequence its core+macros+examples+README parts as one atomic
step (3.6).

### 3.1 `PublishOptions` + builder + `PublishPropsWire` — `core/src/client/publish_options.rs` (new) — ACTIVE + RESERVED (§2)
- `#[derive(Clone, Debug, Default)] pub struct PublishOptions` with **private**
  fields (non-constructible off-crate ⇒ every field additive; FOUNDATION §2a):
  `qos`, `retain`, `message_expiry`, `user_properties`, `content_type`,
  `payload_format`, `response_topic` (RPC hook), `correlation_data` (RPC hook),
  and `topic_alias` (**RESERVED** field).
- `PublishOptionsBuilder` with setters — **ACTIVE**: `qos`, `retain`,
  `message_expiry`, `user_property`, `content_type`, `payload_format`,
  `response_topic`, `correlation_data`. **RESERVED (setter withheld):**
  `topic_alias`.
- Private `PublishPropsWire` mirror with `into_v5() -> rumqttc::v5::mqttbytes::v5::PublishProperties`
  and `has_v5_fields() -> bool` (drives the capability check). V4 arm reads only
  `qos`/`retain`.
- Add `pub(crate) mod publish_options;` to `client.rs`; re-export `PublishOptions`,
  `PublishOptionsBuilder`, `PayloadFormat` from `client.rs` and `lib.rs:139-148`.

### 3.2 `PublishReceipt` / `PublishOutcome` / `PubReasonCode` — `core/src/client/receipt.rs` (new) — ACTIVE + RESERVED (§5)
- `#[must_use = "..."] pub struct PublishReceipt { inner: ReceiptInner }`.
- `enum ReceiptInner { Immediate(PublishOutcome), #[allow(dead_code)] Tracked(/* oneshot */) }`
  — `Immediate` ACTIVE; `Tracked` **RESERVED**.
- `impl std::future::IntoFuture for PublishReceipt` with
  `Output = Result<PublishOutcome, MqttClientError>` and
  `type IntoFuture = PublishReceiptFuture`. **Pin an owned opaque
  `PublishReceiptFuture` (private innards) NOW** (M3 — FOUNDATION §5/§5c
  correction): `IntoFuture::IntoFuture` is a *nameable* public associated type, so
  shipping `type IntoFuture = std::future::Ready<..>` would make Track B's switch to
  a oneshot-awaiting future a semver break. Define
  `pub struct PublishReceiptFuture { /* private */ }` + `impl Future` here; the
  `Immediate` arm resolves now (its innards can be a `Ready` today, invisibly). No
  open "Ready vs small enum future — pick one" choice remains: the *public* type is
  `PublishReceiptFuture`; the *innards* are free to change.
- `#[non_exhaustive] pub struct PublishOutcome { pub reason: PubReasonCode, pub v5: Option<Mqtt5AckMeta> }`
  — always `{ Success, None }` in 0.4.
- `#[non_exhaustive] pub enum PubReasonCode { Success, .. }` — only `Success` ever
  produced in 0.4; the other 7 variants **RESERVED**.
- `Mqtt5AckMeta` — **RESERVED** stub type (defined, never produced).
- Re-export `PublishReceipt`, `PublishReceiptFuture`, `PublishOutcome`,
  `PubReasonCode` from `lib.rs` (`PublishReceiptFuture` is public — it is the
  nameable `IntoFuture` associated type, M3).

### 3.3 Thread through `MqttPublisher` — `core/src/client/publisher.rs` — ACTIVE (§2/§3/§5) — **BREAKING**
- Field `client: AsyncClient` → `BackendClient` (done in Step 1.4).
- `publish`/`publish_retain`/`publish_normal` (`:68`, `:73`, `:81`) return type
  → `Result<PublishReceipt, MqttClientError>`. Add
  `publish_with(&self, data: &T, opts: PublishOptions) -> Result<PublishReceipt, _>`.
- `publish_with_retain_override` (`:89-107`) → build `PublishPropsWire` from
  `opts` (or the publisher's qos/retain defaults), call
  `self.client.publish_raw(...)`, wrap the enqueue `Ok(())` into
  `PublishReceipt::immediate(PublishOutcome { reason: Success, v5: None })`.
- `clear_retained` (`:113-123`) **stays `Result<(), MqttClientError>`**
  (FOUNDATION §3c) — call `publish_raw` and discard the receipt.

### 3.4 `#[non_exhaustive]` + `::new()` on receive structs — `core/src/client/subscriber.rs` — ACTIVE (§10)
- Add `#[non_exhaustive]` to `IncomingMessage<T>` (`:19-27`) and `DecodeFailure<E>`
  (`:32-40`).
- Add `IncomingMessage::new(topic, meta, payload)` and
  `DecodeFailure::new(topic, meta, error)` (mirroring `MessageMeta::new`) so
  downstream tests can still construct them (a struct literal is now unavailable
  off-crate). This rides the Step-3 major break (near-free now, hard break later).

### 3.5 Capability check in `publish_raw` — `core/src/client/backend.rs` — ACTIVE (§7)
- In `BackendClient::publish_raw`, before enqueue: if `self` is `V4` and
  `props.has_v5_fields()`, return `CapabilityError::RequiresV5 { feature: "publish
  property: <name>" }`. **Never silently drop.** On `V5` it never fires. Same
  predicate for `$share`/v5 knobs in `subscribe_raw` (they're all withheld setters
  in 0.4, so unreachable, but the branch exists).

### 3.6 The macro break + downstream — ATOMIC (§3) — **BREAKING**
Land these **together** so the tree is red only within one change set:
- **`macros/src/codegen.rs`** `generate_publisher_methods` (`:305-316`): generated
  free `publish<F>` return type → `Result<PublishReceipt, MqttClientError>`; add a
  generated free `publish_with<F>(client, ..params.., data, opts: PublishOptions)`
  delegating to `MqttPublisher::publish_with`. Reuse
  `get_publisher_method_params` (`:589-600`) verbatim. Reserved-field set
  (`analysis.rs:13` `["payload","topic","meta"]`) is **untouched** — options are a
  method param, not a struct field.
- **`macros/src/codegen_typed_client.rs`** `generate_all_publisher_methods`
  (`:137-145`): wrapper `publish` return type → receipt; add wrapper
  `publish_with(&self, ..params.., data, opts)` delegating to the free
  `#struct_name::publish_with`.
- **`core`** re-exports (`lib.rs`): `PublishReceipt`, `PublishReceiptFuture`,
  `PublishOptions`, `PublishOutcome`, `PubReasonCode`, `PayloadFormat`,
  `SubscribeOptions` (Step 4), `CapabilityError`. Add to `client.rs` re-export block
  (`:22-37`) and `lib.rs` (`:139-148`, `:177`).
- **`examples/`** (see "Breaking-change migration" for the file list): every
  `.publish(...).await?;` still compiles (the `?` discards the receipt) but emits
  an `unused_must_use` **warning** (FOUNDATION §3c caveat 1). Because examples are
  built in CI, silence each with `let _ = ...publish(..).await?;` OR add a genuine
  outcome check. Any `let () = ...publish(..).await?;` binding (none found, but
  grep) is a hard error and must change.
- **`README.md`** + **`src/lib.rs`** doctests: the README is compiled as a
  doctest via `src/lib.rs:3 #![doc = include_str!("../README.md")]`. Update **only
  the 2 `.publish(...)` occurrences inside compiled `rust,no_run` fences
  (`README.md:118` and `:291`)** and the `lib.rs` doc example (`core/src/lib.rs:53`
  `publisher.publish(&data).await?;`) to the receipt-aware form. **Do NOT touch the
  `.publish(...)` in the raw rumqttc-comparison snippets at `README.md:27` and
  `:321` — those are `rust,ignore` fences showing the *rumqttc* API, not ours, and
  must not be receipt-ized.**
- **`CHANGELOG.md`**: fill the empty `## [Unreleased]` (`:8`) with the BREAKING
  publish-return change + the v5 feature (see migration section).

### Step 3 tests
- **unit** `publish_options.rs`: builder sets each field; `PublishPropsWire::into_v5`
  maps every ACTIVE field to the right v5 `PublishProperties` slot;
  `has_v5_fields()` true iff any v5 field set; `topic_alias` has no setter
  (compile-time — assert by its absence in a doc/trybuild note, optional).
- **unit** false-positive guard (M6b): `publish_with` on a **V4** connection with
  ONLY `qos`/`retain` set must NOT trip `has_v5_fields()` and must NOT return a
  `CapabilityError` — `qos`/`retain` are packet-header fields, not v5 props. Assert
  `has_v5_fields()` is `false` for a qos/retain-only `PublishOptions`, and that
  `publish_raw` on a `V4` backend succeeds for it.
- **unit** `receipt.rs`: `PublishReceipt::immediate(..).await == Ok(PublishOutcome
  { reason: Success, v5: None })`; dropping the receipt is a no-op (enqueue already
  happened); `#[must_use]` present.
- **unit** `error.rs`/`backend.rs`: `publish_raw` on a `V4` backend with a v5 prop
  set returns `CapabilityError::RequiresV5` (construct a `V4` `BackendClient`
  against a never-polled loop, as the `subscription_manager` tests already do at
  `:745`).
- **integration** (broker): v5 user-property round-trip via `publish_with` (shared
  with Step 2 integration).
- **Existing tests/examples that break:** all example `publish` call sites (warning),
  README/lib doctests (must edit), any macro expansion snapshot test that pins the
  `publish` signature (grep `macros/` tests — the `codegen_typed_client` tests at
  `:199-255` only check the struct/names, not `publish`, so likely safe).

---

## Step 4 — Subscribe path: `SubscribeOptions` slot + reserved grant variants

Implements FOUNDATION **§6 / §9**. Almost entirely RESERVED — the only ACTIVE
behavior is `qos` (already shipped) flowing through the new type.

### 4.1 `SubscribeOptions` + `RetainHandling` — `core/src/client/subscribe_options.rs` (new) — ACTIVE(`qos`) + RESERVED (§6)
- `#[derive(Clone, Debug, Default)] pub struct SubscribeOptions` with private
  fields: `qos` (**ACTIVE**), and **RESERVED** `no_local`, `retain_as_published`,
  `retain_handling`, `subscription_id`, `share_group`, `user_properties`.
- `#[non_exhaustive] pub enum RetainHandling { OnEverySubscribe, OnNewSubscribe,
  Never }` (maps 1:1 to `rumqttc::v5::RetainForwardRule`, `subscribe.rs:183`) —
  RESERVED.
- **Thread it in by augmenting the existing `SubscriptionConfig`**
  (`subscription_manager.rs:77-103`), which already carries `qos` and is
  `#[non_exhaustive]`. Do NOT invent a parallel path — add a
  `SubscribeOptions`-shaped set of fields to `SubscriptionConfig` (or embed a
  `SubscribeOptions`), and have `handle_subscribe`/`handle_resubscribe_all` pass it
  to `BackendClient::subscribe_raw`. The V5 arm builds a full `Filter` from it even
  though only `qos` is non-default in 0.4 (FOUNDATION §6c falsifiable check).
- Builder setters on `SubscriptionBuilder` (`subscription_builder.rs:99-126`):
  **ACTIVE** `with_qos` already exists (`:100`). The v5 knob setters are
  **WITHHELD** (fields present, no builder method) until the merge/conflict rules
  are written. The generated `subscription()` builder
  (`codegen_typed_client.rs:191-194`) is untouched — new setters are additive later.
- Re-export `SubscribeOptions`, `RetainHandling` from `lib.rs` (types present for
  forward-proofing even though setters are withheld).

### 4.2 Reserved grant types — `core/src/routing/grant.rs` (new) — RESERVED (§9)
- `#[non_exhaustive] pub struct SubscriptionGrant { pub qos: QoS, pub requested: QoS }`.
- `#[non_exhaustive] pub struct SubscriptionLoss { pub reason: SubReasonCode }`.
- `#[non_exhaustive] pub enum SubReasonCode { UnspecifiedError, .. }` (wire source
  `v5/mqttbytes/v5/suback.rs:82 SubscribeReasonCode`; v4 `0x80` → `UnspecifiedError`).
- Add `pub mod grant;` to `routing/mod.rs`; re-export the three types (they are
  named in the reserved `ReceiveEvent` variants, so must be public). **Never
  constructed in 0.4.**

### 4.3 Reserved `ReceiveEvent` variants — `core/src/routing/subscriber.rs` — RESERVED (§9)
- Add to the `#[non_exhaustive]` enum (`:53-73`):
  `SubscriptionGranted(SubscriptionGrant)` and `SubscriptionLost(SubscriptionLoss)`.
  **No new generic parameter** on `ReceiveEvent<M, E>` — that would be the semver
  break (FOUNDATION §9b). Never constructed in 0.4. Existing consumers already
  need a wildcard arm (documented `:26-42`), so this is invisible.
- `MqttSubscriber::receive` (`client/subscriber.rs:82-141`) gains wildcard-safe
  handling: the two new variants fall through / are ignored in 0.4 (they never
  arrive). No signature change; `subscribe()` return type unchanged
  (`codegen_typed_client.rs:179-189`).

### Step 4 tests
- **unit** `subscribe_options.rs`: `SubscribeOptions` default has `qos` set,
  everything else `None`/empty; `RetainHandling` maps 1:1 to `RetainForwardRule`
  (a `From`/`match` helper, tested even though unused).
- **unit** `grant.rs`: `SubReasonCode` mapping from `SubscribeReasonCode` (v5) and
  from the v4 `0x80` sentinel — the mapping fn exists and is tested even though not
  wired.
- **compile-only**: the reserved `ReceiveEvent` variants exist and a `match` with
  a wildcard still compiles (existing tests at `subscription_manager.rs:980-1022`
  already `match subscriber.recv()` with a wildcard — they must still pass,
  confirming no arm is newly required).
- **no integration** on this path in 0.4 (nothing is constructed).

---

## Step 5 — §3a + §2c-minimal: non-addressable SubAck reason-code surfacing

Implements PLAN_0.4 **§3a / §2c-minimal**. Connection-level (NOT per-subscriber)
surfacing of SubAck reason codes on both the initial subscribe and the reconnect
path. This is the one behavioral 0.4 deliverable that is neither a reserved slot
nor a config converter.

> **Design note — DECIDED (D6, was an open question):** the 0.4 surface is an
> **internal** `BackendEvent::SubAckObserved { codes: Vec<SubReasonCode> }` plus a
> `tracing::warn!` at the `run`-loop consumer when any code is a failure or a
> downgrade below the requested QoS. **NO new public type ships in 0.4.** Upstream
> v5 delivers `Incoming(SubAck { pkid, return_codes, properties })` on the event
> queue (`v5/state.rs` pushes it; `SubscribeReasonCode` at `suback.rs:82`); v4
> `SubAck` codes are on `Incoming(Packet::SubAck)` too, but today's `run` loop drops
> both into the `_ => Progress` arm. Rationale (recorded): (1) `ConnectionState` is
> a coalescing last-write-wins **state** primitive while a SubAck is an **edge**
> event — the wrong home; (2) any public notice would be redundant once Track B
> ships addressable `SubscriptionGranted`/`SubscriptionLost`; (3) the SubAck data
> lacks the filters (§3a non-correlatability), so it is not programmatically
> actionable — an honest `warn!` with the codes reflects that limit; (4) keeping it
> an internal `BackendEvent` leaves `from_v4`/`from_v5` **pure and unit-testable**
> (assert via a tracing capture layer in the integration test). This is what makes
> the Step-5 unit test possible.

### 5.1 Observe SubAck in the normalizer — `core/src/client/backend.rs` — ACTIVE (§3a)
- `from_v5`: add an `Incoming(SubAck(s))` arm producing the internal
  `BackendEvent::SubAckObserved { codes: Vec<SubReasonCode> }` (D6 — committed, no
  hedge). `from_v4`: same for `Incoming(Packet::SubAck)`. Map wire codes →
  `SubReasonCode` (Step 4.2 helper). The normalizers stay **pure** — they only
  construct the event, they do NOT log — which keeps them unit-testable.
- The `run`-loop consumer of `SubAckObserved` emits `tracing::warn!` when any code
  is a failure or a downgrade below the requested QoS. `SubAckObserved` is an
  **ACTIVE internal** `BackendEvent` variant; it does NOT touch `ReceiveEvent` (that
  stays reserved) and adds **no public type** in 0.4. This satisfies §2c-minimal's
  "stop silently continuing."

### 5.2 Stop silently swallowing resubscribe result — `core/src/routing/subscription_manager.rs` + `async_client.rs` — ACTIVE (§2c)
- Today `handle_resubscribe_all` (`:489-521`) collects `failed_topics` then
  **discards** them into a bare `ResubscribeFailed` (`:512-516`), and `run` does
  `.inspect_err(error!)` and continues (`async_client.rs:203-208` — **corrected
  citation**, PLAN_0.4 §2c says `:153-158`). §2c-minimal: surface the actual
  rejected/downgraded filters at connection level (warn with the topic list, or a
  `ConnectionState`-adjacent notice). The `enqueued != accepted` truth is now
  observable via 5.1 (the SUBACK), so the resubscribe path's job is only to *not
  hide* the outcome.
- **Do NOT** build the addressable per-subscriber `SubscriptionLost` delivery — that
  needs the `get_topics_for_resubscribe()` subscriber-id reverse mapping
  (`mqtt-topic-engine`, engine version bump) and is Track B (PLAN_0.4 §2c
  "Deferred").

### Step 5 tests
- **unit** `backend.rs`: `from_v5`/`from_v4` on a `SubAck` with a `0x80`/downgrade
  code produces `BackendEvent::SubAckObserved { codes }` with the wire codes mapped
  to `SubReasonCode` (normalizer stays pure — no logging asserted here).
- **unit** consumer: feeding a `SubAckObserved` with a failure/downgrade code into
  the `run`-loop consumer emits the `tracing::warn!` — assert via a tracing capture
  layer; a clean all-`Success` SubAck does NOT warn.
- **integration** (broker): subscribe to a filter the broker will reject or
  downgrade (e.g. an ACL-denied topic on EMQX, or a QoS-2 request the broker caps)
  and assert the connection-level surfacing fires — on **both** the initial
  `subscribe()` and after a forced session-less reconnect (drop+reconnect). Same
  `Incoming(SubAck)` path for both (PLAN_0.4 §3a).

---

## Step 6 — Ship 0.4 (Track A)

See "Definition of done" below.

---

## Broker access (how tests/examples reach a broker)

- Dev broker: **EMQX** via `dev/docker-compose.yml` (ports 1883 MQTT, 8883 MQTTS,
  8083 WS, 8084 WSS; dashboard admin/public). Start with `cd dev && docker compose
  up -d`. TLS certs under `dev/certs` (gitignored).
- Examples resolve the URL via `examples/shared/config.rs::broker_url()` →
  `MQTT_BROKER` env (fallback `mqtt://localhost:1883`); `.env`/`.env.local` under
  `examples/`. Client IDs randomized (`get_client_id`).
- Existing integration tests (`tests/serializer_macro_integration.rs`,
  `tests/serializers_integration.rs`) are serializer round-trips and do **not**
  touch a broker; there is currently **no broker-connecting integration test**. The
  v5 connect / user-property / SubAck tests are NEW and should be
  `#[ignore]`-by-default (or `#[cfg]`/env-gated on `MQTT_BROKER`) so `cargo test`
  stays green without Docker, matching the examples' env convention. Place them in
  `tests/` (workspace integration) or `core/tests/` (new dir).

---

## Breaking-change migration (publish return type)

The only source-breaking change. `publish*` returns `Result<PublishReceipt, _>`;
`?` still discards it, but `#[must_use]` warns and any `let () = …publish…` breaks.

**Examples that call `.publish*` (from `Glob examples/**` + grep) — numbered,
shipped set (must build clean in CI):**
`examples/000_hello_world.rs`, `001_ping_pong.rs`, `002_configuration.rs`,
`003_hello_world_lwt.rs`, `004_hello_world_tls.rs`
(`:135` `.publish("rust", "rustacean", &hello_message)`;
`required-features = ["tls-rustls"]`, a registered CI target),
`005_hello_world_serializers.rs`,
`006_retain_and_clear.rs`, `007_custom_patterns.rs`, `009_message_metadata.rs`,
`100_all_serializers_demo.rs`, `modular_example/runner.rs` (used by
`008_modular_example.rs`), and `examples/README.md` (doc).
**CI runs `cargo clippy --all-targets --all-features -- -D warnings`** (DoD-3), so a
discarded `#[must_use]` `PublishReceipt` is a **hard CI failure**, not a warning —
every shipped call site above (incl. `004`'s `tls-rustls`-gated `.publish`) must
`let _ = …` or consume the receipt.
**Internal (non-CI) examples** also calling publish (update opportunistically,
they live under `examples/internal/`): `main_example.rs`,
`011_multy_sensor_system.rs`, `structured_macro.rs`, `advanced_config.rs`,
`test_publisher_with_pattern.rs`, `101_multi_serializer_manual.rs`,
`prepare_for_macro_publisher.rs`, `prepare_for_macro.rs`, `basic_usage.rs`,
`advanced_example.rs`, `010_hello_universum.rs`, `typed_client_demo.rs`, and
`modular_example/topics.rs`.

**README / doctests:** of the `.publish` occurrences in `README.md` (compiled via
`src/lib.rs:3`), only **2 are in compiled `rust,no_run` fences** (`:118`, `:291`)
and get receipt-ized; the ones at `:27` and `:321` are raw **rumqttc**-comparison
snippets in `rust,ignore` fences and are left untouched. Plus the
`core/src/lib.rs:53` quick-start doc example.

**CHANGELOG (`## [Unreleased]`):** add a `### Added` (MQTT 5 on upstream v5:
`protocol=5`, user properties, session expiry / `ResumeFor`, correlation
data/response topic, `publish_with`/`PublishOptions`, connection-level SubAck
reason surfacing, **v5 broker-disconnect reason code on
`DisconnectReason::BrokerDisconnected` (M4)**) and a `### Changed — BREAKING`
(publish return `Result<()>` → `Result<PublishReceipt>`; `clear_retained` unchanged;
`IncomingMessage`/`DecodeFailure` now `#[non_exhaustive]`; the `protocol=5` config
error is gone; **`ResumeFor` on a v4 connection now errors as
`MqttClientError::Capability(CapabilityError::RequiresV5)` instead of
`ConfigurationValue` (M7) — observable to anyone matching that error**). Follow the
0.3 migration-table style (`CHANGELOG.md:11-40`).

---

## Reserve-only checklist (present, NOT wired in 0.4)

| Reserved item | File | Point | Posture |
|---|---|---|---|
| `BackendClient::Tracked` (3rd arm) | `client/backend.rs` | §1 | not added as a variant in 0.4 (comment placeholder) OR added `#[allow(dead_code)]`, never matched |
| `BackendEvent::AckNotice(AckNotice)` | `client/backend.rs` | §1 | variant defined, `#[allow(dead_code)]`, never constructed |
| `AckNotice` type | `client/backend.rs` | §1 | stub, never constructed |
| `ReceiptInner::Tracked` | `client/receipt.rs` | §5 | `#[allow(dead_code)]`, never constructed |
| `PubReasonCode::{7 non-Success}` | `client/receipt.rs` | §5 | defined, only `Success` produced |
| `Mqtt5AckMeta` | `client/receipt.rs` | §5 | stub, `PublishOutcome.v5` always `None` |
| `PublishOptions.topic_alias` field | `client/publish_options.rs` | §2 | field present, **builder setter withheld** |
| `SubscribeOptions` v5 knobs (`no_local`, `retain_as_published`, `retain_handling`, `subscription_id`, `share_group`, `user_properties`) | `client/subscribe_options.rs` | §6 | fields present, **builder setters withheld** |
| `RetainHandling` enum | `client/subscribe_options.rs` | §6 | defined, mapping helper only |
| `SubscriptionGrant` / `SubscriptionLoss` | `routing/grant.rs` | §9 | defined + re-exported, never constructed |
| `SubReasonCode` | `routing/grant.rs` | §9 | defined; used only by the Step-5 connection-level log mapping (not per-subscriber) |
| `ReceiveEvent::{SubscriptionGranted,SubscriptionLost}` | `routing/subscriber.rs` | §9 | variants defined, never constructed |
| `CapabilityError::UnsupportedByBackend` | `client/error.rs` | §7 | defined, never returned (fork/mqtt5 path) |
| RPC hooks `response_topic`/`correlation_data` on send | `client/publish_options.rs` | §2/§3 | **ACTIVE** as builder methods, but no RPC layer consumes them in 0.4 |

> `BackendOptions::V5` is **NOT** reserve-only — its tweak loop RUNS in
> `to_backend_v5` (M5, ACTIVE, symmetric to the v4 loop `:458-462`). It is listed
> here only to flag that DoD-9's "grep confirms none constructed" must exclude it.

---

## Definition of done / ship checklist (0.4 Track A)

1. `cargo build`/`cargo test` green across the workspace with **no** Docker (broker
   tests `#[ignore]`/env-gated).
2. `cargo +nightly fmt --check` clean (pre-commit hook is fail-fast).
3. `cargo clippy --all-targets --all-features` clean, incl. no `unused_must_use`
   in shipped examples.
4. V5 connect works against the dev broker (`?protocol=5`): CONNACK, publish,
   subscribe, resubscribe-on-reconnect.
5. v5 user-property / correlation-data / content-type **round-trip** integration
   test passes against EMQX.
6. Connection-level SubAck reason surfacing fires on initial subscribe AND on
   reconnect-resubscribe (Step 5 integration).
7. All shipped examples + README + `core/src/lib.rs` doctest updated for the
   receipt return; `cargo test --doc` green.
8. CHANGELOG `[Unreleased]` filled (BREAKING publish return + v5 feature); version
   bumped to 0.4.0 in the workspace `Cargo.toml`s.
9. Reserve-only checklist verified: every reserved item compiles, is unreachable,
   and (where it must be named publicly) is re-exported. `grep` confirms none of
   the Track-B variants are constructed. **Exclude the ACTIVE `BackendOptions::V5`
   arm from this grep (M5)** — it IS constructed/matched by the `to_backend_v5`
   tweak loop, so a naive "none constructed" check would false-fail on it.
10. `mqtt-topic-engine` gets ONLY the additive v5 QoS converters — **no engine
    version bump forced by Track A** (the §2c reverse-mapping that would bump it is
    Track B). Confirm the engine's public API is otherwise unchanged.
11. Public surface leaks no `rumqttc`/`rumqttc::v5` type (the locked backend-neutral
    constraint) — audit the new re-exports.

---

## Open risks the implementer must watch

- **RawMeta drops `Copy`** (§4): adding `v5: Option<Mqtt5MetaWire>` forbids `Copy`
  (`message_meta.rs:55`). `pub(crate)`, so no public break, but every
  `Copy`-reliant internal use and the test literals (`subscription_manager.rs:853`)
  must be fixed. Compile will find them.
- **Non-UTF-8 v5 topic** (M1): v5 `Publish.topic` is `Bytes`
  (`v5/mqttbytes/v5/publish.rs:10`); the pipeline is `String`/`ArcStr` throughout.
  `from_v5` validates UTF-8 once and **drops + `warn!`** on invalid bytes (never
  panics, never silently swallows). Watch that no other v5 code path constructs a
  topic `String` from those bytes unchecked (there is only the one normalizer
  boundary — keep it that way).
- **`#[must_use]` on `PublishReceipt`** (§3/§5): every existing `publish().await?;`
  compiles but WARNS. Shipped examples/CI must silence or consume — do it in the
  atomic Step 3.6, not later, or CI goes yellow/red.
- **Broker delivers PUBLISH before SUBACK** (§9 consumer caveat): per spec,
  matching messages may arrive before the SUBACK. Any Step-5 surfacing must not
  assume SubAck precedes the first message. (Moot for the reserved
  `SubscriptionGranted` since it isn't produced, but relevant to the Step-5
  connection-level log ordering.)
- **subscribe-pkid non-correlatability** (PLAN_0.4 §3a): SubAck carries pkid +
  codes but not the filters, and the v5 subscribe pkid shares the publish pkid
  counter (`v5/state.rs`) — so Step 5 is **connection-level only**. Do not attempt
  to map a SubAck back to a specific subscriber in 0.4; that is Track B.
- **Bootstrap ConnAck is a second match site** (Deviation D1): `establish_connection`
  (`async_client.rs:132-149`) matches ConnAck independently of `run`. Both must go
  through normalization or the v5 bootstrap will silently fall through.
- **v5 `Filter` vs `subscribe_with_properties`** (§6 impl note): the V5
  `subscribe_raw` arm MUST use `subscribe_many` with a hand-built `Filter`
  (`v5/client.rs:341`, `subscribe.rs:102`), because `subscribe_with_properties`
  builds `Filter::new(topic, qos)` internally and cannot carry the per-filter knobs
  the reserved fields will need. Wire it that way in 0.4 even though only `qos` is
  set, so turning a knob on later is a pure additive branch.
- **v5 `MqttOptions` getters for tests** (Step 1 test): confirm v5 `MqttOptions`
  exposes `clean_start`/`session_expiry_interval` getters (it does in 0.25.1) or
  assert via the `unstable-backend-api` tweak, else the converter unit tests can't
  observe the result.
- **`IntoFuture` ergonomics** (§5): `PublishReceipt: IntoFuture` means
  `publish(..).await` works, but `publish(..).await?` yields `PublishOutcome`, not
  the old `()`. Any code destructuring the old `Ok(())` breaks (intended, one-time).

---

## Citation corrections vs FOUNDATION / PLAN_0.4 (verified against the current tree)

| Cited as | Actual (today) | Where |
|---|---|---|
| resubscribe consumed at `async_client.rs:153-158` | resubscribe + `.inspect_err(error!)` is `async_client.rs:203-208`; `:151-159` is bootstrap-notification handling in `establish_connection` | PLAN_0.4 §2c (it flags "re-verify") |
| v5 `PublishProperties` at `publish.rs:125-135` | struct at `publish.rs:126`, fields `:127-134` (`payload_format_indicator:127`, `message_expiry_interval:128`, `topic_alias:129`, `response_topic:130`, `correlation_data:131`, `user_properties:132`, `subscription_identifiers:133`, `content_type:134`) | FOUNDATION §1a/§2b/§4a |
| v5 puback reason at `puback.rs:5-16` | `PubAckReason` enum at `puback.rs:6`; `PubAck` struct at `:20` | FOUNDATION §5 |
| v5 `Filter` at `subscribe.rs:101-108` | struct at `subscribe.rs:102-108` (`path:103`,`qos:104`,`nolocal:105`,`preserve_retain:106`,`retain_forward_rule:107`); `RetainForwardRule` at `:183`; `SubscribeProperties` at `:196` (`id:197`) | FOUNDATION §6a |
| v5 suback at `suback.rs:5-10,81-94` | `SubAck` struct at `:6`; `SubscribeReasonCode` enum at `:82` | FOUNDATION §9b, §3a |
| v5 connack at `connack.rs:36-41,6-33` | `ConnectReturnCode` enum at `:7`; `ConnAck` at `:37` (`session_present:38`,`code:39`) | FOUNDATION §1a |
| v5 subscribe at `v5/client.rs:268-279` | `subscribe_with_properties:268`, `subscribe:277`, `subscribe_many:341` | FOUNDATION §1a/§6 |
| v5 publish at `v5/client.rs:97-125,222-249` | `publish_with_properties:97`, `publish:113`, `publish_bytes_with_properties:222`, `publish_bytes:237` | FOUNDATION §1a/§5 |

All other FOUNDATION `file:line` citations were opened and **confirmed exact**
(async_client.rs:31/78-82/132-149/166-306/194-225/233-237/261-289;
publisher.rs:14/68/73/81/113; message_meta.rs:25/34-41/49-51/55-60;
error.rs:16-63/96-118/208-249; connection_options.rs:42-73/397-465/420-427/430/585-589;
subscription_manager.rs:173/442-448/489-521/497-500;
routing/subscriber.rs:53; client/subscriber.rs:19-40;
codegen.rs:308-316/589-600; codegen_typed_client.rs:139-145/179-189/191-194;
analysis.rs:13; qos.rs:49-56/91-100; connection.rs:16; client.rs:36; lib.rs:146/153;
`v5/mod.rs:34 pub type Incoming = Packet`; `v5/eventloop.rs:89-92 Event{Incoming,Outgoing}`).

## Deviations from FOUNDATION assumptions (flag for the user)

- **D1 — Bootstrap ConnAck is a separate match.** FOUNDATION §1a shows the
  normalizers replacing the two `run()` matches; it does not separately call out
  that `establish_connection` (`async_client.rs:132-149`) ALSO matches ConnAck
  directly and returns `Established { event_loop: EventLoop }`. Not a contradiction
  (the file table's "establish_connection/run consume BackendEvent" covers it), but
  it is a distinct sub-task and a real risk if missed. **Folded into Step 2.2.**
- **D2 — Four field-swap sites, not two.** FOUNDATION's file table names
  `async_client.rs`, `publisher.rs`, `connection.rs`; the `SubscriptionManagerActor`
  `client: AsyncClient` field (`subscription_manager.rs:173`) and its
  `spawn`/`AsyncClient` test constructors (`:189`, `:745`, `:776`) are equally part
  of the atomic swap. **Made explicit in Step 1.4.**
- **D3 — Internal `Copy` fallout.** FOUNDATION §4a notes `RawMeta` drops `Copy`;
  in the current tree the only `Copy`-observable uses are the derive itself and
  by-value moves through channels (no `let x = *raw` copies found), so the fallout
  is just the derive change + literal-site edits. Low risk, but confirms §4a.
- **D4 — Test literals break.** `subscription_manager.rs` unit tests construct
  `RawMeta { .. }` literals (`:853-857`) and `AsyncClient::new(MqttOptions..)`
  directly (`:745`, `:776`). Adding `v5` and swapping to `BackendClient` breaks
  these to *compile*; they must be updated (`v5: None`, `BackendClient::V4(..)`).
  FOUNDATION does not mention the test-file impact.
- **D5 — v5 transport builder.** `backend_transport()` (`connection_options.rs:467`)
  returns `rumqttc::Transport` (crate-root). v5 `MqttOptions::set_transport` takes
  the same crate-root `Transport` (transport is shared, not v5-namespaced — confirm
  when wiring `to_backend_v5`), so `backend_transport()` is reusable as-is. If a
  future rumqttc splits transport per-protocol this would need a v5 variant;
  today it does not. Low risk; verify at implementation.
- **D6 — Step 5 delivery mechanism — DECIDED (was unspecified).** PLAN_0.4 §3a
  mandates *connection-level* SubAck surfacing but neither FOUNDATION nor PLAN_0.4
  pinned the mechanism. **Resolved:** an **internal**
  `BackendEvent::SubAckObserved { codes: Vec<SubReasonCode> }` (ACTIVE) + a
  `tracing::warn!` at the `run`-loop consumer on any failure/downgrade. **No new
  public type in 0.4.** Rationale: `ConnectionState` is a coalescing last-write-wins
  *state* primitive whereas a SubAck is an *edge* event; any public notice would be
  redundant once Track B ships addressable `SubscriptionGranted`/`SubscriptionLost`;
  the SubAck data lacks filters (§3a non-correlatability) so it is not
  programmatically actionable — an honest `warn!` reflects that; and the internal
  event keeps `from_v4`/`from_v5` pure and unit-testable (assert via a tracing
  capture layer). See Step 5.1 and the Step 5 design note.
