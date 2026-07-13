# Design Draft: Pluggable MQTT Backend (compile-time)

Status: **DRAFT / discussion** — not committed to a release. Supersedes the
backend-swap notes scattered in `PLAN_0.4.md`.

## Goal

Make the underlying MQTT stack pluggable behind a trait, selected at
**compile time** via Cargo features (exactly one backend per build — never a
runtime choice). Today the library is built on `rumqttc`; its gaps (chiefly
ack correlation) block future features. Targets:

- `backend-rumqttc` — current stack (MQTT v3.1.1 + v5), default.
- `backend-mqtt5` — full-featured v5 stack with outbound-ack correlation.
- (far future) a `no_std` backend — separate effort, see §7.

**Maintainer decisions locked (2026-07-12):**

1. The trait **absorbs the protocol** — `MqttBackend` takes no protocol
   parameter; each impl knows its own protocol(s) and reports via `protocol()`.
2. One backend per build is **permanent** — monomorphic `type ActiveBackend`,
   NOT a generic `MqttClient<B>`. Public generic surface stays `<F>` (serializer).
3. A real `backend-mqtt5` impl **is** planned next cycle — this is not merely
   forward-proofing. Therefore the mqtt5 event-loop adapter (§6, hard problem
   #1) must be prototyped BEFORE the trait shape is frozen.

## 1. Current coupling (the seam already exists)

`core/src/client/protocol.rs` is already a deliberate backend facade built for
the v4/v5 split. It is a **runtime enum over two stacks in one crate**; the task
is to generalize it to a **compile-time trait over N crates**.

- `BackendClient` — enum `V4(rumqttc::AsyncClient)` / `V5(rumqttc::v5::AsyncClient)`
  (protocol.rs:28). Ops: `publish_raw` (154), `subscribe_raw` (204),
  `unsubscribe` (233), `disconnect` (249), `poll` (264). → becomes the trait.
- `BackendEvent` (protocol.rs:69) — **already neutral**: `Connected{session_present}`,
  `Message{topic,payload,meta}`, `Disconnected`, `Progress`, `SubAckObserved{failures}`.
  Keep as-is; move its `from_v4`/`from_v5` constructors into the rumqttc impl.
- Construction choke point: `async_client.rs:101` (`match protocol { V4 => …, V5 => … }`).

**Already backend-agnostic (no work):**

- Serialization — `core/src/message_serializer.rs`, works in `Vec<u8>`/`&[u8]`.
- Topic-engine trie — `mqtt-topic-engine` has its own `QoS` and feature-gated
  conversions to rumqttc / paho / ntex already (qos.rs). Proof of the pattern.
- Payloads cross the facade as `bytes::Bytes`.

**rumqttc that leaks — public (breaking):**

- `lib.rs:199` `pub use rumqttc::tokio_rustls::rustls;`
- `connection_options.rs:105` `RustlsClientConfig(Arc<rumqttc::…rustls::ClientConfig>)`.
- `connection_options.rs:649` `backend` module (`unstable-backend-api`) — semver-exempt.

**rumqttc that leaks — internal (`pub(crate)`, must neutralize first):**

- **Worst:** `publish_options.rs:16` `PublishPropsWire.v5 = rumqttc::v5::…PublishProperties`.
  The "wire" form handed across the facade IS a rumqttc type. v4-capability check
  keys off `props != PublishProperties::default()` (publish_options.rs:91).
- `subscribe_options.rs:36` `build_v5_filter -> rumqttc::v5::…Filter`; `RetainHandling::to_rumqttc`.
- `message_meta.rs:114` `Mqtt5Meta::from_v5_properties(...)` — but `Mqtt5Meta` itself
  (message_meta.rs:92) is a **neutral** struct; it is the template for the send side.
- `routing/grant.rs:97` reason-code conversions; `connection_state.rs:181`
  `DisconnectReasonCode::from_v5`; `error.rs` `from_v4`/`from_v5`/`from_backend`.

## 2. Proposed backend trait surface

MSRV 1.85 / edition 2024 → native `async fn` in traits (RPITIT). No `async-trait`
(it boxes → allocates → blocks no_std).

```rust
// NEW neutral wire types (replace the rumqttc-typed internals — §5 step 0):
pub struct PublishWire { pub qos: QoS, pub retain: bool, pub v5: Option<PublishPropsNeutral> }
pub struct SubscribeWire { pub qos: QoS, pub options: SubscribeOptions }

pub trait MqttBackend: Clone + Send + Sync + 'static {
    type Error: core::error::Error + Send + Sync + 'static;

    async fn publish(&self, topic: &str, payload: Bytes, wire: PublishWire)
        -> Result<PublishHandle, Self::Error>;
    async fn subscribe(&self, topic: &str, wire: SubscribeWire) -> Result<(), Self::Error>;
    async fn unsubscribe(&self, topic: &str) -> Result<(), Self::Error>;
    async fn disconnect(&self) -> Result<(), Self::Error>;

    fn protocol(&self) -> ProtocolVersion;   // replaces is_v5(); decision #1
}

pub trait MqttEventSource: Send + 'static {
    type Error: Into<ConnectionEstablishmentError> + Send;
    async fn poll(&mut self) -> Result<BackendEvent, Self::Error>;
}

pub trait MqttBackendFactory {
    type Client: MqttBackend;
    type Events: MqttEventSource;
    fn connect(opts: &ConnectionOptions, capacity: usize)
        -> Result<(Self::Client, Self::Events), MqttClientError>;
}
```

`PublishHandle` generalizes today's immediate `PublishReceipt` (receipt.rs) so an
ack-capable backend can hand back a real ack-future (see §4).

Async: return-position `impl Future + Send` (or the `trait_variant` macro), never
`async-trait`.

## 3. Feature / backend selection

Mirror the transport-feature pattern (`core/Cargo.toml:22`) + mutual-exclusion:

```toml
[features]
backend-rumqttc = ["dep:rumqttc"]     # in default
backend-mqtt5   = ["dep:mqtt5"]
```

```rust
#[cfg(feature = "backend-rumqttc")] pub(crate) type ActiveBackend = RumqttcBackend;
#[cfg(feature = "backend-mqtt5")]   pub(crate) type ActiveBackend = Mqtt5Backend;

#[cfg(not(any(feature="backend-rumqttc", feature="backend-mqtt5")))]
compile_error!("select exactly one backend: `backend-rumqttc` or `backend-mqtt5`");
#[cfg(all(feature="backend-rumqttc", feature="backend-mqtt5"))]
compile_error!("backends are mutually exclusive; enable exactly one");
```

**`MqttClient` stays generic only over `<F>` (serializer).** The backend is a
private cfg-selected concrete type (decision #2). Do NOT add a `B` type param —
it would thread virally through publisher/subscriber/RPC/macros for zero benefit
under the one-backend rule.

**⚠ docs.rs:** `core/Cargo.toml:15` and root `Cargo.toml:53` use
`all-features = true` — two mutually-exclusive backend features break it. Switch
docs.rs to an explicit feature list (as `mqtt-topic-engine/Cargo.toml:18` already
does for paho).

## 4. Capability-gating (the ack story)

**Axis reshaped 2026-07-13** after the mqtt5 maintainer's design pass on our
issues #108/#109/#110 (`LabOverWire/mqtt-lib#110`) — the inbound axis is now
`DeferredAck` built on an owned consume-once token, not a free-form `ack(id)`.
See "Deferred inbound ack" below and §4a (connection-wide backpressure).

**Capabilities are multi-axis; there is NO `mqtt5 ⊇ rumqttc`.** Two independent
ack axes:

| Capability | rumqttc | mqtt5 |
|---|---|---|
| Outbound-ack correlation (future resolves on PUBACK for a specific publish) | ❌ (needs the -next fork) | ✅ |
| **Deferred inbound ack** (defer PUBACK/PUBREC until the handler durably completes) | ✅ (`set_manual_acks`, upstream primitive) | ✅ *planned* — as a verified `AckToken`, gated on the Receive-Maximum window (`#110`) |

Deferred inbound ack is the primitive that at-least-once *processing* +
source-level backpressure need: the PUBACK only fires after your handler
succeeds, so a crash mid-processing means the broker redelivers instead of
silently dropping. **Boundaries (protocol, not API — document, don't design
around):** at-least-once processing holds only when the session survives the
reconnect (`clean_start=false`, session not expired, `session_present=1`); on a
clean session the un-acked message is gone; and the consumer *will* sometimes
see the same message twice, so handlers must tolerate duplicates. MQTT has no
nack/requeue and no while-connected redelivery — hence "deferred
acknowledgement", not the AMQP "manual ack" vocabulary.

**The primitive is available on BOTH backends** (rumqttc `set_manual_acks`
today; mqtt5 planned). So the *consumer-facing half* — a no-drop delivery mode
plus the `AckToken` surface — is backend-agnostic and is being **prototyped on
rumqttc first** (see §5 step 1′), de-risking the API shape before mqtt5's
verified token lands. It is *not* an mqtt5-only axis.

Model each axis as its own marker sub-trait; gate each ack-dependent API on its
own axis:

```rust
pub trait OutboundAckCorrelation: MqttBackend {
    async fn publish_awaiting_ack(&self, /*…*/) -> Result<PublishOutcome, Self::Error>;
}

/// Owned, consume-once acknowledgement capability. NOT `fn ack(&self, id)`.
/// The token owns its packet_id + its Receive-Maximum window slot for its whole
/// lifetime; `ack` consumes `self` so double-ack is a compile error (not a second
/// PUBACK on the wire), an ack of a not-in-flight id is unrepresentable, and a
/// never-ack is a leaked window slot with a *defined* Drop behaviour (open Q).
pub trait DeferredAck: MqttBackend {
    type AckToken: Send;   // consumed by value: fn ack(self) / fn nack?(self)
}

// API appears only when the SELECTED backend implements the axis:
impl<F> MqttClient<F> where ActiveBackend: OutboundAckCorrelation { /* pub fn … */ }
impl<F> MqttClient<F> where ActiveBackend: DeferredAck            { /* pub fn … */ }
```

Rationale for the token (maintainer's, and we agree): a `ack(&self, packet_id)`
is unsafe — nothing stops a double-ack (a second PUBACK on the wire), an ack of a
packet_id not in flight, or a never-ack that leaks the Receive-Maximum window
slot. An owned consume-once token makes all three unrepresentable *by
construction*. **Open question to track with upstream:** the token's Drop
behaviour — ack-on-drop vs leave-unacked-until-reconnect — decides what "forgot
to ack" means for us (raised on `#110`).

Because `ActiveBackend` is a fixed concrete type, `where ActiveBackend: …` is
resolved at compile time: on a backend lacking the axis, the method **does not
exist**; calling it is a crisp trait-bound error naming the missing capability.
Single source of truth = the backend type; no parallel feature to drift.

**Friendly guard** (belt + suspenders): add opt-in features that make intent
explicit and drive docs, with a `compile_error!` that names the fix:

```rust
#[cfg(all(feature="outbound-ack", not(feature="backend-mqtt5")))]
compile_error!("`outbound-ack` requires an ack-correlating backend (backend-mqtt5)");
```

Rejected alternatives: a single `AckCapable` marker (fuses two independent axes
owned by different backends); feature-only gating with no type proof (drifts from
what the backend actually supports); ext-trait-only (discoverability cost).

## 4a. Backpressure semantics under deferred ack (connection-scoped)

**Decision (2026-07-13): source-level backpressure for at-least-once is a
property of the CONNECTION, not of an individual subscription.** This is forced
by the protocol, not by us and not by any backend.

Receive-Maximum is a **connection-level** flow-control window: it bounds the
number of un-acked QoS>0 PUBLISHes in flight across ALL subscriptions on that
connection at once. QoS 0 does not participate (no ack, no slot). There is no
per-topic sub-window in MQTT. The two delivery modes hold a slot differently:

- **drop-mode subscription** (today's `buffer→grace→drop`,
  `subscription_manager.rs`) releases its slot as soon as it is delivered/dropped
  → does **not** hold the window across processing.
- **deferred-ack subscription** holds its slot until the handler completes.

**⚠ Correction (review 2026-07-13): "releases immediately" is not automatic under
a manual connection.** rumqttc's `set_manual_acks` is a **connection-wide** flag
(`MqttOptions`, `rumqttc state.rs:203/213`): the moment deferred-ack is enabled
*anywhere* on a connection, rumqttc auto-acks **nothing** for QoS>0. So drop-mode
subscriptions on that connection must be **explicitly acked by us at
delivery/drop time** to release their slot — the "immediate release" is our
action, not the backend's. And because the wire PUBACK is **packet-level and
single**, a packet that fans out to *both* a deferred and a drop-mode subscriber
is acked only when the **deferred** token resolves — the drop-mode sub does **not**
get an immediate slot release for that shared packet. Every QoS>0 packet on a
manual connection MUST flow through our ack accounting (including no-match /
malformed-topic / handler-panic paths) or its slot leaks (see §5a, mandatory
correction #1).

So the window is consumed by *in-flight deferred-ack* messages (plus, transiently,
any not-yet-acked drop-mode delivery), and mixing modes on one connection is
allowed. But **head-of-line blocking across the whole connection occurs exactly
when in-flight deferred-ack messages saturate the window**: if a slow consumer
holds all N slots, the broker stops sending *everything* on that connection —
including messages for a fast (even drop-mode) subscriber. This is a real semantic
shift away from our current per-subscription fault isolation, and it is inherent
to Receive-Maximum.

Three tunable levers, in order of cost:

1. **Window size** (Receive-Maximum) — a large window + rare saturation ≈ no
   cross-subscription impact.
2. **Concurrency within the window** — drain tokens with a bounded worker pool
   (as RPC `serve` already does, `responder.rs`), so a single subscription's
   "slow" becomes aggregate throughput, not single-threaded latency. Mitigates,
   does not remove, cross-subscription coupling.
3. **Dedicated connection** — for *hard* isolation (A's slowness must never touch
   B), put them on separate MQTT connections, each with its own window. Heaviest.

**API consequence:** deferred-ack may be a per-subscription toggle, but the docs
must state plainly that a slow deferred consumer can throttle the whole
connection once it saturates the window, expose the window-size + concurrency
knobs, and point at "dedicated connection" for hard isolation. QoS 0 has no
window and no ack — there the only lever remains our local bounded-drop channel;
so backpressure guarantees are **QoS-conditional** (`QoS≥1` → Receive-Maximum
source-level; otherwise → local buffer→grace→drop).

## 5. Sequencing

0. **Neutralize the internal wire types** (prerequisite; mechanical; independently
   shippable). `PublishPropsWire`, `build_v5_filter`, send-side properties → mirror
   the neutral `Mqtt5Meta`. Move the v4-capability check off the rumqttc type.
1′. **~~Prototype the deferred-ack consumer half on rumqttc~~ — DEFERRED
   (2026-07-13).** Plan reviewed and kept in §5a, but implementation is shelved:
   robust at-least-once is prototype-grade only on upstream rumqttc (§5a), so this
   would be a sizeable feature + refactor whose production form belongs to the
   -next fork / mqtt5 anyway. Its only unique value is early API-shape de-risking,
   which the maintainer's own TLA+ model also provides. **Decision: wait for the
   -next fork's verified manual acks / mqtt5's verified `AckToken` and build
   deferred ack directly against that,** rather than build a throwaway on upstream
   now. Revisit only if we need a working example ahead of upstream.
1. **Prototype the mqtt5 event-loop adapter** (§6 #1) — validate that
   `poll() -> BackendEvent` is the right LCD before freezing the trait.
2. **Extract `MqttBackend`/`MqttEventSource`/`MqttBackendFactory`**, rumqttc as the
   sole impl, no behavior change.
3. **Add `backend-mqtt5` impl + capability markers** (§4).
4. **no_std runtime abstraction** — much later, separate (§7).

## 5a. Deferred-ack consumer-half plan (rumqttc prototype — step 1′)

> **STATUS: DEFERRED (2026-07-13).** This plan is recorded for when we build
> deferred ack for real, but the rumqttc prototype is shelved — we will build it
> directly against the -next fork / mqtt5 verified token instead of a throwaway on
> upstream (see §5 step 1′). The analysis, corrections, and open decision below
> remain the reference for that future work.

Analysis + adversarial review done 2026-07-13 (Fable 5 proposal → Opus critic).
The core mechanism is **verified sound against rumqttc 0.25.1**; the corrections
below are MANDATORY before it becomes code. Purpose per §5 step 1′: de-risk the
`AckToken` API shape, *not* a production at-least-once guarantee on upstream
rumqttc (that needs the -next fork / mqtt5 — see §9, RUMQTTC_NEXT_AUDIT).

**Verified rumqttc primitive (0.25.1, both stacks):** `set_manual_acks(bool)` is a
connection-wide `MqttOptions` flag; `AsyncClient::ack(&Publish)`'s `get_ack_req`
reads **only** `publish.pkid` + `publish.qos` (QoS0→no-op, QoS1→PUBACK,
QoS2→PUBREC), so a synthetic `Publish{qos,pkid,..}` acks correctly — an
`ack_raw(pkid, qos)` on `BackendClient` suffices. The QoS2 PUBREL→PUBCOMP tail
stays automatic even in manual mode (`incoming_pub` is recorded regardless;
`manual_acks` gates only the *initial* PubAck/PubRec).

**Shape (as proposed, kept):**
- `AckToken` — not `Clone`, `ack(self)` consumes; backed by one `AckShared` per
  packet (`{client, pkid, qos, delivery_generation, live_generation, remaining,
  outstanding}`); each matched *deferred* subscriber gets an owned token; the
  single wire PUBACK fires when the **last** token resolves (fan-out slowest-token
  accounting — verified coherent). QoS0 → no `AckShared`, no token (`ack: None`).
- Config, two layers: connection-level `InboundAckMode {Auto, Manual}` →
  `set_manual_acks`; v5-only `receive_maximum` (window-size lever, §4a);
  per-subscription `DeliveryMode {BufferGraceDrop, DeferredAck}`, gated so
  `DeferredAck` on an `Auto` connection is a typed error (mirror the `requires_v5`
  gate at `async_client.rs`).
- Threading: `RawMeta` gains `pkid` (`protocol.rs` from_v4/from_v5, free —
  `pub(crate)`); `MessageType` tuple → named `RoutedMessage{topic,meta,payload,
  ack:Option<AckToken>}` (internal churn, NOT public-breaking — the tuple is never
  re-exported); pull API `IncomingMessage.ack` (additive under `#[non_exhaustive]`);
  handler API (`serve`) keeps the token internal, acks after `respond_with` succeeds.

**Mandatory corrections from review (blockers first):**
1. **Route EVERY QoS>0 packet through ack accounting**, not just matched-deferred.
   The immediate-ack fallback must fire on *zero outstanding tokens*, covering:
   malformed-topic early return (`subscription_manager.rs:744-758`), zero-total-match,
   and the `serve` panic/timeout paths (`responder.rs:287-295,320-328`). Any
   uncovered QoS>0 path silently leaks a connection-wide window slot → slots
   accumulate → broker stops sending everything → silent connection deadlock. This
   is THE blocker that turns "prototype" into "wedges in production".
2. **Keep a hard local backpressure cap even in deferred mode.** "Park is
   window-bounded" is true ONLY under v5 + actually-advertised `receive_maximum` +
   leak-free; rumqttc tracks only *outgoing* inflight (no inbound quota), and v4 has
   no client window at all. Memory-safety must not depend on broker cooperation →
   retain a large hard backstop cap; drop-or-disconnect on overflow.
3. **DecodeFailed-ack and out-of-order-ack are documented POLICY choices, not
   silent defaults.** Auto-acking a decode failure = drop-with-ack (at-most-once for
   poison payloads) — but leave-unacked on poison = permanent connection stall
   (DoS). Expose it as policy with a dead-letter/observability hook (the existing
   `DecodeFailed`/`Lagged` events are the surface). Out-of-order PUBACKs from
   concurrent `serve` handlers deviate from §4.6 ordering — document as a
   deliberate deviation; do **not** assert "every broker tolerates it".
4. **Structured/pull deferred-ack needs a real public wrapper** (e.g. `Acked<M>`),
   not a "fiddly split" — the `serve` path contains the token, but the
   structured/macro *pull* path has no slot to hand it to the user. Real API task.

**OPEN DECISION (human call — see conversation, mirrors upstream #110):** token
**Drop behaviour** — `ack-on-drop` (frees the slot, keeps the connection alive,
but silently loses the message on handler panic/forget = defeats at-least-once for
exactly the crash case the feature targets) vs **bounded leave-unacked + forced
reconnect** (preserves at-least-once via redelivery on a persistent session, at the
cost of reconnect churn under leak) vs unbounded leave-unacked (**REFUTED** by
review — deadlocks). This is the same question we put to the mqtt5 maintainer on
`#110`; our prototype's answer informs what we advocate there.

## 6. Hard problems & risks

1. **Event-loop ownership mismatch (deepest; prototype first per decision #3).**
   The library assumes IT owns a pollable loop and drives reconnect: `run()` polls,
   backs off exponentially, and calls `resubscribe_all()` on a fresh session
   (async_client.rs:201-344). rumqttc fits. **mqtt5 does not** — callback-per-
   subscription through a single unbounded mpsc, and it owns reconnect/backoff/
   session-restore/resubscribe itself. The mqtt5 adapter must forward callbacks
   into a channel to synthesize `BackendEvent`s AND be able to SUPPRESS the
   library's own backoff loop. → make the run-loop's reconnect a backend-provided
   policy (or a capability a self-reconnecting backend opts out of).
2. **Neutralize wire types first** — a trait cannot even be spelled while
   `PublishPropsWire.v5` is a rumqttc struct (step 0).
3. **Capabilities are non-monotonic** — see §4 table; a single ack bit gates the
   wrong things.
4. **TLS is backend-coupled → breaking.** `RustlsClientConfig` wraps rumqttc's
   rustls; backends pin different rustls majors (mqtt5 is rustls/ring-only, no
   native-tls). Custom-TLS users are exposed to the backend's rustls identity;
   the `rustls` re-export must become backend-conditional.
5. **Backpressure semantics diverge.** `event_loop_capacity` feeds rumqttc's
   bounded flume channel (config.rs:72, async_client.rs:79); mqtt5's inbound path
   is unbounded — the setting is meaningless there. `ClientSettings` doc comments
   make rumqttc-specific promises.
6. **`0`/panic handling is rumqttc-specific.** `to_backend_v4`/`v5` validate to
   avoid rumqttc assert-panics (connection_options.rs:395,510); each backend has
   its own panic surface → validation must go per-backend.
7. **Protocol-as-runtime → protocol-as-backend-detail (decision #1).** Today
   `ProtocolVersion` is a runtime field in `ConnectionOptions`. For a v5-only
   backend (mqtt5) a v4 request must become a compile error or a documented no-op.
   Changes `ConnectionOptions` semantics — see open question 1.

## 7. no_std considerations

Realistic target is **no_std + alloc**, and it is a large SEPARATE effort — the
backend trait alone does not deliver it.

- Router uses `Vec`/`String`/`Arc`/`lru`/`arcstr`/`bytes`/`smallvec` — pure no_std
  (no alloc) is not viable for the trie; don't promise it.
- The real blocker is tokio coupling (`spawn`, `watch`, `mpsc`, `time`) in
  async_client.rs / connection.rs / subscription_manager.rs. A no_std backend needs
  a **runtime abstraction** (spawn + timer + channel traits, embassy-style) that is
  ORTHOGONAL to the MQTT backend trait. The factory must not hand back a
  `tokio::JoinHandle`.
- Use `core::error::Error` (stable 1.81), avoid `Box<dyn Error>` in hot paths.
- Native RPITIT (not async-trait) is mandatory.
- `postcard` is already the no_std-friendly serializer.

Design the trait so it does not PRECLUDE no_std (core::error, RPITIT, no tokio
types in signatures), but ship no_std later, as a runtime axis layered on top.

## 8. Open questions for the maintainer

1. **Protocol-as-runtime vs compile-time (from decision #1).** With the trait
   absorbing protocol, does the user still pick v4/v5 at runtime via
   `ConnectionOptions` (rumqttc backend serving both), or does protocol become a
   compile-time property of the chosen backend? What does a v4 request do on a
   v5-only backend — compile error, runtime error, or documented no-op?
2. **Self-reconnecting backend policy (highest leverage).** Suppress the library's
   `run()` reconnect entirely for mqtt5 and adopt the backend's, or force backends
   into the "library owns reconnect" model (which mqtt5 fights)?
3. **~~Are the two ack axes both first-class now~~ — PARTLY ANSWERED (`#110`,
   2026-07-13).** Deferred inbound ack ships as a verified `AckToken` on mqtt5
   (§4), but only after the maintainer's TLA+ model — outbound-ack correlation is
   not the gating item; the inbound token is. Still open with him: the token's
   **Drop behaviour** (ack-on-drop vs leave-unacked-until-reconnect).
4. **TLS: accept backend-version-coupled `TlsConfig::Rustls`** (switching backend is
   breaking for custom-TLS users), or invest in a fully neutral TLS config (larger,
   lossy against backend-specific TLS features)?

## 9. mqtt5 integration strategy (verified against v0.37.1 source, 2026-07-11)

Two source-level audits of `mqtt5` (LabOverWire/mqtt-lib) settle how a first
`backend-mqtt5` gets built. Version churns fast (0.35.1 → 0.37.1 in 4 days),
bus factor 1, MSRV 1.88, but the client/ack/callback core is stable.

**Option A (build on the public `subscribe(closure)` API) ships now.** Verified:
his callback `Message` (`crates/mqtt5-protocol/src/types/message.rs:192-238`)
carries every v5 field our `Mqtt5Meta` needs — `user_properties`, `content_type`,
`correlation_data`, `response_topic`, `payload_format_indicator`,
`message_expiry_interval`, `subscription_identifiers`. Only `topic_alias` is
dropped, which we don't need (already resolved into `topic_name`). So our
`#[mqtt_topic]` codegen can register one forwarding closure per filter and fan
out in our own trie **with zero internal access from him**. His
reconnect/session-restore/resubscribe/offline-queue is as capable as ours or
more — adopting it makes our `run()` reconnect loop + `subscription_manager`
resubscribe logic redundant (a clean division of labor).

**Costs of Option A, none a v0 blocker:** double routing (his O(W) linear
wildcard scan at `callback.rs:207-215`, then our trie); one payload `to_vec()`
copy per message (`message.rs:183`); **no manual inbound acks** (auto-PUBACK at
`handlers.rs:95-143` before the callback → no at-least-once *processing*); **no
source backpressure** (unbounded dispatch mpsc, `callback.rs:44`); hardcoded 10s
publish-ack timeout (`direct/mod.rs:631`). The two that clash with our identity
— manual acks and backpressure — become upstream asks, not blockers. Until they
land, a `backend-mqtt5` on Option A is an explicitly at-most-once / no-processing-
ack experimental backend.

**Upstream asks — FILED and answered (issues #108/#109/#110, maintainer reply on
`#110` 2026-07-13):**
1. **#108** — make `subscribe_with_options_raw` (`Fn(PublishPacket)`,
   `client/mod.rs:506`) public; removes the `to_vec` copy, gives full `Properties`
   + zero-copy `Bytes`. → **YES (in principle).** He confirmed it's a visibility
   change and the zero-copy reasoning holds, but he may **reshape *how* it's
   exposed** to fit the ack story, so it lands as part of the coherent design, not
   a standalone flip. No rush from our side.
2. **#109** — a public low-level inbound-PUBLISH stream the consumer drains and
   backpressures itself. → **NO, as specified.** Key fact we under-weighted: a
   **single reader task per connection** both delivers inbound PUBLISH *and*
   fulfils the control-plane acks (PUBACK/PUBREC/PUBCOMP/SUBACK/PINGRESP) our own
   `publish()`/`subscribe()` block on — same await point. A consumer-drained
   bounded channel would stall our own outbound + starve keepalive; unbounded
   isn't backpressure. So the seam is real but a consumer-drained stream is the
   wrong lever in this architecture.
3. **#110** — opt-in manual acks (`manual_acks(true)` + `ack(packet_id)`). →
   **mechanism YES, framing NO.** Ships as a **verified `AckToken`** (owned,
   consume-once, owns its Receive-Maximum window slot, defined Drop), NOT
   `manual_acks`/`ack(id)`; named **deferred acknowledgement**. He's collapsing
   the safe halves of #109 + #110 into ONE feature: deliver off the reader's
   critical path + express backpressure by *withholding acks against the bounded
   Receive-Maximum window* (not a Rust channel feeding the reader) → gives
   route-once + real source-level backpressure + ack-timing control at once.
   **Gated on a TLA+ model** (window bound, at-most-one-ack-per-delivery, no
   orphaned slots, delivery/keepalive progress independent of consumer liveness)
   before he freezes the public API — he owns `fabracht/tla-rs`, his own TLA+
   checker, so this is real verification, and **slow**. No API shape yet.

**Net:** #108 unblocks Option A's zero-copy; the deferred-ack capability is coming
but on his timeline. We do NOT wait: the consumer half is prototyped on rumqttc
(§5 step 1′), and our `DeferredAck` axis (§4) is already modelled on his token so
adoption is small once the shape lands. Author is very responsive (issue #100 → PR
#101 merged same day, 2026-07-09; substantive design reply on #110 within a day).

**Engine adoption (pitch him our `mqtt-topic-engine`) — separate, goodwill,
NOT a backend gate.** Technically a clean drop-in (~150-250 LOC in `callback.rs`,
`get_subscribers` ≈ `dispatch`, MSRV-compatible: our engine is edition 2021 /
rust 1.82). Turns his O(W) wildcard scan into an O(depth) trie. But: attractive
only for wildcard-heavy loads (his exact path is already O(1)), adds deps
(`arcstr`+`smallvec`), and — **blocker for the pitch** — his matcher already
enforces the MQTT `$`-prefix root-wildcard exclusion that OUR engine currently
lacks (see below), so pitching ours as-is would be a spec regression for him.
**Do not pitch until our engine's `$`-exclusion gap is fixed.** Frame as an
opt-in `fast-routing` feature (default off), him-first, with both caveats
(`$`-exclusion, `CallbackId↔SubscriptionId`/`unregister-by-filter` remap)
disclosed up front.

**Cross-link:** engine adoption makes double-routing cheap (trie+trie) but does
NOT recover backpressure or manual acks — only the low-level stream (#2) does all
three at once. So #2 is the real prize; engine adoption helps him more than us.

**Self-relevant finding (our own bug):** our `mqtt-topic-engine` does not exclude
`$`-prefixed topics from root-level `#`/`+` matches (MQTT 3.1.1 / 5.0 §4.7.2) —
`collect_matching_subscriptions` in `mqtt-topic-engine/src/topic_matcher.rs` has
no `$` guard, so `$SYS/...` would be delivered to a `#` subscriber. A spec-
conformance audit of the engine (v3.1/3.1.1/5.0 topic rules) is underway to find
any further gaps before we fix and re-cut the published crate.
