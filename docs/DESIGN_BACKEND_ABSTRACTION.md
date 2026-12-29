# Design Draft: Pluggable MQTT Backend (compile-time)

> **Historical design.** The client now uses rumqttc-next exclusively.
> The adapters and backend-selection features discussed here have been
> retired. See the [current setup](../README.md#mqtt-backend).

## Goal

Make the underlying MQTT stack pluggable behind a trait, selected at
**compile time** via Cargo features (exactly one backend per build — never a
runtime choice). Today the library is built on `rumqttc`; its gaps (chiefly
ack correlation) block future features. Targets:

- `backend-rumqttc` — current stack (MQTT v3.1.1 + v5), default.
- `backend-rumqttc-next` — the `rumqttc-*-next` fork (v3.1.1 + v5); adds outbound-ack
  correlation and validated manual acks. **First non-default impl** (§5).
- `backend-mqtt5` — full-featured stack with outbound-ack correlation and
  TLA+-checked deferred inbound ack. v5 **and** v3.1.1 (since 0.12.0,
  2025-12-07) — but its v3.1.1 has zero integration tests and the conformance
  suite is v5-only, so treat v4-on-mqtt5 as unproven
  (`research/MQTT5_CRATE_EVALUATION_2026.md:45-48`).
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

`core/src/backend/rumqttc/protocol.rs` (formerly `client/protocol.rs`) is
already a deliberate backend facade built for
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

- `lib.rs:204` `pub use rumqttc::tokio_rustls::rustls;`
- `connection_options.rs:105` `RustlsClientConfig(Arc<rumqttc::…rustls::ClientConfig>)`.
- `connection_options.rs:650` `backend` module (`unstable-backend-api`) — semver-exempt.

Both rumqttc families pin `tokio-rustls ^0.26.0`, so `rustls::ClientConfig` is the
**same type** in either build and the public `From` impls do not diverge per
backend (verified 2026-07-25). What *is* per-crate, and so must become
backend-conditional, is the plumbing: `rumqttc::TlsConfiguration` and
`rumqttc::Transport` (`connection_options.rs:539,635`).

**rumqttc that leaks — internal (`pub(crate)`):**

Step 0 is **already done** (measured 2026-07-25, superseding the earlier "worst
leak" framing): `publish_options.rs` and `subscribe_options.rs` contain **zero**
`rumqttc` references, and both wire builders — `build_v5_filter`
(`protocol.rs:447`) and `build_publish_properties` (`:471`) — already live inside
the facade. `PublishPropsNeutral`, `SubscribeOptions`, `RetainHandling`,
`RawMeta`, `Mqtt5Meta` and `BackendEvent` are all neutral today. What remains:

| File | refs | Nature |
|---|---|---|
| `client/protocol.rs` | 38 | the facade itself (incl. ~290 lines of tests) — now `backend/rumqttc/protocol.rs` |
| `client/connection_options.rs` | 41 | `to_backend_v4/v5`, rustls, tweak hook, escape hatch — the hardest file |
| `client/error.rs` | 17 | `from_v4`/`from_v5`/`from_backend*` |
| `routing/grant.rs` | 6 | `SubReasonCode::from_v4/from_v5` |
| `routing/subscription_manager.rs` | 6 | tests only; 5 `BackendClient` construction sites |
| `client/async_client.rs` | 4 | construction choke point `:101-114` |
| `connection_state.rs` | 3 | `DisconnectReasonCode::from_v5` |
| `message_meta.rs` | 2 | `Mqtt5Meta::from_v5_properties` |
| `lib.rs` | 2 | the public rustls re-export above |
| `client.rs` | 1 | doc comment |

Plus `mqtt-topic-engine/src/qos.rs` behind the engine's own `rumqttc` feature.

**One deliberate exception to "no rumqttc type crosses the facade":**
`BackendPollError` (`protocol.rs:112-115`) carries rumqttc error types into
`async_client.rs` on purpose, so `establish_connection` can recover the broker
reason code instead of flattening it. The accurate claim is that no rumqttc type
crosses the facade *in a neutral position*.

## 2. Proposed backend trait surface

MSRV 1.85 / edition 2024 → native `async fn` in traits (RPITIT). No `async-trait`
(it boxes → allocates → blocks no_std).

```rust
// Neutral wire types — these already exist (§5 step 0 is complete):
pub struct PublishWire { pub qos: QoS, pub retain: bool, pub v5: Option<PublishPropsNeutral> }
pub struct SubscribeWire { pub qos: QoS, pub options: SubscribeOptions }

pub trait MqttBackend: Clone + core::fmt::Debug + Send + Sync + 'static {
    // `Debug` is load-bearing, not decoration: `BackendClient` is a field in four
    // types, three of which `derive(Debug)`.
    type Error: core::error::Error + Into<MqttClientError> + Send + Sync + 'static;

    async fn publish(&self, topic: &str, payload: Bytes, wire: PublishWire)
        -> Result<PublishHandle, Self::Error>;
    async fn subscribe(&self, topic: &str, wire: SubscribeWire) -> Result<(), Self::Error>;
    async fn unsubscribe(&self, topic: &str) -> Result<(), Self::Error>;
    async fn disconnect(&self) -> Result<(), Self::Error>;

    fn static_capabilities() -> Capabilities;   // replaces is_v5(); §4b tier 1
}

pub trait MqttEventSource: Send + 'static {
    type Error: core::error::Error + Into<ConnectionEstablishmentError> + Send;
    async fn poll(&mut self) -> Result<BackendEvent, Self::Error>;
}
```

**As implemented (2026-07-25), with three deliberate divergences from the sketch
above — recorded here so the next step does not rediscover them:**

1. **No `protocol(&self)`.** Decision #1 asked for it; nothing consumes it, and
   the capability lattice covers every gate `is_v5` used to. Declaring it would
   have frozen a second source of protocol truth beside `Capabilities`.
   Consequence to keep in view: the backend has no way to report what it
   actually *negotiated*, which is what tier 3 exists to fix.
2. **`static_capabilities()` is an associated function, not a method.** Tier 1
   is a property of the build. Upstream rumqttc picks its protocol at runtime,
   so its tier-1 answer is "both stacks are reachable" and the actual version is
   settled at tier 2 — `protocol` is a field of `ConnectionOptions`.
3. **`publish` returns `Result<(), Self::Error>`, NOT `PublishHandle`, and
   `BackendEvent::Message` carries no ack token.** So the two ack axes the
   lattice declares (`outbound_ack_correlation`, `deferred_inbound_ack`) are
   presently **unconsumable**: a backend cannot differ on them without the
   signatures changing first. This is accepted debt, not an oversight — the
   shape of an ack handle is exactly what §5 step 2 (the mqtt5 adapter) exists
   to settle, and freezing it around rumqttc now is what decision #3 forbids.
   The axes stay declared because they are the vocabulary that change will be
   expressed in.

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

**SHIPPED upstream 2026-07-24 (mqtt5 0.38.0).** The token is no longer planned —
it exists, and close to the shape below: `ConnectOptions::with_deferred_ack(true)`
opts a connection in (auto-ack stays the default), `subscribe_with_ack(topic,
options, |publish, token|)` opts a subscription in, and the callback receives a
move-only `AckToken` with `ack()` / `reject(reason)`. Machine-checked in
`specs/tla/deferred-ack/`. Consequences are folded through §4/§5a/§8/§9 below.

**Capabilities are multi-axis; there is NO `mqtt5 ⊇ rumqttc`.** Two independent
ack axes:

| Capability | rumqttc (upstream) | rumqttc-next fork | mqtt5 |
|---|---|---|---|
| Outbound-ack correlation (future resolves on PUBACK for a specific publish) | ❌ | ✅ (`*_tracked` + `notice`) — **v4 AND v5** † | ✅ |
| **Deferred inbound ack** (defer PUBACK/PUBREC until the handler durably completes) | ⚠ `set_manual_acks` — raw primitive, no validation | ✅ `AckMode::Manual` + `ManualAck`; **runtime-validated** (rejects invalid/duplicate ack ids) — **v4 AND v5**, but see ‡ | ✅ **shipped 0.38.0** — move-only `AckToken`, compile-time single-use, TLA+-checked; **v5 only in practice** ‡‡ |

† Verified 2026-07-25 against the fork's `main`: `publish_tracked` / `try_publish_tracked`
(`rumqttc-v4/src/client.rs:953,1050`), `subscribe_tracked` / `unsubscribe_tracked`
(`:1158,:1353`), and `rumqttc-v4/src/notice.rs` all exist in the **v4** crate.
So this axis is **protocol-independent** — the correlation is client-side packet-id
bookkeeping, not a v5 property. What v5 adds is the *reason code* on the ack, so on
v4 the outcome degrades in payload, not in existence.

‡ `AckMode::{Automatic,Manual}` + `set_ack_mode` are in `rumqttc-v4/src/lib.rs:126,1103`
and `manual_ack`/`ManualAck` in `rumqttc-v4/src/client.rs:1082`. The *mechanism* works
on v3.1.1 — but v4 has **no client-declared Receive Maximum** (no `receive_max` anywhere
in the v4 crate), so withholding acks there gives at-least-once processing **without a
bounded window**: nothing throttles the broker, and outstanding messages grow unbounded.
Same backend, same axis, materially different safety properties per protocol. §5a
correction #2 (the hard local backstop cap) is therefore **mandatory, not optional**, on v4.

‡‡ mqtt5's `validate_deferred_ack` (`crates/mqtt5/src/types.rs:56-82`) requires
`clean_start=false` ∧ `session_expiry_interval > 0` ∧ `receive_maximum > 0`. The latter
two are v5-only CONNECT properties, so deferred ack is unreachable on a v3.1.1
connection there. Note the gate does **not** inspect `protocol_version` — see §4b for
why that makes our own pre-check necessary rather than redundant.

The three-way split matters for §5a: "deferred ack is prototype-grade off
upstream rumqttc" is true only of **upstream**. The fork validates ack ids at
runtime and ships session persistence (`SessionStore`, `PersistedAckMode`), which
is what at-least-once actually depends on. mqtt5 is stronger still — single-use is
enforced by the type system rather than by a runtime check.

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

**The primitive is available on ALL THREE backends** in the table above. So the
*consumer-facing half* — a no-drop delivery mode plus the `AckToken` surface — is
backend-agnostic; it is *not* an mqtt5-only axis. The rumqttc prototype that
would have de-risked the shape is moot: mqtt5 0.38.0 shipped the shape, so we now
**adopt a proven API instead of inventing one** (see §5 step 1′).

**Backend-agnostic ≠ unconditionally available (2026-07-25).** "All three implement
the axis" is a tier-1 statement only. Whether the capability is usable on a given
*connection* depends on that connection's options and, on some backends, its protocol
— the footnotes above are three different answers to the same question. That is the
subject of **§4b**.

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

// API is NAMEABLE only when the SELECTED backend implements the axis:
impl<F> MqttClient<F> where ActiveBackend: OutboundAckCorrelation { /* pub fn … */ }
impl<F> MqttClient<F> where ActiveBackend: DeferredAck            { /* pub fn … */ }
```

**⚠ The `where`-bound is necessary but NOT sufficient — corrected 2026-07-25.** It
answers "can this *build* name the API at all", which is a strictly weaker question
than "is the capability available on *this connection*". mqtt5 implements the
`DeferredAck` axis, yet the capability is unavailable on a v3.1.1 connection, and on
a v5 connection configured with a clean session (table footnote ‡‡). So a bare
`pub fn subscribe_deferred(..)` minted by this bound would be a method that exists
and then fails. The bound stays; what hangs off it must be fallible or live behind a
fallible handle. See **§4b**.

Rationale for the token (maintainer's, and we agree): a `ack(&self, packet_id)`
is unsafe — nothing stops a double-ack (a second PUBACK on the wire), an ack of a
packet_id not in flight, or a never-ack that leaks the Receive-Maximum window
slot. An owned consume-once token makes all three unrepresentable *by
construction*.

**Drop behaviour — ANSWERED (mqtt5 0.38.0, 2026-07-24): ack-on-drop.** Dropping an
unresolved token auto-acks with a reason code and logs a warning. So "forgot to
ack" is connection-safe (the window slot is never leaked) at the cost of losing
at-least-once for that message — the maintainer chose liveness over the redelivery
guarantee, and the TLA+ model covers the resulting invariants. Adopt the same
default for our own token: a leaked slot deadlocks the whole connection (§5a
correction #1), which is a strictly worse failure than one lost message. Two
further boundaries he documented, which we must surface too: the feature is
**gated to a persistent session** (clean start off, non-zero session expiry,
non-zero receive maximum), and `reject(reason)` is at-least-once per
[MQTT-4.3.3-9] — so reject *and* delivery callbacks must be idempotent.

Because `ActiveBackend` is a fixed concrete type, `where ActiveBackend: …` is
resolved at compile time: on a backend lacking the axis, the method **does not
exist**; calling it is a crisp trait-bound error naming the missing capability.

**~~Single source of truth = the backend type; no parallel feature to drift.~~ —
REFUTED 2026-07-25.** The backend type is a *necessary* condition, not the whole
truth. Availability is determined by `(backend, connection options, CONNACK facts,
session epoch)`; the backend type fixes only the first. The "no parallel source to
drift" goal survives, but it is served by making the other three narrow a single
`Capabilities` value (§4b) rather than by pretending the backend type decides alone.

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

**`receive_maximum` must become a first-class `ConnectionOptions` field
(2026-07-25).** Today it is reachable only through `backend_tweak`
(`connection_options.rs:386-393`, `unstable-backend-api`, semver-exempt). That was
defensible while it was a tuning knob. It is now a **gate**: mqtt5 refuses the
connection outright when it is zero or absent, and on our side it is the only thing
bounding a deferred-ack connection. A gate reachable solely through a semver-exempt
escape hatch is untenable. Adding the field is **not breaking** — `ConnectionOptions`
already has a `pub(crate)` field (`connection_options.rs:201`), so external
struct-literal construction is impossible today.

**Direction matters, and it cuts the problem down (verified against MQTT-5
§3.1.2.11.3 / §3.2.2.3.1).** The Receive Maximum *we* send in CONNECT is the limit the
**server must respect when sending to us** — it is not something the broker
negotiates down. The Receive Maximum in CONNACK bounds **our outbound** publishes
instead. Deferred inbound ack holds slots in the client-declared window, so **a broker
cannot shrink the window deferred-ack depends on.** What a broker *can* still do:
report `session_present = 0`, or override Session Expiry Interval in CONNACK
(§3.2.2.3.2). Both degrade the **durability claim** (at-least-once across a
reconnect), not the **mechanism**. This is why §4b builds two narrowing tiers now and
defers the third.

## 4b. Capability model: a narrowing lattice, not a compile-time fact

**Decision (2026-07-25), after an adversarial design pass.** `capability =
f(backend)` is false (§4). So is the first correction, `f(backend × protocol)` —
protocol version is a *proxy* for the real precondition, not the precondition.
mqtt5 gates deferred ack on `clean_start=false ∧ session_expiry>0 ∧
receive_maximum>0`; v5 is merely what makes two of those *expressible*. A gate
keyed on "is v5" would admit a v5 connection with `SessionPolicy::CleanPerConnection`
— exactly the broken configuration the gate exists to reject.

**The predicate ranges over the whole `ConnectionOptions` value, not over its
`protocol` field.** We already spell predicates this way; generalize the existing
precedent rather than inventing one:

- `SessionPolicy::ResumeFor` → `CapabilityError::RequiresV5`
  (`connection_options.rs:407-415`) — keys on the *session value*.
- `SubscribeOptions::requires_v5()` = `*self != Self::default()`
  (`subscribe_options.rs:67-69`), enforced at `async_client.rs:416-419`.

### The lattice

Availability narrows monotonically through tiers; each tier can only *remove*:

| Tier | Decided at | Evidence | Enforcement |
|---|---|---|---|
| 1 — backend | compile time | `type ActiveBackend` + marker sub-traits (§4) | trait-bound error; API not nameable |
| 2 — requested | connect time | the whole `ConnectionOptions` value | typed error at the CONNECT choke point (`async_client.rs:101-114`) |
| 3 — negotiated | CONNACK, and again on every reconnect | `session_present`, server-overridden session expiry | **deferred** — see below |

**We build tiers 1 and 2 now. Tier 3 is a documented debt with an additive slot.**
Justification is the direction finding in §4a: because the inbound window cannot be
negotiated down, tier-3 failures degrade the *durability claim*, not the *mechanism*
— the mechanism is safe on tier-2 evidence alone. Building declared-requirement
policy ("warn vs fail on session loss") before a concrete consumer needs it is
speculative. What we do now: surface the negotiated facts on
`ConnectionState::Connected` (additive — the variant is `#[non_exhaustive]`,
`connection_state.rs:21-25`) and state plainly in the docs that a lost session voids
at-least-once. `run()` already emits `Connected { session_present: false }` after a
reconnect (`async_client.rs:243-256`); today that silently voids the guarantee.

### Shape

`Capabilities` is a **value**, not a type parameter — decision #2 (no `B` on
`MqttClient`) is untouched, and no viral generic appears:

```rust
MqttBackend::static_capabilities() -> Capabilities   // tier 1
Capabilities::narrow_for(&ConnectionOptions)          // tier 2
// tier 3 slot: narrow_for_connack(&ConnAckFacts)     // deferred
```

Rules that fall out, and that we commit to:

1. **`Capabilities` REPLACES `is_v5()`** (`protocol.rs:149`, `async_client.rs:584`) —
   it does not sit beside it. A second ad-hoc protocol bool is precisely how the two
   sources drift apart.
2. **Protocol dependence is declared per `(backend, axis)`, as data.** It is not
   uniform: on the fork, outbound-ack correlation is protocol-independent while
   deferred ack is protocol-*sensitive* (bounded on v5, unbounded on v4); on mqtt5,
   deferred ack is v5-only in practice. A single per-backend `supports_deferred_ack:
   bool` cannot express this.
3. **Errors name the unmet precondition, not the version.** Extend `CapabilityError`
   (additive — `#[non_exhaustive]`, `error.rs:125`) with a reason:
   `RequiresPersistentSession`, `RequiresNonZeroReceiveMaximum`, `SessionNotResumed`,
   `UnsupportedByBackend`. Keep `RequiresV5` as-is for compatibility.
4. **Reject at CONNECT, never at first message.**
5. **Do not rely on the backend's own gate.** mqtt5 *does* hard-error rather than
   silently degrade — `validate_deferred_ack()?` is the first statement of
   `connect_internal` (`crates/mqtt5/src/client/inner.rs:486`) — but it returns
   `MqttError::Configuration(String)`, a stringly-typed variant we cannot
   pattern-match into our typed error. And its gate does **not** check
   `protocol_version`, so a v3.1.1 connection carrying those v5 properties passes
   validation while the properties never reach the wire. Our own tier-2 check is
   therefore both a better error and a genuine safety net.

**Rejected:** typestate on `ConnectionOptions` (its `session` and `protocol` fields
are `pub` and assigned in-tree — `connection_options.rs:196-198`, and e.g. `:783`,
`:805` — so no typestate is enforceable without a hard break of shipped 0.3 API);
`MqttClient<F, Caps>` (viral parameter that decision #2 forbids, and the transition
into the capable state is fallible anyway); documentation alone (the failure mode is
a silent connection-wide deadlock, §5a correction #1).

**Ergonomic follow-on, additive and optional:** a fallible sub-handle
(`client.deferred_ack()? -> DeferredClient<F>`) minted from the narrowed value, so
the capability check happens once at acquisition and the handle *is* the proof
object. Keeps capability methods off the main `MqttClient` surface, where v4 users
would otherwise see them in docs and not be able to use them. Not required for the
trait extraction; decide when the deferred-ack consumer half is actually built.

## 5. Sequencing

0. **~~Neutralize the internal wire types~~ — ALREADY DONE (measured 2026-07-25).**
   `PublishPropsWire` is now the neutral `PublishPropsNeutral`, `build_v5_filter` and
   the send-side property builder live inside `protocol.rs`, and the v4-capability
   check no longer keys off a rumqttc type. Not a step to schedule. See §1.
1′. **~~Prototype the deferred-ack consumer half on rumqttc~~ — DROPPED, its
   purpose is served (2026-07-24).** It was deferred on 2026-07-13 pending verified
   upstream primitives; both have since landed — mqtt5 0.38.0 shipped the
   TLA+-checked `AckToken`, and `rumqttc-v5-next` 0.34.0-alpha ships
   `AckMode::Manual` + runtime-validated `ManualAck`. The prototype's only unique
   value was de-risking the API shape, and the shape now exists upstream to adopt.
   The §5a analysis stays the reference for *our* consumer-half implementation
   (its four mandatory corrections are about **our** routing layer and still
   apply — the upstream token does not fix slot leaks on our malformed-topic /
   zero-match / handler-panic paths).
**Reordered 2026-07-25 — `rumqttc-next` first, mqtt5 after.** The original order put
the mqtt5 event-loop prototype before the extraction (maintainer decision #3, so the
trait shape would not be frozen around a single backend). We keep the *intent* and
change the *route*:

1. **~~Extract `MqttBackend`/`MqttEventSource`/`MqttBackendFactory` with TWO impls
   from the start~~ — DONE 2026-07-26.** `backend-rumqttc` (upstream) and
   `backend-rumqttc-next` (fork 0.33.3, not the alpha), plus the tier-1/tier-2
   capability machinery (§4b). No behaviour change on the default backend. What it
   proved — and what it deliberately left unproven — is §11; read that before
   starting step 2.
2. **Build the mqtt5 adapter, PoC first** (§6 #1, §9a). Scope agreed 2026-07-27:
   it lives at `core/src/backend/mqtt5/` behind `backend-mqtt5` from the first
   commit — not a throwaway spike, and not the full release apparatus either. v0
   is connect / publish / subscribe / poll, auto-ack, v5 only, no TLS, minimum
   capability markers, marked experimental; CI, the feature matrix, docs.rs and
   publishing all wait until `MqttEventSource`'s shape has stopped moving. The
   question it must answer is **whether a trustworthy `BackendEvent::Disconnected`
   can be synthesized at all**, not whether we can live with their event loop.
   **Prerequisite:** `TlsConfig::Pem` (§8 #4, a MINOR while mqtt5 is still
   absent). Cutting the engine's QoS feature link (§11 1a) is **DONE** —
   landed 2026-07-27, breaking, rides 0.5.0.
3. **Add capability markers + the ack axis** (§4), TLS, and v4 support; then the
   release apparatus.
4. **no_std runtime abstraction** — much later, separate (§7).

**Why this pair first.** It splits the two axes of difficulty instead of taking both
at once. The event-loop axis — where all the mqtt5 risk lives — is *flat* across the
pair: both are poll-loop stacks, `MqttEventSource::poll()` is trivial for both,
reconnect stays ours. The capability axis is where they genuinely *differ* (§4
table), which is exactly the machinery that needs exercising. And the pair spans four
combinations — {upstream, fork} × {v4, v5} — with materially different properties in
each, so the narrowing lattice gets a real workout **without touching mqtt5**. The
port is also de-risked: the whole workspace was ported to the fork and the suite ran
green against a live broker on 2026-07-25 (§10).

**Standing condition, carried over from decision #3 — DISCHARGED 2026-07-27, and
not the way it was written.** It said: do not freeze `MqttEventSource` or the
reconnect seam around this pair, because mqtt5 owns its own reconnect and so
**reconnect must be designed as a backend-provided policy from the start**. The
premise turned out to be false. mqtt5's reconnect is a default, not a constraint:
one flag disables it, and on custom TLS it is absent regardless (§6 #1). So the
seam does not need to invert. **Reconnect stays the library's in v0; backend-owned
reconnect becomes a capability a backend may later claim, and mqtt5 cannot claim
it uniformly today.**

What survives of the condition is the caution, not the prescription: do not
harden `MqttEventSource` around the two poll-loop backends, because the thing
step 2 actually stresses is **event synthesis, not event-loop ownership**. mqtt5
emits nothing on an unexpected disconnect, so `BackendEvent::Disconnected` has to
be manufactured from a 1 Hz liveness poll. That is the debt step 2 pays down.

## 5a. Deferred-ack consumer-half plan (rumqttc prototype — step 1′)

> **STATUS: the upstream-prototype framing is obsolete (2026-07-24); the analysis
> is not.** We will not build this against upstream rumqttc — both the fork and
> mqtt5 now ship verified primitives to build against (§4 table, §5 step 1′). What
> stays live is everything below about **our** side of the seam: the four mandatory
> corrections, the fan-out ack accounting, and the delivery-mode config. Read
> "rumqttc prototype" below as "reference mechanism", not as the plan of record.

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
  gate at `async_client.rs`). **Widened 2026-07-25:** the `Auto` connection is only
  ONE unmet precondition. The full tier-2 set also includes clean session, zero/absent
  session expiry, zero/absent receive maximum, and (per backend) the protocol — see
  §4b, which generalizes this single check into the narrowing mechanism.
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

**~~OPEN DECISION~~ — RESOLVED 2026-07-24 by upstream (mqtt5 0.38.0): `ack-on-drop`.**
The three candidates were `ack-on-drop` (frees the slot, keeps the connection
alive, but silently loses the message on handler panic/forget = defeats
at-least-once for exactly the crash case the feature targets), **bounded
leave-unacked + forced reconnect** (preserves at-least-once via redelivery on a
persistent session, at the cost of reconnect churn under leak), and unbounded
leave-unacked (**REFUTED** by review — deadlocks). The mqtt5 maintainer shipped
ack-on-drop, with a reason code + a warn log so the loss is observable rather than
silent. **We follow it** (§4): connection liveness beats per-message durability
when the alternative is a connection-wide deadlock, and matching upstream keeps
the semantics identical across backends. The warn log is the mitigation — a
handler that drops tokens is a bug you can see.

## 6. Hard problems & risks

1. **Event-loop ownership mismatch — REASSESSED 2026-07-27, and it is much
   smaller than this entry claimed.** The library assumes IT owns a pollable loop
   and drives reconnect: `run()` polls, backs off exponentially, and calls
   `resubscribe_all()` on a fresh session (async_client.rs:201-344). rumqttc fits.
   mqtt5 delivers per-subscription callbacks and owns reconnect/backoff/
   session-restore/resubscribe — **by default**. Read against 0.38.0 source:

   - **Its reconnect is disableable.** `ConnectOptions::with_automatic_reconnect(false)`
     (`types.rs:125`); the monitor task is spawned *only* under
     `reconnect_config.enabled` (`client/inner.rs:639-647`), so with it off the task
     does not exist. "mqtt5 owns the event loop" was a default we mistook for a
     constraint.
   - **On custom TLS it is off whether we ask or not.**
     `connect_with_tls_and_options_internal` never spawns the monitor at all, only
     `tracing::warn!("Automatic reconnection with custom TLS config is not yet
     supported")` (`client/inner.rs:686`). Any TLS connection is passive by
     construction.

   **Decision: reconnect ownership is a per-backend CAPABILITY, and v0 keeps it
   OURS** (theirs disabled). Not for de-risking — because delegating would give one
   backend two different reconnect semantics depending on transport, which cannot be
   documented honestly. `BackendOwnedReconnect` stays in the lattice for a backend
   that can do it uniformly; mqtt5 today cannot. Filed upstream as W2-A (see
   `EXTERNAL_ISSUES.md`).

   **What the adapter must still solve, and it is the real work:** synthesizing
   `BackendEvent::Disconnected`. mqtt5 emits no event on an unexpected drop, a broker
   DISCONNECT, or a keepalive timeout — the reader task stores an `AtomicBool` and
   nothing else. Our only source is a 1 Hz `is_connected()` poll. This, not
   reconnect, is what the PoC exists to measure. Filed upstream as issue #123.
2. ~~**Neutralize wire types first**~~ — **resolved**, step 0 is complete: the wire
   form is the neutral `PublishPropsNeutral` and the trait can be spelled today.
   The residual coupling is `BackendPollError` (§1), which is deliberate.
3. **Capabilities are non-monotonic** — see §4 table; a single ack bit gates the
   wrong things.
4. **TLS is backend-coupled → breaking. PREMISE CORRECTED 2026-07-27.** The
   version-skew story was wrong: mqtt5 0.38.0 pins `rustls = "0.23.41"` and our
   tree already resolves `rustls 0.23.41` via rumqttc → tokio-rustls 0.26. Same
   major, Cargo unifies, **no skew exists today**.

   The real blocker is structural and worse: mqtt5's `build_tls_config()` is
   private (`transport/tls.rs:360`) and its public custom-TLS surface is
   PEM/DER bytes only (`transport::tls::TlsConfig`, supplied to
   `connect_with_tls[_and_options]`). **There is no injection point for a prebuilt
   `rustls::ClientConfig` at any version**, so our `TlsConfig::Rustls` is
   *unrepresentable* on this backend rather than merely version-coupled. Two
   corollaries: its `addr` is a `SocketAddr`, so we resolve DNS ourselves; and
   mqtt5 is rustls/ring-only with no native-tls, so `tls-native` +
   `backend-mqtt5` must become a `compile_error!`. See §8 #4 for the resolution.
5. **Backpressure semantics diverge.** `event_loop_capacity` feeds rumqttc's
   bounded flume channel (config.rs:72, async_client.rs:79); mqtt5's inbound path
   is unbounded — the setting is meaningless there. `ClientSettings` doc comments
   make rumqttc-specific promises.
   **Refined 2026-07-27:** "unbounded" is precise — `mpsc::unbounded_channel` at
   `callback.rs:62` and `client/direct/ack.rs:301`. On the auto-ack path there is
   no backpressure at all; real backpressure exists only via `subscribe_with_ack`,
   where a withheld PUBACK holds a Receive-Maximum slot. So on mqtt5 the choice of
   ack mode *is* the choice of whether backpressure exists — another place where
   our two supposedly orthogonal axes are coupled on this backend (cf. §9 #108).
6. **`0`/panic handling is rumqttc-specific.** `to_backend_v4`/`v5` validate to
   avoid rumqttc assert-panics (connection_options.rs:395,510); each backend has
   its own panic surface → validation must go per-backend.
7. **~~Protocol-as-runtime → protocol-as-backend-detail~~ — REFRAMED 2026-07-25.**
   The old framing ("for a v5-only backend a v4 request must become a compile error
   or a no-op") rests on two errors. First, **mqtt5 is not v5-only** — it has spoken
   v3.1.1 since 0.12.0 (§Goal), so the premise is factually wrong; what is true is
   that its v4 path is untested and deferred ack is unreachable there. Second, the
   question itself is the wrong one: protocol is not a backend *detail*, it is a
   **narrowing input** to the capability lattice (§4b). `ProtocolVersion` stays a
   runtime field — that decision is **confirmed, not threatened**. The real question
   is which capabilities survive a given connection, and the answer is a tier-2 typed
   error at CONNECT.
   **Policy sharpened 2026-07-27: reject the CAPABILITY, not the CONNECTION.**
   mqtt5 + v4 is allowed; tier 2 withholds `DeferredAck`. Rejecting the whole
   connection is too blunt — basic pub/sub on their v4 path is plausible, it is
   merely untested, and our own integration suite is what turns "unproven" into
   either "proven" or a bug report with a reproduction. The policy holds while that
   suite is green on v4 + mqtt5; if it fails we hard-reject until fixed, which is a
   decision by evidence rather than by caution. Withholding `DeferredAck` is not
   conservatism but safety: upstream's own gate did not check `protocol_version`
   and `ack_common` is not version-parameterized, so a rejected or dropped token on
   v4 emitted a malformed v3.1.1 PUBACK (our issue #121 → our PR #126, which makes
   the gate v5-only upstream too).
8. **The broker's GRANTED QoS is discarded — pre-existing, all backends, found
   2026-07-27 during the QoS-decoupling review.** `backend/rumqttc/grant.rs:17,49`
   match `Success(_) => None` on both protocols, so a SUBACK that grants a LOWER
   QoS than requested (entirely legal: MQTT-3.9.3-2, and brokers do it under
   policy) is indistinguishable from one that granted what we asked. A
   subscription silently downgraded from QoS 2 to QoS 0 keeps reporting the
   requested level. Not introduced by the decoupling — it is simply the one QoS
   path in the backend that never reaches a converter, which is why nobody had
   looked at it. Two decisions owed: whether granted QoS becomes part of
   `BackendEvent`/the subscription handle at all, and whether a downgrade is an
   error, a warning, or observable state. Deliberately NOT folded into the
   decoupling commit; it is a behaviour change with a public surface.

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

1. **~~Protocol-as-runtime vs compile-time~~ — RESOLVED OURSELVES 2026-07-25, no
   longer a question for him.** Protocol stays a **runtime** field in
   `ConnectionOptions`; it is a narrowing input, not a compile-time backend property
   (§4b, §6 #7). A capability unavailable on the requested protocol is a **typed
   error at CONNECT**, not a compile error and never a silent no-op. Making it a
   compile error would require typestate on `ConnectionOptions`, whose `session` and
   `protocol` fields are public and assigned in-tree — a hard break of shipped 0.3
   API that still would not cover broker-side revocation.
2. **~~Self-reconnecting backend policy~~ — RESOLVED OURSELVES 2026-07-27, and it
   was never his question to answer.** The dilemma assumed mqtt5 *fights* the
   "library owns reconnect" model. It does not: its reconnect is one flag
   (`with_automatic_reconnect(false)`), and on custom TLS it is absent regardless
   (§6 #1). So the library keeps reconnect for v0, and backend-owned reconnect
   becomes a capability a future backend may claim rather than a fork in the road.
   What *is* genuinely hard on mqtt5 is the opposite direction — getting a reliable
   *disconnect* signal out of it — and that is an upstream defect (#123), not a
   design question for us.
3. **~~Are the two ack axes both first-class now~~ — FULLY ANSWERED, CLOSED
   (`#110` completed 2026-07-24, mqtt5 0.38.0).** Deferred inbound ack shipped as
   the TLA+-checked `AckToken`; Drop behaviour = **ack-on-drop** with a reason code
   + warn log (§4). Nothing left open with him on this axis.
4. **~~TLS: accept coupling or invest in neutrality~~ — REFRAMED AND ANSWERED
   2026-07-27.** The question rested on a false premise (no rustls major skew
   exists, §6 #4) and missed the real one (mqtt5 accepts no prebuilt
   `ClientConfig` at all). Neither original option survives contact with that.

   **Answer: a portable bytes variant plus a semver-exempt hatch.** Add
   `TlsConfig::Pem` as the documented portable surface — an exact field match to
   `rumqttc::TlsConfiguration::Simple`.

   > **Correction, 2026-07-27, after review.** This originally also claimed an
   > exact match "to `set_tls_config`/DER fields on mqtt5". It is not one.
   > `set_tls_config(cert_pem, key_pem, ca_cert_pem)`
   > (`mqtt5-0.38.0/src/client/builders.rs:124-128`) takes three parameters and
   > **has no ALPN**, so two of our three fields match and the third does not.
   > ALPN is reachable only through `connect_with_tls_and_options`, whose
   > `transport::tls::TlsConfig` leads with `addr: SocketAddr`
   > (`transport/tls.rs:24`) — meaning the adapter would have to resolve DNS
   > itself, on the one path that carries the field. ALPN is not a corner case
   > here: it is what AWS IoT requires on :443, and mqtt5 ships
   > `with_aws_iot_alpn` for it. Unresolved, and it belongs to the mqtt5-TLS step
   > rather than this one. Keep `TlsConfig::Rustls` as an explicitly semver-exempt escape hatch
   that yields a typed connect-time capability error on mqtt5 — the lattice's
   existing "not exposed by the facade" shape, consistent with tier 2. Gate the
   `crate::rustls` re-export behind a private umbrella feature covering the two
   rumqttc backends (widening the predicate at the `From` impls and the lowering
   too, not only the re-export — `backend/mod.rs:112-118` documents the opposite
   rule today for a real reason).

   This is the shape `rumqttc::TlsConfiguration` and `reqwest::tls` both arrived at
   independently. Rejected: full neutrality (largest and lossiest — custom
   `ServerCertVerifier`, cipher suites, resumption, SNI all die), and reqwest's
   `Box<dyn Any>` hatch (it exists because reqwest's TLS features are *additive*
   and dispatch at runtime; ours are exclusive, so `Any` converts a compile error
   into a runtime one for nothing).

   **Semver: MINOR.** `TlsConfig` is already `#[non_exhaustive]`, so this ships in
   a 0.4.x, and gating the re-export is observable only in a configuration that
   does not exist yet. **Doing it before mqtt5 lands is what keeps it minor.**

   **LANDED 2026-07-27** — `f513c27` (scope), `f95af0d` (variant + both
   lowerings), `cec5100` (review fold: the opaque reshape and the walked-back
   claims). Verified live against the dev broker on :8883 via example 004, which
   now demonstrates `PemTls` instead of hand-assembling a rustls `ClientConfig`.
   What is still owed on this axis: the `system_roots + client_auth`
   constructor, `tls-native` lowering onto `SimpleNative`, and mqtt5 TLS — all
   three now minor additions rather than breaking ones, which was the point of
   the reshape.

   **Scope taken, deliberately narrower than the answer above.**
   Scope taken: the `Pem` variant plus its lowering on the two rumqttc backends.
   Explicitly NOT in scope: mqtt5 TLS itself, and therefore neither the umbrella
   feature nor the typed capability error for `Rustls`-on-mqtt5. Both of those
   are only observable once a backend exists that has TLS but no rustls to
   re-export, and today none does — building the gate before its first user
   would be guessing at the shape of a configuration we cannot compile. The
   `backend-mqtt5` + `tls-*` `compile_error!` therefore stays, with corrected
   wording: TLS on mqtt5 stops being *unrepresentable* the moment `Pem` exists,
   and becomes merely *unimplemented*.

   Shape decisions, made against the lowering target rather than in the
   abstract (`rumqttc-0.25.1/src/lib.rs:336-345`, field-identical in
   `rumqttc-core-next-0.33.3/src/lib.rs:79-88`):
   - **`Pem` is a TUPLE variant wrapping an opaque `PemTls`, not the struct
     variant it first shipped as.** Corrected during review, before release.
     `#[non_exhaustive]` on `TlsConfig` permits new *variants* and says nothing
     about the *fields* of one; verified with a two-crate experiment that adding
     a field to a public struct variant is `E0063` downstream, and that
     `#[non_exhaustive]` on the variant instead yields `E0639`
     (unconstructible), so there is no attribute that buys extensibility here.
     Private fields plus `with_ca` / `with_client_auth` / `with_alpn` keep every
     future knob minor. This matters because the next knob is already visible:
     mqtt5 exposes both `verify_server_cert` and a client-wide `insecure_tls`,
     and this repo's own `dev/` material is self-signed.
   - **`ca` is required, and the original reason for it was too broad.** It said
     an optional `ca` "would force us to build a `ClientConfig` ourselves". True
     of exactly one of the four quadrants — `ca: None` **with** client auth. With
     no client auth, `ca: None` is just `TlsConfiguration::default()`, which is
     what `TlsConfig::Default` already does. So the honest statement is narrower:
     the *excluded* case is mTLS against a broker with a publicly-trusted server
     certificate (HiveMQ Cloud, Azure IoT, anything behind a public CA), it is
     not exotic, and the fallback we hand those users is `TlsConfig::Rustls` —
     the variant scheduled to hard-error on mqtt5. Acceptable only because the
     opaque struct above makes adding the constructor a minor change; revisit
     when a real user asks.
   - **Client auth is a named struct, not the upstream `(Vec<u8>, Vec<u8>)`.**
     Two byte vectors whose order decides whether you sent your key where your
     certificate belonged is exactly the tuple the code principles rule out.
     Both lowerings have a test that fails on transposition specifically.
   - **We do not parse the PEM — and the promise about what happens instead is
     now scoped to the backends where it was checked.** On both rumqttc backends
     malformed bytes are a connect error (`Error::NoValidCertInChain`). On mqtt5
     they are not: `set_tls_config` logs and returns *before* storing the config
     (`builders.rs:145-161`), so a typo in the CA silently falls back to
     `use_system_roots: true`. That is fail-open on the field this variant makes
     required, it is an upstream defect rather than ours, and it is registered as
     W2-E. The rustdoc no longer promises backend-independent behaviour here.
   - **Scoped out, not overlooked: `tls-native`.** Under `tls-native` without a
     `tls-rustls*` feature, `TlsConfiguration::Simple` does not exist
     (`lib.rs:337` gates it on `use-rustls-no-provider`) and `Transport::Tls`
     already returns a configuration error naming the escape hatch — the same
     treatment `TlsConfig::Rustls` gets, so `Pem` is not newly broken there.
     `SimpleNative` (`lib.rs:346-353`) *would* accept the same PEM `ca` bytes and
     is the obvious follow-up, but it cannot represent `client_auth` (native-tls
     wants PKCS#12 DER + a password) or `alpn`, so a lowering means two typed
     partial-support errors. Worth doing; not worth widening this step.

## 9. mqtt5 integration strategy (audited against v0.37.1 source, 2026-07-11; ack story + protocol coverage updated for 0.38.0)

> **Line numbers below are 0.37.1 and several are stale. §9a re-audits the whole
> thing against 0.38.0 and lists four claims here that are wrong. Read §9a first.**

**Protocol correction (2026-07-25):** earlier drafts of this doc called mqtt5 a
"v5-only backend". That is wrong — v3.1.1 landed in 0.12.0 (2025-12-07) for client,
broker and CLI, with cross-protocol interop; the client knob is
`ConnectOptions::with_protocol_version(ProtocolVersion::V311)`
(`crates/mqtt5/src/types.rs:144`, default `V5`). The crates.io blurb still says
"Complete MQTT v5.0 platform", which is what the old claim came from. What remains
true: that path has zero integration tests and the conformance suite is v5-only, and
deferred ack is unreachable on it (§4 footnote ‡‡) — so v4-on-mqtt5 is *unproven*,
not *absent*.

Two source-level audits of `mqtt5` (LabOverWire/mqtt-lib) settle how a first
`backend-mqtt5` gets built. Version churns fast (0.35.1 → 0.37.1 in 4 days;
0.38.0 on 2026-07-24), bus factor 1, MSRV 1.88, but the client/ack/callback core
is stable. **Line references below are 0.37.1 — re-verify against 0.38.0 before
implementing, since deferred ack touched the delivery path.**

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

**Costs of Option A (audited against 0.37.1; re-check against 0.38.0 when we
build):** double routing (his O(W) linear wildcard scan at `callback.rs:207-215`,
then our trie); one payload `to_vec()` copy per message (`message.rs:183`);
hardcoded 10s publish-ack timeout (`direct/mod.rs:631`). **The two that clashed
with our identity — manual acks and source backpressure — are FIXED in 0.38.0**
(deferred ack, see the asks below), so Option A is no longer forced to be an
at-most-once experimental backend. The remaining costs are performance, not
semantics, and both were closed upstream pending measurements from us.

**Upstream asks — ALL THREE CLOSED 2026-07-24.** (Filed 2026-07-11; substantive
design reply on `#110` 2026-07-13; resolved with the 0.38.0 release.)
1. **#108** — make `subscribe_with_options_raw` (`Fn(PublishPacket)`,
   `client/mod.rs:506`) public; removes the `to_vec` copy, gives full `Properties`
   + zero-copy `Bytes`. → **CLOSED not-planned** — a reversal of the July "yes in
   principle". `Message` stays the only public delivery type; he will not commit
   the internal packet representation to the public API. **But `subscribe_with_ack`
   hands out a `PublishPacket`** — only in deferred-ack mode, not as general raw
   forwarding. **Consequence for us: on the mqtt5 backend, zero-copy is reachable
   ONLY through the deferred-ack path**, so our two ack axes (§4), orthogonal by
   design, are *coupled* on this backend — a plain drop-mode subscription still
   pays the payload copy. He explicitly invited a narrow follow-up issue about
   making the `Message` path itself cheaper; that is the cleaner ask and is the
   one worth filing.
2. **#109** — a public low-level inbound-PUBLISH stream the consumer drains and
   backpressures itself. → **NO, as specified.** Key fact we under-weighted: a
   **single reader task per connection** both delivers inbound PUBLISH *and*
   fulfils the control-plane acks (PUBACK/PUBREC/PUBCOMP/SUBACK/PINGRESP) our own
   `publish()`/`subscribe()` block on — same await point. A consumer-drained
   bounded channel would stall our own outbound + starve keepalive; unbounded
   isn't backpressure. So the seam is real but a consumer-drained stream is the
   wrong lever in this architecture. → **CLOSED not-planned.** The ack-timing and
   backpressure halves are subsumed by #110; the bypass-`CallbackManager` stream
   is refused as a second public delivery path to maintain, and he has not seen
   double routing cost anything real. **Reopenable with measured numbers** — so
   double routing stays a cost of Option A unless we benchmark it.
3. **#110** — opt-in manual acks (`manual_acks(true)` + `ack(packet_id)`). →
   **CLOSED completed; shipped in mqtt5 0.38.0.** Mechanism yes, framing no: it
   landed as **deferred acknowledgement**, not `manual_acks`/`ack(id)`. Actual API:
   `ConnectOptions::with_deferred_ack(true)` per connection (auto-ack remains the
   default), `MqttClient::subscribe_with_ack(topic, options, |publish, token|)` per
   subscription, and a **move-only `AckToken`** with `ack()` (sends the withheld
   PUBACK/PUBREC), `reject(reason)` (error ack), and **ack-on-drop** + warn log for
   an unresolved token. Withholding the ack holds the Receive-Maximum slot, giving
   at-least-once processing and real source-level backpressure. **Gated to a
   persistent session** (clean start off, non-zero session expiry, non-zero receive
   maximum). Rejected messages are at-least-once per [MQTT-4.3.3-9] → reject and
   delivery callbacks must be idempotent. The TLA+ model he gated it on is
   committed at `specs/tla/deferred-ack/`.
   **Gate behaviour verified 2026-07-25 — it hard-errors, it does not degrade:**
   `validate_deferred_ack()` (`crates/mqtt5/src/types.rs:56-82`) returns
   `MqttError::Configuration` for each unmet precondition, and it is the **first
   statement** of `connect_internal` (`crates/mqtt5/src/client/inner.rs:486`), so a
   misconfigured connection fails at connect rather than silently reverting to
   auto-ack. Two consequences for our adapter: (a) the error is **stringly-typed**
   (`Configuration(String)`), so no reason can be pattern-matched out of it — our own
   tier-2 check (§4b) is what produces a typed `CapabilityError`; (b) the gate does
   **not** inspect `protocol_version`, so a v3.1.1 connection carrying those v5
   properties passes validation while the properties never reach the wire. Our
   pre-check is a genuine safety net, not duplication.

**Net (revised 2026-07-24):** the ack story landed *better* than asked — a
type-enforced single-use token with a machine-checked model — while both
zero-copy asks were refused. So Option A's costs now split: **manual acks and
backpressure are solved**; **double routing and the payload copy are not**, and
both were closed with an explicit "come back with numbers / a narrower ask".
Neither is a v0 blocker. Two cheap, invited follow-ups when we get there:
(a) a narrow issue on making `Message::from` cheaper (`Bytes` clone instead of
`payload.to_vec()` at `message.rs:183`), (b) a double-routing benchmark if we
still want #109. Author is very responsive and delivers (issue #100 → PR #101
merged same day 2026-07-09; #110 filed → designed → verified → shipped in 13 days).

**Engine adoption (pitch him our `mqtt-topic-engine`) — separate, goodwill,
NOT a backend gate.** Technically a clean drop-in (~150-250 LOC in `callback.rs`,
`get_subscribers` ≈ `dispatch`, MSRV-compatible: our engine is edition 2021 /
rust 1.82). Turns his O(W) wildcard scan into an O(depth) trie. But: attractive
only for wildcard-heavy loads (his exact path is already O(1)), adds deps
(`arcstr`+`smallvec`), and — the former **blocker for the pitch** — his matcher
already enforces the MQTT `$`-prefix root-wildcard exclusion that our engine used
to lack. **That gate is now CLEAR (2026-07-12):** the `$`-exclusion is implemented
(§4.7.2, both matchers) and `mqtt-topic-engine` 0.2.0 is published to crates.io,
so the pitch is no longer a spec regression for him and he has a real version to
depend on. Frame as an opt-in `fast-routing` feature (default off), him-first,
with the remaining caveat (`CallbackId↔SubscriptionId` / `unregister-by-filter`
remap) disclosed up front.

**Cross-link:** engine adoption makes double-routing cheap (trie+trie) but does
NOT recover backpressure or manual acks. Those came from #110 instead, and the
low-level stream (#109) is closed — so engine adoption is now the *only* live
lever on double routing, and it is still goodwill first: it helps him more than
us.

## 9a. Re-audit against 0.38.0 (2026-07-27) — read this, not §9's line numbers

§9 was written against 0.37.1. Everything below was read in the published
`mqtt5` 0.38.0 / `mqtt5-protocol` 0.14.x archives and verified a second time by
an adversarial pass. **0.38.0 is head**: `main` is one commit ahead
(`5d7b154`), touching only the CLI and CHANGELOG.

**Versions and constraints.** `mqtt5` 0.38.0, `mqtt5-protocol` 0.14.2 (0.38.0
declares `0.14.0`). MSRV **1.88**, edition 2021 — ours is 1.85.1, so the mqtt5
backend inherits a higher MSRV exactly as the fork backend does. `tokio 1.47`
with `features = ["full"]`, `rustls 0.23.41` (ring), `tokio-rustls 0.26`.
**Default features are `["broker", "transport-websocket", "transport-quic"]` —
depend with `default-features = false`.**

**Four §9 claims are wrong or materially incomplete:**

1. **"A single reader task both delivers PUBLISH and fulfils control-plane acks,
   same await point" — HALF WRONG, and it was load-bearing.** It was the reason
   #109 was refused. The reader still handles SUBACK/UNSUBACK/PUBACK/PUBCOMP and
   PINGRESP inline, but `CallbackManager::dispatch` is a non-blocking enqueue onto
   a lazily spawned FIFO worker (`callback.rs:60-69,234`). A blocking consumer can
   no longer starve keepalive or our own acks — only other subscriptions, plus
   unbounded memory. **This is our strongest lever if we ever reopen #109**
   (PARKED-1 in `EXTERNAL_ISSUES.md`).
2. **§9 is silent on `on_connection_event`.** It exists
   (`client/mod.rs:196`, `ConnectionEvent` at
   `mqtt5-protocol/src/connection.rs:53-71`) but only `Connected` and
   `Reconnecting` ever fire — see §6 #1 and issue #123.
3. **§9 is silent on reconnect being disableable** — see §6 #1.
4. **§9 is silent on the TLS injection gap** — see §6 #4.

**Stale citations whose claims survive:** publish-ack timeout
`direct/mod.rs:631` → **`:656`**, and there are **three** of them, all 10s and
unconfigurable (`:656` PUBACK/PUBCOMP, `:1002` SUBACK, `:1151` UNSUBACK);
`validate_deferred_ack` `types.rs:56-82` → `:57-82`; wildcard scan
`callback.rs:207-215` → `:209-215`; `with_protocol_version` `types.rs:144` →
`:140-144`. `message.rs:183` (the payload `to_vec`) is unchanged but now lives
in the published `mqtt5-protocol`.

**New facts that shape the adapter:**

- **The connection target is a separate `&str` argument to `connect()`**, not a
  field of `ConnectOptions`. Second backend in a row confirming §11 point 1: the
  target wants to be one value.
- **Only `client_id` is mandatory.** Ours with no counterpart: `TlsConfig::Rustls`
  (§6 #4). Theirs unmapped, all optional: `receive_maximum`,
  `maximum_packet_size`, `topic_alias_maximum`, CONNECT user properties, auth
  method/data, `session_config`, `keepalive_config`, `codec_registry`,
  `deferred_ack`, `reconnect_config`. Note `deferred_ack` needs a
  `receive_maximum` **our `ConnectionOptions` cannot express today** — the
  first-class-field decision from §4b is now load-bearing, not tidiness.
- **`publish` awaits its ack internally** and returns
  `PublishResult::{QoS0, QoS1Or2{packet_id}}` — there is **no outbound
  ack-correlation handle**, so nothing fills the slot our `Notice` equivalent
  would occupy. Publish also takes `impl Into<Vec<u8>>`: we pay a copy outbound
  as well as inbound.
- **Deferred ack does not fan out** — `AckCallbackManager::find_one` returns
  exactly one callback, exact beating wildcard (`ack.rs:339-352`). Our fan-out
  ack accounting (§5a) therefore has no upstream counterpart to lean on.
- **v3.1.1 remains untested upstream** — zero `V311` hits across 84 test files.
  Our policy is §6 #7: allow, withhold `DeferredAck`, and let our own suite
  generate the evidence.

**Issues we filed off this audit:** #123 (connection events), #124 (a panicking
callback permanently kills delivery), #125 (`on_error` never invoked), and PR
#126 closing #121. Register: `EXTERNAL_ISSUES.md`.

## 9b. What the mqtt5 PoC proved (2026-07-27)

Step 2's v0 is in `core/src/backend/mqtt5/` behind `backend-mqtt5` (commits
`bde34ce`, `e665725`): MQTT 5 only, plaintext, auto-ack, never named in a
feature list for cargo or docs.rs. Live harness:
`examples/internal/mqtt5_poc.rs`, which names no backend so the same scenario
runs on rumqttc for comparison.

**The question it existed to answer — can a trustworthy `Disconnected` be
synthesized? — is answered NO, on the numbers.**

| | kick → noticed | reason code |
|---|---|---|
| mqtt5 | 6.63 s (their reader) + 0.10 s (our 250 ms sampler) | never |
| rumqttc | 1.99 s, typed | `AdministrativeAction` |

Our layer contributes ~100 ms, bounded by the sample interval. Instrumenting the
sampler showed **~27 consecutive polls returning `is_connected() == true` after
the broker had already killed the session**, which places the delay upstream of
us. How much of it is EMQX rather than mqtt5 is not separable from the client
side (see PARKED-3 in `EXTERNAL_ISSUES.md`); the A/B bounds it, and the
difference is 4.6 s.

**Consequence for the track, independent of whose bug it is:** a backend that is
blind to a dropped connection for seconds, and can never say why it dropped, is
not a candidate for a user who cares about reconnect behaviour. That is a
property of the pairing, not a bug we can fix in the adapter — the information
exists in their reader task and does not reach the public surface.

**Four structural findings, none of which was in any plan:**

1. **`MqttBackendFactory::connect` is synchronous; mqtt5's connect is not.**
   Spawning inside it would silently require an ambient tokio runtime at a call
   site that promises none — caught by unit tests that build options through the
   factory outside a runtime. The CONNECT is deferred to the first `poll()`,
   which is `async` and can do it honestly. **A backend whose connect performs
   I/O does not fit this seam without that trick**, which is worth knowing
   before a fourth backend arrives.
2. **The connection target is an argument to their `connect()`**, not a field of
   their options — the second backend to say the target wants to be one value
   (§11 point 1). That constraint is now confirmed twice and should be acted on
   in 0.5.0.
3. **`subscribe()` requires a live connection here**, where rumqttc enqueues it
   offline. Nine routing tests silently depended on the rumqttc semantics; they
   are `ignore`d on this backend with the reason stated. **The facade has no
   documented position on whether subscribe-while-offline is part of its
   contract** — it should, before a third answer appears.
4. **`MqttClientError` had nowhere honest to put a backend operation error.**
   `ClientOperation` means "the request queue is closed or full", which is the
   whole of upstream rumqttc's vocabulary; mqtt5 reports timeouts, protocol
   errors and "not connected". Added `MqttClientError::Backend(BackendError)` —
   additive on a `#[non_exhaustive]` enum. This is §11 constraint 4 finally
   being paid down, from the opposite direction.

**A divergence only the live A/B could find.** mqtt5's `Message` always owns a
defaulted `MessageProperties`; rumqttc hands back an `Option` and yields `None`
for a PUBLISH with no property block. Mapping theirs unconditionally to `Some`
made the public `meta.v5.is_some()` answer differently per backend **for the
same message**. Fixed in `e665725`. The general lesson: when a backend
represents "absent" as "present and empty", the facade must restore the
distinction, and no unit test will notice — this is the same class as the fork's
WebSocket bug in §11.

**Not carried into v0, deliberately:** TLS (a `compile_error!` on the
combination, pending `TlsConfig::Pem`, §8 #4), v3.1.1 (§6 #7 policy stands;
proving their untested path is its own work), shared subscriptions
(`Unsupported` at tier 1, with a matching backstop in `subscribe_raw`), and both
ack axes. `dup` is unavailable on their public `Message`, so it is reported as
`false` — a redelivery is indistinguishable from a first delivery here, which
matters once the ack axis opens.

## 10. rumqttc-next fork: structure recon (0.34.0-alpha, 2026-07-25)

Read from the published `.crate` archives, not docs.rs (which has no build for
this alpha). Relevant because `backend-rumqttc-next` is the first backend that can
enable the `DeferredAck` axis (§4) for real, and because migrating to it is the
cheapest available rehearsal of the trait extraction.

**The fork splits upstream's one crate into several:**

| Crate | Contents |
|---|---|
| `rumqttc-next` | facade — literally `pub use rumqttc_v5::*;`, nothing else |
| `rumqttc-v5-next` | v5 client; re-exports `mqttbytes::v5::*` + `mqttbytes::*` at the root |
| `rumqttc-v4-next` | v4 client; mirror-image, re-exports `mqttbytes::v4::*` |
| `rumqttc-core`, `mqttbytes-core` | shared transport / `QoS` / topic helpers |

So **there is no `::v5::` module** — the facade *is* v5. Since we support both
protocols (`protocol.rs` carries `V4(..)` and `V5(..)` arms), we need **two
dependencies**, not the facade.

**Path mapping is mechanical** (~20 sites, 10 files):

- `rumqttc::v5::{Event, EventLoop, ClientError, ConnectionError, MqttOptions, StateError}` → `rumqttc_v5_next::…`
- `rumqttc::v5::mqttbytes::QoS` → `rumqttc_v5_next::QoS` (root re-export; also `mqttbytes::QoS`)
- `rumqttc::v5::mqttbytes::v5::{Filter, PublishProperties, LastWill, …}` → `rumqttc_v5_next::…`
- root-level v4 paths (`rumqttc::{MqttOptions, EventLoop, ClientError, ConnectionError, ConnectReturnCode}`, `rumqttc::mqttbytes::v4::SubscribeReasonCode`) → `rumqttc_v4_next::…`

Because both crates mirror upstream's module shape, a private `mod rumqttc { … }`
shim can reproduce the old paths and keep the diff to one file — worth it for a
throwaway evaluation branch, **not** for the real migration (there the paths
should be spelled honestly, or better, hidden behind the backend trait).

**Signatures are where the real work is** — and Step 0 already paid for it: every
backend call lives in `core/src/backend/rumqttc/protocol.rs` (publish `:177`, subscribe
`:224`, subscribe_many `:231`, unsubscribe `:244`/`:248`, disconnect `:257`/`:261`).
Known breaks vs upstream: `publish<T, P>(topic, payload, options: PublishOptions)`
replaces `publish(topic, qos, retain, payload)`; `subscribe` is generic over
`F: Into<TopicFilter>`; new validated-topic types (`ValidatedTopic`,
`PublishTopic`, `IntoPublishPayload`) sit on the boundary.

**Capabilities the fork adds** (beyond the #1056/#1057 soundness fixes we filed):
`AckMode::{Automatic, Manual}` + `ManualAck` + `ack`/`prepare_ack`/`manual_ack`
with **runtime validation of ack packet ids** (rejects invalid and duplicate
acks); `*_tracked` publish/subscribe returning `notice` handles = the
outbound-ack-correlation axis; `SessionStore`/`PersistedAckMode` for the
persistent session that at-least-once depends on; `EventLoopDiagnostics`.
Feature names map ~1:1 to ours (`websocket`, `use-rustls`, `use-native-tls`,
`proxy`, `use-rustls-no-provider`); one difference: `use-rustls` now means
`use-rustls-aws-lc`, with an explicit `use-rustls-ring` alternative.

**Both ack axes exist in the v4 crate too — verified 2026-07-25 against the fork's
`main`.** `publish_tracked`/`try_publish_tracked` (`rumqttc-v4/src/client.rs:953,1050`),
`subscribe_tracked`/`unsubscribe_tracked` (`:1158,:1353`), `manual_ack`/`ManualAck`
(`:1082`), `AckMode::{Automatic,Manual}` + `set_ack_mode`
(`rumqttc-v4/src/lib.rs:126,1103`), and a full `rumqttc-v4/src/notice.rs`. This makes
the pair the intended capability testbed (§5): four combinations, {upstream, fork} ×
{v4, v5}, with genuinely different properties.

**But the two axes behave differently across protocols, and that asymmetry is the
whole point of §4b:**
- *Outbound-ack correlation* is **protocol-independent** — client-side packet-id
  bookkeeping, no v5 property involved. v5 only enriches the outcome with a reason code.
- *Deferred inbound ack* is **protocol-sensitive**: the withholding mechanism works on
  v3.1.1, but there is **no `receive_max` anywhere in the v4 crate** — v4 has no
  client-declared window — so on v4 it yields at-least-once processing with **no bound
  on outstanding messages**. §5a correction #2 (hard local backstop cap) is mandatory
  there, not merely prudent.

**Release-shape caveat — resolved by taking `0.33.3` instead (2026-07-26).**
`0.34.0-alpha` is a pre-release, and depending on it from a published release
pulls an alpha into every downstream. The fork has since cut a *stable* `0.33.3`
carrying both ack axes, so the implementation pins that and the caveat no longer
binds. `backend-rumqttc-next` stays opt-in anyway, for the MSRV reason (§2.8 of
the plan), not the pre-release one. What `0.34` adds on top and we forgo for now:
the `ClientError::InvalidRequest` split (see §11), `TopicAliasPolicy`'s changed
default (inert while `auto_topic_aliases` is `false`, which it is), and the
`0.34` API churn generally. The bump is a version change in
`[workspace.dependencies]` plus whatever `core/src/backend/rumqttc_next/` needs —
by construction nothing outside that module can be affected.

## 11. What the two-backend extraction proved (2026-07-26)

§5 step 1 is done: two backends, one seam, both green against a live broker.
This section records what the exercise *established*, as distinct from what it
built — the part that would otherwise have to be rediscovered in step 2.

**1. The seam held, and the one place it did not is a design finding, not a
patch.** `backend/api.rs` and `backend/event.rs` are byte-identical from before
the second backend to after it. Nothing outside `core/src/backend/` names a
backend crate — including test helpers and their *return types*, which is where
the leak had actually survived (§5 gate "after H"). But the neutral connection
target — `host` + `port` + `transport` as three independent fields — **does not
survive this backend.** Upstream keeps a single `broker_addr` string and reads a
ws URL straight out of it; the fork moved the WebSocket target into the *broker*
value (`Broker::websocket`), so `transport` alone can no longer say where to
connect. The lowering now decides both halves together (`BrokerPlan` beside
`TransportPlan`). **Carry into step 2: `ConnectionOptions`' connection target
wants to be one value, not three fields.**

**1a. "The public API is identical either way" is FALSE, and the three
exceptions are worth naming** — the first draft of this section (and of the
CHANGELOG and README entries) claimed identity; review refuted it.

- `mqtt_topic_engine::QoS`, publicly re-exported at `core/src/lib.rs:199`,
  carries `to_rumqttc()`, `to_rumqttc_v5()` and `From<rumqttc::QoS>` behind the
  engine's `rumqttc` feature, which rides on `backend-rumqttc` alone. So methods
  whose signatures literally name the backend crate appear and disappear with the
  backend — on a normal, semver-covered re-export, not on the escape hatch. This
  is the last documented v5-era API leak (CHANGELOG 0.3, "three documented
  exemptions") and it is now also a backend-visibility leak. **Step 2 inherits
  it: a third backend either grows a third pair of conversions in the engine or
  these come off the public surface.**
  **RESOLVED 2026-07-27 — neither, and the engine is not touched.** The leak is
  one line in `core/Cargo.toml:46`: `backend-rumqttc = ["dep:rumqttc",
  "mqtt-topic-engine/rumqttc"]`. Cut the feature link and add
  `core/src/backend/rumqttc/qos.rs`, mirroring the fork backend's already-shipped
  `rumqttc_next/qos.rs` (~35 lines of free functions — the orphan rule forbids
  `From` between two foreign types). Engine semver: **no change, no release**;
  the conversions stay available to standalone users who enable the feature
  themselves. Our semver: **breaking**, so 0.5.0, which is already breaking for
  the connection-target reshape (point 1 above); the conversions are un-enabled
  rather than removed, so a user restores them with one manifest line.
  Rejected: removing them from the engine (costs an engine major and a legitimate
  standalone interop feature to achieve what cutting one line achieves), and a
  third pair in the engine (that shape already failed once — the fork's unified
  `mqttbytes-core` QoS collapses the two `From` impls into a duplicate — and it
  would put mqtt5's semver, 0.35.1 → 0.38.0 in two weeks, inside a topic-matching
  crate's public contract).
  **Do this BEFORE the mqtt5 adapter**, or "just add a third pair" wins by
  inertia once the adapter is mid-flight. Rule it establishes: every backend's
  QoS mapping lives in `backend/<name>/qos.rs`, and adding a backend never
  touches the engine.
- `unstable::BackendOptions` differs in *shape*, not just in type — two variants
  over two crates on the fork, two over one crate upstream — and it is reachable
  from `ConnectionOptions::backend_tweak`. That is what the escape hatch exempts,
  so it is permitted; but permitted is not absent.
- Consequence for docs: docs.rs builds the default backend, so the fork's version
  of both surfaces is rendered nowhere. CI's separate `cargo doc` run for the
  fork is the only place it is even checked.

**1b. One live behavioural divergence on today's API.** A v4 PUBLISH whose topic
is not UTF-8: the fork hands the topic over as `Bytes`, so
`backend/rumqttc_next/protocol.rs` gates it and normalizes the failure to
`BackendEvent::Progress` — message dropped, connection survives. Upstream cannot
reach that path at all; it rejects the topic at decode and the connection fails.
Narrow (it takes a non-conforming broker), the fork's behaviour is the better
one, and neither is wrong — but "behaviourally equivalent" is not literally true,
and a facade that cannot express "message discarded" is the more interesting half
of that.

**2. The capability lattice earned its keep, and gained a variant doing so.**
Reporting the fork's ack axes as `NotImplementedByBackend` would have been
false — the fork *does* implement both — and would have erased the single
difference the pair exists to surface, so `UnsupportedReason` gained
`NotExposedByFacade`: the backend has it, our seam cannot reach it. That
distinction is internal (both map to the same public `CapabilityError`) but it is
the honest one, and it is what makes point 3 legible rather than invisible.

**3. What stayed unexercised, and why that is the accepted debt.** Both ack axes
the lattice declares are still **unconsumable**, and the fork proves it is our
seam and not the backend that blocks them: `publish_raw` returns `()` with no
slot for an outbound handle, and `BackendEvent::Message` carries no ack token, so
`*_tracked` / `Notice` and `set_manual_acks` / `ManualAck` have nowhere to land.
Adding those slots is precisely what step 2 (the mqtt5 adapter) is for — §2's
divergence 3 forbids freezing their shape around rumqttc. Likewise
**event-loop ownership** is untested by this pair by construction: both backends
are poll loops and reconnect stays ours, which is exactly why the pair was safe
to take first (§5) and exactly why it proves nothing about a backend that owns
its own reconnect.

**4. A facade-wide gap, surfaced by the port but not caused by it.** An invalid
topic and "the event loop is gone" arrive as the same `ClientError::Request`, and
`ClientOperationError` can only say `RequestChannelClosed` / `RequestChannelFull`
— so a caller publishing to an invalid topic is told the channel is closed. This
was first written up as a fork divergence; review refuted it — upstream 0.25.1
conflates identically (`client.rs:84-86`), so the gap is **live on the default
backend today**. Not fixed here: a new variant is public API and both backends
must agree on its meaning. `0.34` splits the fork half out as `InvalidRequest`,
so the eventual fix is cheap on that side and a facade decision on ours.

**5. Below the integration line, a backend can be wrong in a way no unit test
sees.** The WebSocket break in point 1 did not fail at construction — it failed
on every `poll()`, forever, flattened into a generic network error, because no
unit test opens a socket. It was found by code review, and the gate that would
have caught it (the full suite against a live broker, per backend) had no CI
equivalent: of nine integration files, CI ran two. CI now runs `--tests` per
backend. **The lesson for step 2 is procedural: a new backend is not "green"
until it has talked to a broker.**
