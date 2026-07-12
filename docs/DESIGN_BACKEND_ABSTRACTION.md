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

**Capabilities are multi-axis; there is NO `mqtt5 ⊇ rumqttc`.** Two independent
ack axes, each supported by a *different* backend today:

| Capability | rumqttc | mqtt5 |
|---|---|---|
| Outbound-ack correlation (future resolves on PUBACK for a specific publish) | ❌ | ✅ |
| Manual inbound ack (`set_manual_acks`; you PUBACK after processing) | ✅ | ❌ |

Manual inbound ack is the primitive at-least-once processing + source-level
backpressure need: PUBACK only fires after your handler succeeds, so a crash
mid-processing means the broker redelivers instead of silently dropping.

Model each axis as its own marker sub-trait; gate each ack-dependent API on its
own axis:

```rust
pub trait OutboundAckCorrelation: MqttBackend {
    async fn publish_awaiting_ack(&self, /*…*/) -> Result<PublishOutcome, Self::Error>;
}
pub trait ManualInboundAck: MqttBackend {
    fn ack(&self, msg: &InboundRef) -> Result<(), Self::Error>;
}

// API appears only when the SELECTED backend implements the axis:
impl<F> MqttClient<F> where ActiveBackend: OutboundAckCorrelation { /* pub fn … */ }
impl<F> MqttClient<F> where ActiveBackend: ManualInboundAck      { /* pub fn … */ }
```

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

## 5. Sequencing

0. **Neutralize the internal wire types** (prerequisite; mechanical; independently
   shippable). `PublishPropsWire`, `build_v5_filter`, send-side properties → mirror
   the neutral `Mqtt5Meta`. Move the v4-capability check off the rumqttc type.
1. **Prototype the mqtt5 event-loop adapter** (§6 #1) — validate that
   `poll() -> BackendEvent` is the right LCD before freezing the trait.
2. **Extract `MqttBackend`/`MqttEventSource`/`MqttBackendFactory`**, rumqttc as the
   sole impl, no behavior change.
3. **Add `backend-mqtt5` impl + capability markers** (§4).
4. **no_std runtime abstraction** — much later, separate (§7).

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
3. **Are the two ack axes both first-class now,** or is manual-inbound-ack deferred
   while only outbound-ack correlation ships with mqtt5?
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

**Upstream asks, ordered by value-per-friction:**
1. Make `subscribe_with_options_raw` (`Fn(PublishPacket)`, `client/mod.rs:506`)
   **public** — trivial visibility change; removes the `to_vec` copy, gives full
   `Properties` + zero-copy `Bytes`.
2. A **public low-level inbound-PUBLISH stream** bypassing `CallbackManager` —
   the strategic ask. Eliminates double routing AND lets us do manual acks +
   our own bounded backpressure. Seam is one line (`handlers.rs:150`); the
   architecture is cleanly layered (decoded packets, control-plane already split
   off before dispatch), so it looks cheap.
3. If #2 is too big: a **manual-ack opt-in** + a **bounded dispatch** knob.

Author is very responsive (issue #100 → PR #101 merged same day, 2026-07-09);
no existing issues on manual acks or low-level access — we'd be first.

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
