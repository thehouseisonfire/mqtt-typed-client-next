# 0.4 Plan

> **ARCHIVED — 0.4.0 shipped 2026-07-26**, and it shipped considerably more than
> this scope note plans: typed RPC, `serve`/`serve_shared`, `$share`, subscribe
> options and the backend seam all landed in the same release. The design of
> record for the released shapes is [PLAN_0.4_FOUNDATION.md](./PLAN_0.4_FOUNDATION.md).

*Reordered 2026-07-10. **0.4 = MQTT 5 protocol support on UPSTREAM `rumqttc::v5`**
(already in the 0.3 dependency tree — rumqttc 0.25.1, edition 2021 / MSRV 1.64, no
bump), **not** the `-next` fork. The detailed forward-proof type/API design lives in
[PLAN_0.4_FOUNDATION.md](./PLAN_0.4_FOUNDATION.md) — this file is the scope/ordering
plan; the foundation doc is the design of record.*

## The reorder (why this replaces the old fork-first plan)

The old 0.4 plan gated everything on swapping to `rumqttc-v4-next` (a fork, blocked on
a single pseudonymous maintainer publishing to crates.io). Verified 2026-07-10: upstream
`rumqttc::v5` (`lib.rs:113`) is a near-complete MQTT-5 **protocol** implementation whose
reconnect/state machine is structurally identical to upstream v4 (the most-used Rust
MQTT client) — so it ships at v4-parity reliability with zero dependency/MSRV cost. The
one thing it does NOT give is **addressable ack correlation**: `subscribe()`/`publish()`
return `Ok(())` with no pkid (`v5/client.rs:113-125,268-279`), exactly like v4. The
ecosystem lives without that.

So 0.4 splits into two independent tracks:

- **Track A (this release): MQTT 5 protocol on upstream v5.** Unblocked; a big
  user-visible feature; the 0.3 facade was built for it (`MessageMeta.v5`,
  `ProtocolVersion`, v5-superset reason-code enum, `?protocol=`).
- **Track B (post-0.4, backend-gated): addressable ack correlation** (§"Ack track"
  below). Deferred, not a blocker, and the 0.4 foundation reserves every slot it needs
  so it lands with **no semver break**.

**Public API = Design A** (`research/DUAL_PROTOCOL_API_DESIGN_2026.md:9-14`): one unified
surface, protocol chosen at connect, internal `enum BackendClient { V4, V5 }`, no
protocol type-parameter, no split public modules, `#[mqtt_topic]` macro stays
protocol-agnostic. Because upstream ships both protocols inside ONE crate, there is no
diamond-dependency risk and `BackendClient` is a runtime enum with no cargo gate (see
FOUNDATION §0).

**Backend-neutral constraint (locked):** the public surface must not leak
`rumqttc`/`rumqttc-v5` types. This protects both the v4/v5 split now and the eventual
ack-track backend swap later. This is why §1 de-leak shipped first in 0.3.

## A. Backend enum + v5 protocol (the foundation)

The full design — `BackendClient`/`BackendEvent`, `PublishOptions`, generated
`publish_with`, `Mqtt5Meta` fill, `PublishReceipt`, `SubscribeOptions`, capability
errors, v5 session semantics, the subscribe-grant channel, and `#[non_exhaustive]`
receive structs — is specified in **[PLAN_0.4_FOUNDATION.md](./PLAN_0.4_FOUNDATION.md)**
(10 forward-proof points, design→critic done, verdict SOUND). Highlights:

- No MSRV/edition bump; same `rumqttc` crate, same features, no new transitive tree.
- One deliberate macro break: generated `publish()` return `Result<(), _>` →
  `Result<PublishReceipt, _>` + additive `publish_with(opts)`. This is the *sole*
  `macros/` change in 0.4.
- Every deferred feature (RPC, shared-subs, ack-track, profiles) lands additively —
  proven point-by-point in the foundation doc.

## 3a. SubAck reason-code surfacing — non-addressable (in 0.4)

Stop dropping `SubAck.return_codes`. Upstream v5 pushes the whole packet onto the event
queue (`v5/state.rs:206`), so the poller observes
`Event::Incoming(SubAck { pkid, return_codes, properties })`; `SubscribeReasonCode`
carries the full v5 set (`v5/mqttbytes/v5/suback.rs:81-94`). Surface "broker rejected /
downgraded a subscription (with reason codes)" — on **both** the initial `subscribe()`
and the reconnect-resubscribe path (they hit the same `Incoming(SubAck)`; there is no
separate reconnect code path).

**Non-addressable at this layer.** SubAck carries pkid + codes but not the topic filters,
and the subscribe pkid is not soundly correlatable under load (`v5/state.rs:595,614`
share the publish pkid counter with no cross-check — the "subscribe pkid reuse" hazard).
So 0.4 surfaces this as a **connection-level** event/log, not per-subscriber. Addressable
per-subscriber delivery is §3b.

## 3b. Addressable ack surfacing → Ack track (deferred)

- `subscribe()` → granted QoS, and `publish()` → PUBACK/PUBCOMP future, correlated to the
  specific subscriber/message. Requires the tracked-notice backend
  (`subscribe_tracked`/`publish_tracked` returning a notice that correlates the ack
  itself). See §"Ack track".
- **Forward-proofed in the foundation:** the reserved `PublishReceipt` (FOUNDATION §5)
  and `ReceiveEvent::{SubscriptionGranted,SubscriptionLost}` variants (FOUNDATION §9)
  fill in with real reason codes when the backend lands — no signature change.

## 2c. Resubscribe-failure surfacing — re-scoped

**The real reconnect gap.** After a session-less reconnect we call `resubscribe_all()`,
but its result is invisible (`subscription_manager.rs:489-521`, `async_client.rs:153-158`
— re-verify line numbers against the current tree). Three stacked defects:

1. **The `Ok` arm is a lie.** `client.subscribe().await == Ok(_)` means "enqueued", not
   "broker accepted". A broker that rejects (SUBACK `0x80`) or downgrades QoS still
   produces `Ok`. Fixed by §3a (SubAck surfacing on the reconnect path).
2. **The error carries no data.** `failed_topics` is collected then discarded.
3. **Nobody consumes it.** `async_client.rs` does `.inspect_err(error!)` and continues —
   no retry, no state change, no notification. An affected `Subscriber<T>` looks healthy
   and never receives another message.

**0.4 deliverable (upstream v5, non-addressable):** (i) stop silently continuing after
`resubscribe_all()`; (ii) surface a **connection-level** "subscription(s) rejected/
downgraded on reconnect, reasons: […]" event/log, via §3a.

**Deferred to the ack track (addressable):** per-subscriber
`ReceiveEvent::SubscriptionLost { reason }` delivered to exactly the affected
`Subscriber<T>` — the variant is already reserved (FOUNDATION §9). Its mechanical
prerequisite (`get_topics_for_resubscribe()` returning subscriber-id reverse-mapping,
`mqtt-topic-engine/src/topic_router.rs` — touches the standalone engine → version bump)
is an ack-track task, not a 0.4 one.

## Ack track (post-0.4): backend switch to a tracked-notice backend

*Formerly the fork-first §6. Re-scoped: this is Track B, deferred, and no longer gates
MQTT 5. Upstream v5 already answers the "publish mid-outage" question at v4 reliability
(FOUNDATION §1 / research Q1); the tracked backend is needed only for addressable
**confirmation**, not baseline reliability.*

- **Backend:** `rumqttc-v4-next`/`-v5-next` (the fork, `subscribe_tracked`/
  `publish_tracked` + typed `SubAckFailure`) or the `mqtt5` crate. Audited:
  `research/RUMQTTC_NEXT_AUDIT_2026.md` (verdict adopt-with-mitigations),
  `research/MQTT5_CRATE_EVALUATION_2026.md` (mqtt5 = experimental opt-in only).
- **Hard blocker:** a crates.io release carrying the fork's `[Unreleased]` tracked-notice
  work — `cargo` forbids publishing a crate with a git dependency. Until then 0.4-B
  cannot publish against it.
- **How it plugs in:** an **additive third `BackendClient` arm** behind a `backend-tracked`
  feature, filling the reserved `BackendEvent::AckNotice` / `PublishReceipt::Tracked` /
  `ReceiveEvent::{SubscriptionGranted,SubscriptionLost}` slots. No public type changes
  (FOUNDATION §1c/§5c/§9c). Default backend stays upstream.
- **Mitigations** (from the audit): pin an audited git rev, treat every upgrade as a
  supply-chain event (diff `state.rs`/`eventloop.rs`), keep the backend 100% behind the
  facade (done in 0.3), Apache-2.0 vendoring contingency if the maintainer vanishes.
- **Fallbacks if eagle never publishes** (bus factor 1): (a) own-publish the fork under
  our crate name (cheapest, keeps our API, Apache-2.0 verified) ≫ (b) migrate to `mqtt5`
  (full rewrite, swaps one bus-factor-1 dep for another, but IS on crates.io). Full
  multi-backend trait abstraction = premature.

## Order of work (0.4, Track A)

1. `BackendClient` enum + config converters (`to_backend_v5`) + error/QoS `From` impls +
   capability-error mechanism (FOUNDATION §1/§7/§8). Backend-neutral facade already in 0.3.
2. v5 event-loop normalization → `BackendEvent`; populate `Mqtt5Meta` (FOUNDATION §1/§4).
3. Publish path: `PublishOptions` + generated `publish_with` + `PublishReceipt`
   (synthesized `Success`) (FOUNDATION §2/§3/§5). Add `#[non_exhaustive]` + `::new` to
   `IncomingMessage`/`DecodeFailure` (FOUNDATION §10).
4. Subscribe path: `SubscribeOptions` slot; reserve the `ReceiveEvent` grant variants +
   `SubReasonCode` types (FOUNDATION §6/§9).
5. §3a + §2c-minimal: non-addressable SubAck reason-code surfacing (initial + reconnect)
   via `Event::Incoming(SubAck)`.
6. Ship 0.4.

**Ack track (post-0.4, separate):** fork/mqtt5 backend on crates.io → third
`BackendClient` arm → `subscribe_tracked`/`publish_tracked` → fill the reserved slots
(addressable `SubscriptionLost`, publish ack-future, granted QoS).

## Documented "not in 0.4"

- **Enhanced AUTH exchange (AUTH packet, SCRAM/JWT).** Upstream v5 is decode-only: the
  `Auth` struct exists but `Request` has no `Auth` variant and an incoming AUTH tears the
  connection down (`v5/state.rs:219-222`). Only CONNECT-time `authentication_method`/
  `authentication_data` work. Document as unsupported; reject early at config time via the
  capability-error mechanism (FOUNDATION §7).
- **Addressable ack correlation** — the ack track (§3b, above).
- **Additive v5 features left reserved** (fields/slots present, not wired): topic-alias
  management as a knob, per-filter subscribe options (no_local, retain-as-published,
  retain-handling, subscription-id, `$share`), profiles, `Topic`/`TopicFilter` split,
  subscription-id fast-dispatch, AsyncAPI export. RPC (`#[mqtt_rpc]`) is a separate 0.5+
  track — the foundation reserves its hooks (`response_topic`/`correlation_data` on both
  send and receive) so it lands with no core change.

## Open items (external)

- eagle's response to mqtt-typed-client-next#1 (fork crates.io-release timeline). Pinged
  2026-07-10; answered our upstream #1056/#1057 but not the coordination issue. **No
  longer 0.4-blocking** — it gates only Track B.
- Fallback ladder above if the coordination stalls.
- LabOverWire/mqtt-lib#100 RESOLVED (broker gated behind `broker` feature, mqtt5 0.36.0)
  — positive signal for mqtt5 as a Track-B opt-in backend.
