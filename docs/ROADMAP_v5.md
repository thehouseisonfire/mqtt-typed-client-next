# Roadmap — the v5 line

*What MQTT 5 support looks like today, and what is still ahead of it.*

> **The whole v5 line below shipped in [0.4.0](../CHANGELOG.md) on 2026-07-26.**
> Earlier revisions of this file described it as unreleased work sitting on
> `main`; that is no longer true. §1 is now a summary of what you get, and
> §2–§4 are the remaining backlog.

Companion docs: [ROADMAP.md](./ROADMAP.md) (the long-term vision across all
themes), [DESIGN_BACKEND_ABSTRACTION.md](./DESIGN_BACKEND_ABSTRACTION.md) (the
backend seam, which is where the ack track now lives),
[FUTURE_WORK_RESEARCH.md](./FUTURE_WORK_RESEARCH.md) (v5 / ack-correlation /
`no_std` research). The completed plans are in [archive/](./archive/).

## 1. Shipped in 0.4.0

The full entry with per-feature detail is the `[0.4.0]` section of
[CHANGELOG.md](../CHANGELOG.md); this is the map.

- **v5 connect** — `?protocol=5` / `ProtocolVersion::V5` on upstream
  `rumqttc::v5`. No MSRV or edition bump; MQTT 3.1.1 stays the default. Session
  expiry via `SessionPolicy::ResumeFor`.
- **Publish properties** — `publish_with(data, PublishOptions)`: per-publish
  QoS/retain, message expiry, user properties, content type, payload format,
  response topic, correlation data. A v5 property on a v4 connection is a typed
  `CapabilityError::RequiresV5`, never a silent drop.
- **Receive-side v5 metadata** — `Mqtt5Meta` on every message: user properties,
  correlation data, response topic, content type, subscription identifiers,
  payload format, message expiry.
- **Subscribe-side v5 knobs** — `with_no_local`, `with_retain_as_published`,
  `with_retain_handling` on the subscription builder. N local subscribers map to
  1 broker filter, so a divergent later subscriber gets
  `SubscriptionError::OptionsConflict` rather than a silent merge; options
  persist across reconnect.
- **Typed RPC** — `#[mqtt_topic("...", response = Reply)]` generates `call` /
  `call_with` / `responder`, plus `serve(handler)` and `serve_shared(group,
  handler)` for the push API. Correlation is application-level (v5
  `correlation_data` + a response-topic subscription), independent of the
  PUBACK-ack layer. v5-only; remote application errors ride
  `response = Result<Reply, MyError>`.
- **Shared subscriptions** — `.shared(group)` on the subscription builder plus
  the `ShareGroup` newtype. The `$share/<group>/` prefix is applied only at the
  backend boundary, so the topic engine stays `$share`-illiterate.
- **SUBACK rejection surfacing** — a broker-rejected subscription emits a
  connection-level `warn!` with the reason codes, on the initial subscribe and
  on resubscribe-after-reconnect. Not per-subscriber — that needs the ack track
  (§4).

The one breaking change of the cycle was on the publish path: publish returns
`Result<PublishReceipt, _>` (`#[must_use]`, `IntoFuture` via the nameable
`PublishReceiptFuture`), and `IncomingMessage` / `DecodeFailure` became
`#[non_exhaustive]` with `::new()`.

## 2. Deferred long tail (low priority, all additive)

- **Topic alias** — transparent bandwidth optimization; needs a per-connection
  alias registry on the publish path. Low user-facing value: correct without it,
  invisible with it. The `PublishOptions.topic_alias` field is reserved
  (`core/src/client/publish_options.rs`) with no setter.
- **Connect-side properties** (session expiry beyond `ResumeFor`, receive
  maximum, …) — medium value, additive anytime via `ConnectionOptions`. Note
  that `receive_maximum` has since acquired a second motive: it is a *gate* for
  the deferred-ack capability, not just a tuning knob
  (DESIGN_BACKEND_ABSTRACTION §4b).
- **Enhanced auth / flow control** — niche. Upstream v5 can *encode* an AUTH
  packet (`Packet::Auth` is written and sized) but cannot **decode** one:
  `PacketType` has no `Auth` variant, so `Packet::read` has no arm for packet
  type 15, and nothing in `v5/state.rs` or `v5/eventloop.rs` drives the exchange.
  So the gap is inbound, not outbound. Wait for a concrete user need.
- **RPC follow-ups not built** — `call_to` / per-call pattern override
  (low-medium value; the RPC analogue of publish-side `with_pattern`), and
  streaming / multi-response (low: one reply per request covers the vast
  majority of RPC, server-streaming is a different model). The rest of the
  original follow-up list — `serve`, load-balanced responder groups, and the
  server-side execution timeout (`ServeOptions::handler_timeout`) — shipped in
  0.4.0.

## 3. Serializer strategy (deferred; still on bincode)

Surfaced while designing RPC interop (`DESIGN_RPC.md` §10), investigated
2026-07-11, then deferred: `bincode` stays the default and this is revisited as
the last item. Ten serializers ship today — the eight feature-gated ones
(`bincode`, `json`, `messagepack`, `cbor`, `postcard`, `protobuf`, `ron`,
`flexbuffers`) plus `TextSerializer` and `RawBytesSerializer`, which are always
available.

**Trigger (real, not urgent):** `bincode` is unmaintained. Upstream development
ceased after a doxxing/harassment incident; no further crates.io releases, repo
moved off GitHub, marked unmaintained on lib.rs. It is in the default feature set
at both levels (root `default = [.., "bincode", ..]`, core
`default = [.., "bincode-serializer", ..]`). The `2.0.1` crate still compiles and
works, so this is a slow-moving risk.

**Why deferred — two findings that killed the original plan:**

- **There is no zero-break replacement for the default.** `bincode`'s
  `Encode`/`Decode` derives are unique to it, so any other serializer needs
  different derives on user types (serde's, or wincode's). Changing the default
  is always a breaking change.
- **`wincode` is not the clean successor it looked like.** It needs its own
  derives (`SchemaWrite`/`SchemaRead`, behind an opt-in `derive` feature), not
  serde's and not bincode's. Its "bincode compatibility" is with bincode's
  *serde* wire, not our native bincode 2.0 (`encode_to_vec` + default
  `Configuration`). Its `DefaultConfig` also refuses large dynamic structures by
  default (safe-preallocation), a real footgun for variable-size MQTT payloads.
  It is fundamentally a niche zero-copy format for POD-heavy types, and
  `postcard` already fills the maintained-compact-binary niche. **Rejected.**

**Likely shape when revisited:** keep `bincode` as the default but add a note
pointing users at `postcard` (maintained compact binary) and the serde-based
options (`json`/`messagepack`/`cbor`) for interop; optionally move the default to
a serde-based serializer as a deliberate, loudly-documented breaking change; plus
a "choosing a serializer" guide. No `wincode`.

## 4. The ack track — no longer blocked on a dependency, blocked on our own seam

Historically this waited on the `rumqttc-next` fork reaching crates.io. **That
blocker is gone:** the fork published, 0.4.0 shipped the backend seam
(`MqttBackend` + the capability lattice), and `backend-rumqttc-next` is a real
second implementation behind an experimental feature.

What still blocks the three deliverables is now **our own facade**, which is a
more tractable problem. The fork exposes both ack axes — `*_tracked` plus
`PublishNotice`/`SubscribeNotice` for outbound correlation, `set_manual_acks`
plus `ManualAck` for deferred inbound acks — and `mqtt5` 0.38.0 ships a
TLA+-checked `AckToken`. But `MqttBackend::publish_raw` returns `()` with nowhere
to put a handle, and `BackendEvent::Message` has no ack-token slot. So the fork
backend reports both axes as `UnsupportedReason::NotExposedByFacade`
(`core/src/backend/rumqttc_next/protocol.rs`) — a statement about us, not about
it. Opening those two signatures is
[DESIGN_BACKEND_ABSTRACTION.md](./DESIGN_BACKEND_ABSTRACTION.md) §5 step 2.

The three deliverables, unchanged:

- **Addressable ack correlation** — `PublishReceipt` resolving on the real PUBACK
  (QoS 1/2) instead of immediately at enqueue.
- **Per-subscriber `SubscriptionGranted`/`SubscriptionLost` delivery** —
  correlating a SUBACK back to the `subscribe()` call that caused it. Today's
  surfacing is a connection-level `warn!` only.
- **QoS-downgrade detection** — needs the same request correlation.

All three land **additively**: the reserved slots already fix their shape —
`PublishReceipt`'s `IntoFuture` with the nameable `PublishReceiptFuture` (innards
free to switch from immediate to oneshot-awaiting), the reserved
`ReceiveEvent::SubscriptionGranted`/`SubscriptionLost` variants, and the
`SubscriptionGrant`/`SubscriptionLoss`/`SubReasonCode` types.
