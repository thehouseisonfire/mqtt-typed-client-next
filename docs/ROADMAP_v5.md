# Roadmap — the v5 line

*What MQTT 5 support looks like today, and what is still ahead of it.*

> **The whole v5 line below shipped in [0.4.0](../CHANGELOG.md) on 2026-07-26.**
> Earlier revisions of this file described it as unreleased work sitting on
> `main`; that is no longer true. §1 is now a summary of what you get, and
> §2–§4 are the remaining backlog.

Companion docs: [ROADMAP.md](./ROADMAP.md) (the long-term vision across all
themes), [DESIGN_BACKEND_ABSTRACTION.md](./DESIGN_BACKEND_ABSTRACTION.md) (historical backend design),
[FUTURE_WORK_RESEARCH.md](./FUTURE_WORK_RESEARCH.md) (v5 / ack-correlation /
`no_std` research). The completed plans are in [archive/](./archive/).

## 1. Shipped in 0.4.0

The full entry with per-feature detail is the `[0.4.0]` section of
[CHANGELOG.md](../CHANGELOG.md); this is the map.

- **v5 connect** — `?protocol=5` / `ProtocolVersion::V5` on rumqttc-next.
  MQTT 3.1.1 stays the default. Set session expiry via
  `SessionPolicy::ResumeFor`.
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

## 3. Serializer strategy

Wincode replaces Bincode 2 as the default binary serializer. The
[migration guide](../README.md#migrating-from-bincode-2) covers feature names,
derives, configuration and the change in integer encoding.

## 4. Acknowledgement tracking

rumqttc-next supports tracked operations and manual acknowledgements.
The client uses publish notices to drain before disconnect and tracks
SUBACKs during subscription setup and restoration. Future work includes
carrying manual acknowledgement tokens in `BackendEvent::Message` and
exposing the following outcomes to application code.

- **Addressable ack correlation** — `PublishReceipt` resolving on the real PUBACK
  (QoS 1/2) instead of immediately at enqueue.
- **Per-subscriber `SubscriptionGranted`/`SubscriptionLost` delivery** —
  reporting later changes to active subscriptions through the message stream.
- **QoS-downgrade detection** — needs the same request correlation.

All three land **additively**: the reserved slots already fix their shape —
`PublishReceipt`'s `IntoFuture` with the nameable `PublishReceiptFuture` (innards
free to switch from immediate to oneshot-awaiting), the reserved
`ReceiveEvent::SubscriptionGranted`/`SubscriptionLost` variants, and the
`SubscriptionGrant`/`SubscriptionLoss`/`SubReasonCode` types.
