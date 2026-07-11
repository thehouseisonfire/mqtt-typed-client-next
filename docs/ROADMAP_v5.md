# Roadmap — the v5 line (post-0.3)

*Live roadmap for the MQTT 5 work sitting unreleased on `main`. Companion docs:
[PLAN_0.4_IMPL.md](./PLAN_0.4_IMPL.md) (historical implementation record of
Steps 1–5), [PLAN_0.4_FOUNDATION.md](./PLAN_0.4_FOUNDATION.md) (the frozen
forward-proof design), [FUTURE_WORK_RESEARCH.md](./FUTURE_WORK_RESEARCH.md)
(v5 / ack-correlation / no_std research, incl. the fork analysis). Internal
working doc; `docs/` is excluded from the published package.*

## 1. Status — DONE on `main`, UNRELEASED

Track A (MQTT 5 on upstream `rumqttc::v5`) code Steps 1–5 are implemented,
committed, and reviewed. Per `CHANGELOG.md [Unreleased]`:

- **v5 connect** — `?protocol=5` / `ProtocolVersion::V5`; no MSRV or edition
  bump; MQTT 3.1.1 stays the default. Session expiry via `SessionPolicy::ResumeFor`.
- **Publish properties** — `publish_with(data, PublishOptions)` (hand-written +
  generated + typed-client wrappers): per-publish QoS/retain, message expiry,
  user properties, content type, payload format, response topic, correlation
  data. v5 props on a v4 connection error with `CapabilityError::RequiresV5`,
  never silently dropped.
- **Receive-side v5 metadata** — `Mqtt5Meta` on every received message (user
  properties, correlation data, response topic, content type, subscription
  identifiers, payload format, message expiry).
- **The one breaking change** — publish returns `Result<PublishReceipt, _>`
  (`#[must_use]`, `IntoFuture` with a nameable `PublishReceiptFuture`);
  `IncomingMessage`/`DecodeFailure` now `#[non_exhaustive]` with `::new()`.
- **Reserved slots (present, not wired)** — `SubscribeOptions`/`RetainHandling`
  (no setter ships; `build_v5_filter` already maps every field),
  `ReceiveEvent::SubscriptionGranted`/`SubscriptionLost` + the
  `SubscriptionGrant`/`SubscriptionLoss`/`SubReasonCode` types.
- **SUBACK rejection surfacing** — broker-rejected subscriptions now emit a
  connection-level `warn!` with the reason codes (initial subscribe and
  resubscribe-after-reconnect). Not per-subscriber, no API change.

Step 6 (the release itself) is **deferred** — see next section.

## 2. Strategic decision — no thin 0.4 now; build to a v5+RPC launch

**Decision (2026-07-11, with the maintainer):** do NOT release the current
state as 0.4. Keep building on the v5 line and release when the story is
launch-worthy: *"MQTT 5, fully typed, with RPC."*

Rationale:

1. **0.3 shipped ~24h ago.** Daily releases carry no signal; a release should
   land when there is a story to tell, not when a step completes.
2. **Waiting accrues zero breaking-debt.** The forward-proofing (private-field
   options structs, `#[non_exhaustive]` enums, reserved `ReceiveEvent`
   variants, the nameable `PublishReceiptFuture`) makes every remaining
   non-ack v5 feature ADDITIVE. There is no semver pressure to cut now.
3. **The current state is a foundation, not a launch.** v5 connect + publish
   properties without a single v5 example and without the flagship
   (request/response) is a weak headline; the same code under a "typed MQTT 5
   with RPC" release is a strong one.

## 3. Next, in priority order

### 3a. v5 examples

- **Value:** high — NONE of the 13 shipped examples exercise v5 today (all are
  v4-era); "v5 support" is not credible without at least one runnable example.
- **Cost:** low. **Blocked:** no. **Additive:** yes (examples only).
- **Scope:** example(s) covering connect with `?protocol=5`,
  `publish_with`/`PublishOptions` v5 properties (user properties, content
  type, correlation data), and reading `Mqtt5Meta` on receive.

### 3b. Subscribe-side v5 knobs

- **Value:** medium — `no_local`, `retain_as_published`, `retain_handling` are
  the standard v5 subscription controls users will ask for.
- **Cost:** low-to-medium — the wire path already maps every field
  (`SubscribeOptions::build_v5_filter`); the work is builder setters plus the
  rules they were withheld for.
- **Blocked:** no. **Additive:** yes (setters on private-field structs).
- **Scope:** activate the setters; specify the option-merge rules first.
- **Open question:** merge semantics — per-topic-struct default vs
  per-`subscribe()` override (which wins, how they combine). This is the reason
  the setters were withheld; write the rules before wiring.

### 3c. RPC — typed request/response (the FLAGSHIP)

- **Value:** high — the launch headline. Typed request/response over MQTT 5
  is the feature that distinguishes the release.
- **Cost:** high — needs its own ergonomics design (a separate design doc,
  still pending): request handles, timeouts, response-topic lifecycle,
  concurrent in-flight requests.
- **Blocked:** NO — and this is important. RPC correlation is
  **application-level** (v5 `correlation_data` + a response-topic
  subscription), NOT the MQTT PUBACK-ack layer. It does not wait on the
  fork/Track B. The wire primitives (`response_topic`, `correlation_data` on
  both `PublishOptions` and `Mqtt5Meta`) already shipped.
- **Additive:** yes (new API surface only).
- **Scope:** design doc first, then implementation.
- **Open question:** v5-only, or a degraded v4 mode (e.g. correlation id in
  the payload/topic)? Record the decision in the design doc.

### 3d. Shared subscriptions (`$share`) — optional

- **Value:** medium — standard v5 load-balancing; a natural fit for the
  topic-struct model.
- **Cost:** medium — `$share/<group>/` is a topic-path rewrite plus routing
  awareness, not a `Filter` field (see the `subscribe_options.rs` module note).
- **Blocked:** no. **Additive:** yes.
- **Scope:** a share-group knob that prefixes the subscribe filter while
  routing/matching still keys on the bare topic.

## 4. Deferred long tail (low priority, all additive)

- **Topic alias** — transparent bandwidth optimization; needs a per-connection
  alias registry on the publish path. Low user-facing value: correct without
  it, invisible with it. (`PublishOptions.topic_alias` field is already
  reserved.)
- **Connect-side properties** (session expiry beyond `ResumeFor`, receive
  maximum, …) — medium value, additive anytime via `ConnectionOptions`; no
  reason to front-load.
- **Enhanced auth / flow control** — niche; wait for a concrete user need.

## 4b. Serializer strategy (bincode deprecation, wincode default)

Independent of the v5 line but surfaced while designing RPC interop
(`DESIGN_RPC.md` §10). We already ship eight serializers (`bincode`, `json`,
`messagepack`, `cbor`, `postcard`, `ron`, `flexbuffers`, `protobuf`); this is a
re-defaulting, not new format support (except adding `wincode`).

**Trigger:** `bincode` is unmaintained. Upstream development ceased after a
doxxing/harassment incident; no further crates.io releases, repo moved off
GitHub, marked unmaintained on lib.rs. It currently sits in our DEFAULT features
(root `default = [.., "bincode", ..]`, core `default = ["bincode-serializer", ..]`).

**Decisions:**

- **New default: `wincode`.** It is byte-compatible with bincode's default
  config (anza-xyz, actively maintained), so switching the default is a
  **zero wire-break** for anyone on the bincode default and removes the
  maintenance risk in one move. This is why wincode beats a JSON default here: a
  JSON default would be a silent runtime wire-break for existing deployments.
- **`bincode`: keep, deprecate, drop from default.** The `2.0.1` crate still
  compiles and works; removing it would strand users with bincode-encoded data
  at rest or deployed. Keep the opt-in feature, remove it from the default set,
  add a deprecation note pointing to `wincode` (drop-in, same wire) and
  `postcard`/`json` for new code.
- **Examples/showcase: lead with `json`** (readable, language-neutral, shows
  interop). Keep one binary-serializer example so the "go fast/compact" path
  stays visible.
- **`postcard`: position as the `no_std`/compact binary option** (already
  supported; aligns with the no_std direction in FUTURE_WORK_RESEARCH).

**Work items:**

- Add a `wincode` serializer feature + `MessageSerializer` impl.
- Re-default features (root + core); loud CHANGELOG note even though wincode
  keeps the wire (document the dependency change and the deprecation).
- Deprecation note on the `bincode` feature.
- A "choosing a serializer" guide (docs): decision table over the two axes
  interop (json/messagepack/cbor) vs performance/no_std (wincode/postcard),
  plus the maintenance note. Answers the most common newcomer question.

Additive and independent of RPC; RPC inherits whatever serializer a topic uses.

## 5. Blocked — Track B (the ack track)

Waits on adopting the **rumqttc-next** fork (bytebeamio/rumqtt#1029; verified
adopt-with-mitigations in FUTURE_WORK_RESEARCH §2 — do not write our own
fork). Until that backend lands:

- **Addressable ack correlation** — `PublishReceipt` resolving on the real
  PUBACK (QoS 1/2) instead of immediately at enqueue.
- **Per-subscriber `SubscriptionGranted`/`SubscriptionLost` delivery** —
  correlating a SUBACK back to the `subscribe()` call that caused it (today's
  surfacing is a connection-level `warn!` only).
- **QoS-downgrade detection** — requires the same request correlation.

All three land **additively**: the reserved slots already fix their shape —
`PublishReceipt`'s `IntoFuture` with the nameable `PublishReceiptFuture`
(innards free to switch from immediate to oneshot-awaiting), the reserved
`ReceiveEvent::SubscriptionGranted`/`SubscriptionLost` variants, and the
`SubscriptionGrant`/`SubscriptionLoss`/`SubReasonCode` types.

## 6. Versioning note

The v5 code sits unreleased on `main`. There is no rush to number it — the
`[Unreleased]` changelog section is the ledger. Cut the release (whatever
number it carries then) when the v5+RPC story is complete: v5 examples,
subscribe knobs, and typed request/response.
