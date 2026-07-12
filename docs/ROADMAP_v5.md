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

### 3a. v5 examples — DONE (unreleased)

- **Status:** DONE. `examples/011_rpc_request_response.rs` (RPC) and
  `examples/012_mqtt5_properties.rs` (plain v5: connect `?protocol=5`,
  `publish_with`/`PublishOptions` user properties + content type +
  message-expiry, reading `Mqtt5Meta` on receive) both run end-to-end vs the
  broker. Subscription identifiers show empty until §3b activates the
  subscribe-side knobs.
- **Value:** high — "v5 support" is not credible without a runnable example.
- **Cost:** low. **Blocked:** no. **Additive:** yes (examples only).

### 3b. Subscribe-side v5 knobs — DONE (unreleased)

- **Status:** DONE. `with_no_local` / `with_retain_as_published` /
  `with_retain_handling` on the subscription builder. Design +
  adversarial critic → `docs/DESIGN_SUBSCRIBE_OPTIONS.md`; implemented in 6
  green commits with unit + broker-integration tests and
  `examples/013_subscribe_options.rs`.
- **Merge rule (the withheld question, resolved):** reject-conflict, NOT a
  per-struct-vs-per-subscribe merge. The real multiplicity is N local
  subscribers → 1 broker filter; the first establishes the filter's canonical
  options and a divergent later subscriber gets `SubscriptionError::
  OptionsConflict` (equal/default coexist). v4 fail-fasts with
  `CapabilityError::RequiresV5`; options persist across reconnect via a
  core-side per-pattern store (the engine stays protocol-agnostic).
- **Value:** medium — the standard v5 subscription controls. **Blocked:** no.
  **Additive:** yes (plus `SubscriptionError` → `#[non_exhaustive]` in this
  window).

### 3c. RPC — typed request/response (the FLAGSHIP) — DONE (unreleased)

- **Status:** IMPLEMENTED on `main`, unreleased. Design `docs/DESIGN_RPC.md`,
  plan `docs/PLAN_RPC_IMPL.md` (7 steps, two adversarial code reviews, no
  blockers). `#[mqtt_topic("...", response = Reply)]` generates `call` /
  `call_with` / `responder`; `client.rpc()` → `rpc.foo().call(..)` caller
  facade, `client.foo().responder()` responder facade. Core in
  `core/src/client/rpc/`. Verified end-to-end vs broker
  (`examples/011_rpc_request_response.rs`).
- **Value:** high — the launch headline. Typed request/response over MQTT 5
  is the feature that distinguishes the release.
- **Blocked:** NO — RPC correlation is **application-level** (v5
  `correlation_data` + a response-topic subscription), NOT the MQTT PUBACK-ack
  layer, so it never waited on the fork/Track B.
- **Additive:** yes (new API surface only).
- **Decided:** v5-only in the first release (fail-fast
  `CapabilityError::RequiresV5`); a v4 payload-envelope mode is additive if ever
  wanted. Remote application errors via `response = Result<Reply, MyError>`.
  Plain publish/subscribe suppressed under `response =` (silent-no-correlation
  footgun); `publisher`/`subscriber` flags re-add each side.
- **Deferred follow-ups** (design §8), ranked by user value:
  - **`serve(handler)` — high.** Today a responder is a hand-written loop
    (`receive().await` → handle → `reply()`); `serve(|req| async {…})` removes
    the boilerplate for the archetypal "service that answers requests". The
    strongest standalone candidate; additive.
  - **Load-balanced responder groups — medium, `$share`-gated.** N responder
    instances sharing the request load. Its value only unlocks once shared
    subscriptions (§3d) land, so §3d comes first; then `serve` + groups together
    tell the full "typed RPC service that scales to N instances" launch story.
  - **Server-side execution timeout — medium.** Guards a responder from a
    hung handler; a natural companion to `serve` (a user can also wrap the
    handler in `tokio::time::timeout` by hand).
  - **`call_to` / pattern-override — low-medium.** Per-call runtime topic
    override (the RPC analogue of publish-side `with_pattern`); narrower use.
  - **Streaming / multi-response — low.** One reply per request covers the
    vast majority of RPC; server-streaming is a different model, niche, costly.

### 3d. Shared subscriptions (`$share`) — DONE (unreleased)

- **Status:** DONE. `.shared(group)` on the subscription builder + the public
  `ShareGroup` newtype. Design + adversarial critic → `DESIGN_SHARED_SUBS.md`;
  6-step plan + plan-critic → `PLAN_SHARED_SUBS_IMPL.md`; implemented in 6 green
  commits with unit + 7 broker-integration tests (incl. the authoritative
  prefixed-UNSUBSCRIBE wire check) and `examples/014_shared_subscriptions.rs`.
- **Shape (as built):** the group is a fourth `SubscribeOptions` field, so it
  inherits the #49 machinery (conflict identity, `pattern_options` store,
  reconnect replay, v4 fail-fast); the `$share/<group>/` prefix is applied only
  at the rumqttc boundary (`wire_filter`), so the engine stays
  `$share`-illiterate. One flavor per bare filter per connection (dedicated
  `ShareGroupConflict`); `no_local`×`$share` and raw `$share/…` patterns are
  typed rejects. Guards live at the actor layer so the RPC `create_subscription`
  path is covered too (unblocks responder groups).
- **Value:** medium — standard v5 load-balancing; positioned through the RPC
  responder-groups story (§8b), not as a standalone knob.

<details><summary>Original scope note</summary>

### 3d-original. Shared subscriptions (`$share`) — optional

- **Value:** medium — standard v5 load-balancing; a natural fit for the
  topic-struct model.
- **Cost:** medium — `$share/<group>/` is a topic-path rewrite plus routing
  awareness, not a `Filter` field (see the `subscribe_options.rs` module note).
- **Blocked:** no. **Additive:** yes.
- **Scope:** a share-group knob that prefixes the subscribe filter while
  routing/matching still keys on the bare topic.
- **Unlocks:** load-balanced RPC responder groups (§3c follow-ups) ride on
  this — after `$share`, `serve(handler)` + responder groups together make the
  "typed RPC service that scales to N instances" story.

</details>

## 4. Deferred long tail (low priority, all additive)

- **Topic alias** — transparent bandwidth optimization; needs a per-connection
  alias registry on the publish path. Low user-facing value: correct without
  it, invisible with it. (`PublishOptions.topic_alias` field is already
  reserved.)
- **Connect-side properties** (session expiry beyond `ResumeFor`, receive
  maximum, …) — medium value, additive anytime via `ConnectionOptions`; no
  reason to front-load.
- **Enhanced auth / flow control** — niche; wait for a concrete user need.

## 4b. Serializer strategy (DEFERRED to the very end; stay on bincode for now)

Surfaced while designing RPC interop (`DESIGN_RPC.md` §10), investigated
2026-07-11, then **deferred**: we stay on `bincode` as the default for now and
revisit this as the LAST item. We already ship eight serializers (`bincode`,
`json`, `messagepack`, `cbor`, `postcard`, `ron`, `flexbuffers`, `protobuf`).

**Trigger (real, but not urgent):** `bincode` is unmaintained. Upstream
development ceased after a doxxing/harassment incident; no further crates.io
releases, repo moved off GitHub, marked unmaintained on lib.rs. It sits in our
DEFAULT features (root `default = [.., "bincode", ..]`, core
`default = ["bincode-serializer", ..]`). The `2.0.1` crate still compiles and
works, so this is a slow-moving risk, not a fire.

**Why deferred (findings that killed the original plan):**

- **There is NO zero-break replacement for the default.** `bincode`'s
  `Encode`/`Decode` derives are unique to it; ANY other serializer needs
  different derives on user types (serde's, or wincode's), so changing the
  default is always a breaking change. The "wincode is a drop-in successor"
  premise is false (see below).
- **`wincode` is NOT the clean successor it looked like.** It needs its OWN
  derives (`SchemaWrite`/`SchemaRead`, behind an opt-in `derive` feature), not
  serde and not bincode's. Its "bincode compatibility" is with bincode's
  *serde* wire, NOT our native bincode 2.0 (`encode_to_vec` + default
  `Configuration`). Its `DefaultConfig` also refuses large dynamic structures by
  default (safe-preallocation), a real footgun for variable-size MQTT payloads.
  It is fundamentally a niche zero-copy/in-place format for POD-heavy
  (Solana-style) types. `postcard` already fills the maintained-compact-binary
  niche, so wincode adds little. **Rejected.**

**When revisited (LAST), the likely shape:** keep `bincode` as default but add a
deprecation note pointing users to `postcard` (maintained compact binary) and
serde-based (`json`/`messagepack`/`cbor`) for interop; optionally move the
default to a serde-based serializer as a deliberate, loudly-documented breaking
change; plus a "choosing a serializer" guide (decision table: interop vs
performance/no_std vs maintenance). No `wincode`.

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
