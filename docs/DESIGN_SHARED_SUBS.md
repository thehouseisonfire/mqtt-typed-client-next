# DESIGN: MQTT 5 shared subscriptions (`$share`) — ROADMAP §3d

*Design doc for the share-group knob: broker-side load balancing of one topic
filter across a group of subscribers. Internal working doc; `docs/` is excluded
from the published package, so internal module paths are referenced freely.
Status: DESIGN PASS + adversarial critic (Fable), verdict SHIP-WITH-TWEAKS —
all findings folded (see below). Nothing implemented yet. Companion/precedent:
`docs/DESIGN_SUBSCRIBE_OPTIONS.md` (#49), whose machinery this design
deliberately rides.*

*Critic-fold summary (central bet — group as a `SubscribeOptions` field —
survived; two-site unsubscribe claim verified complete against real code):
(1) **§5.0 added** — there is NO single subscribe funnel; the RPC path
(`create_subscription`) bypasses `subscribe_with_config`, and the actor
flattens wire errors to `SubscribeFailed`, so cross-cutting guards
(`no_local`×`$share`, `$share`-in-pattern) are NORMATIVELY placed at the
actor/`subscribe_raw` layer, not the funnel. (2) §2.2 example fixed (`?` after
`.shared`) + §2.4 adds `From<&ShareGroup>`. (3) §3.3 — missing-store-entry on
unsubscribe of a shared filter is group-wide message theft, not a benign leak:
`error!` + best-effort bare unsubscribe + `remove()`-returns-value. (4) §9 —
`SubscriptionError` already `#[non_exhaustive]`. (5) §7 — check the
resolved/bound pattern's first segment (a `{param}` can bind to `$share`).*

## 0. Summary of decisions

| Question | Decision |
|---|---|
| Public API | One builder method on `SubscriptionBuilder`: `.shared(group)` where `group: impl TryInto<ShareGroup>` (accepts `"workers"` literals and pre-parsed `ShareGroup` values). Group is a **runtime** value — no macro attribute (§2) |
| Group carrier | New public `ShareGroup` newtype (`ArcStr` inner) with spec validation (§2.4): non-empty, no `/`, `+`, `#`. `FromStr`/`TryFrom<&str>`/`Display` |
| Where the group lives internally | A fourth field on `SubscribeOptions`: `share_group: Option<ShareGroup>` (§3, RECOMMENDED "group-as-option"). Every piece of #49 machinery then generalizes for free: conflict identity, reconnect persistence, v4 fail-fast, the store |
| Routing key vs broker filter | Router/engine key stays the **bare** pattern (incoming PUBLISH arrives on the real topic — the engine never sees `$share`). The wire filter is computed at the rumqttc boundary: `build_v5_filter` prepends `$share/<group>/`; unsubscribe uses the same `wire_filter()` helper joined from the store (§3.3) |
| Two groups / mixed flavors on one bare filter, one connection | **Rejected** with a dedicated `SubscriptionError::ShareGroupConflict` (§4, §10.3) — not a policy choice but a wire fact: the broker delivers on the real topic with no group marker, so one connection cannot demux flavors; coexistence would silently cross-deliver (§4). Coexistence across separate client connections (the real deployment shape) is untouched and is the point of the feature |
| `no_local` × `$share` | Protocol error per spec [MQTT-3.8.3-4] — typed reject at the subscribe funnel, before any wire traffic (§5.2) |
| `retain_*` × `$share` | Legal but inert (broker never sends retained messages to shared subscriptions, spec §4.8.2) — allowed, doc-noted, not rejected |
| v4 behavior | Fail-fast `CapabilityError::RequiresV5` — falls out automatically from `requires_v5()` since a set group makes options non-default (§5.1) |
| Reconnect | Free: the group rides `SubscribeOptions` in the existing `pattern_options` store; `handle_resubscribe_all` replays it unchanged (§6) |
| Raw `$share/…` in a pattern string | Rejected at the core subscribe funnel with a typed error pointing at `.shared()` (§7). The engine stays `$share`-illiterate |
| RPC responder groups | Future follow-up, unblocked by this design: `client.get_temp().responder_in(group)` — one generated method, zero core changes beyond this doc (§8) |

## 1. Scope and wire semantics

A shared subscription is a SUBSCRIBE to `$share/<ShareName>/<TopicFilter>`
(e.g. `$share/workers/sensors/+/temp`). The broker delivers each message
matching `<TopicFilter>` to exactly **one** member of `<ShareName>` instead of
to every subscriber — broker-chosen (typically round-robin). Independent
groups on the same filter each get their own copy. This is the MQTT-native
consumer group: N worker processes each connect, each subscribes
`$share/workers/jobs/#`, and the broker load-balances jobs across them.

Two wire facts drive the whole design:

1. **`$share/<group>/` is a topic-path prefix, not a `Filter` field.** Unlike
   `no_local`/`retain_handling` (which are per-`Filter` flags rumqttc exposes
   as struct fields), the group is encoded *in the filter path string* sent to
   the broker. UNSUBSCRIBE must use the same prefixed path.
2. **Incoming PUBLISHes arrive on the bare real topic** (`sensors/kitchen/temp`),
   with no `$share` prefix and — absent subscription identifiers — no
   indication of which subscription matched. All local routing therefore keys
   on the bare filter, exactly as today.

So the feature decomposes into: a public knob (§2), a place to hold the group
alongside the bare pattern (§3), an identity rule (§4), and the prefix applied
at exactly two rumqttc-boundary points (subscribe, unsubscribe).

Out of scope: subscription identifiers (the only mechanism that could ever
demux flavors on one connection — noted as future work in §4.3 and §10),
broker-side group-membership introspection, v3.1.1 `$share` broker extensions
(§5.1).

## 2. Q1 — where the group enters the typed API

### 2.1 Options

**(a) Builder knob (RECOMMENDED).**

```rust
let mut jobs = client
    .job_topic()
    .subscription()
    .shared("workers")?
    .subscribe()
    .await?;
```

- Pros: the group is a **runtime value** — share groups are deployment
  configuration, like Kafka consumer-group IDs. The same binary runs as
  `$share/eu-workers/…` in one deployment and `$share/us-workers/…` in
  another, driven by config; a compile-time constant is the wrong shape.
  Composes with everything the builder already has (`with_qos`,
  `with_pattern`, the #49 options). Zero macro changes. One method.
- Cons: per-call — a service with many shared subscriptions repeats the group.
  (Mitigated: parse the group once into a `ShareGroup` and pass it around;
  it's a cheap `ArcStr` clone.)

**(b) Macro attribute** — `#[mqtt_topic("sensors/+/temp", share = "workers")]`.

- Pros: declared once with the topic; discoverable.
- Cons — three independent disqualifiers:
  1. Compile-time constant for a config-driven value (the Kafka-group
     argument above). A deployment that renames its group recompiles.
  2. The attribute would sit on the **topic**, but sharing is a property of a
     **subscription**. The same topic struct legitimately serves a shared
     worker in one binary and a plain observer/auditor in another (a metrics
     tap subscribing plainly to the same filter is the canonical companion to
     a worker group — from a *different* connection, per §4).
  3. `$share` is subscribe-only; the macro also generates the publish side,
     where a group is meaningless. The attribute would imply topic-wide
     semantics it cannot have.
- Verdict: rejected as the mechanism. Not even worth keeping as "sugar with a
  default": a default group that silently makes every subscription shared is
  exactly the kind of at-a-distance behavior change the builder makes
  explicit at the call site.

**(c) Distinct facade entry point** — e.g.
`client.job_topic().shared_subscription("workers")` parallel to
`.subscription()`.

- Pros: shared-ness visible at the entry point.
- Cons: forks the builder surface — every current and future subscription
  knob must be reachable from both entry points, or shared subscriptions
  become second-class. It duplicates API for what is, mechanically, one more
  per-subscribe option. Rejected; (a) gives the same call-site visibility one
  method later.

### 2.2 The recommended API, in full

```rust
use mqtt_typed_client::{MqttClient, BincodeSerializer, ShareGroup, QoS};

#[mqtt_topic("jobs/{job_kind}/queue")]
struct JobTopic {
    job_kind: String,
    payload: Job,
}

// The group is deployment config, Kafka-consumer-group style.
let group: ShareGroup = settings.share_group.parse()?;   // FromStr, validated once

// N instances of this process each run this; the broker load-balances
// each job to exactly one of them.
let mut jobs = client
    .job_topic()
    .subscription()
    .shared(&group)?                      // or .shared("workers")? inline
    .with_qos(QoS::AtLeastOnce)
    .subscribe()
    .await?;

while let Some(event) = jobs.receive().await {
    if let ReceiveEvent::Message(msg) = event {
        process(msg.job_kind, msg.payload?).await;
    }
}
```

Signature, mirroring the `with_pattern` fallible-input precedent exactly:

```rust
/// Join a shared-subscription group (MQTT 5 `$share/<group>/…`): the broker
/// delivers each matching message to exactly ONE member of the group,
/// load-balancing across all subscribers (across any number of clients)
/// that joined it. Requires an MQTT 5 connection (fails fast on v4).
///
/// The group becomes part of this filter's subscription identity on this
/// connection: all local subscribers to one filter must use the SAME group
/// (or none) — see `SubscriptionError::OptionsConflict` and the module docs
/// for why one connection cannot carry two flavors of one filter.
///
/// Not combinable with `with_no_local` (MQTT 5 protocol error). Retained
/// messages are never delivered to shared subscriptions (spec §4.8.2), so
/// the retain knobs are inert here.
pub fn shared(
    self,
    group: impl TryInto<ShareGroup, Error: Into<MqttClientError>>,
) -> Result<Self, MqttClientError>
```

`.shared(...)` rather than `with_share_group(...)`: the `with_*` prefix is the
convention for *setting a field of* the subscription; joining a group changes
what kind of subscription this is, and `.subscription().shared("workers")`
reads as the English it is. (`with_pattern` already established that not every
builder method is a plain field setter, and that fallible builder steps return
`Result`.) If review prefers strict prefix uniformity, `with_share_group` is
the fallback name — same signature, nothing else in the design moves.

### 2.3 Why not something "sexier" than a string group?

Considered and rejected: a `client.job_topic().work_queue("workers")` /
`.load_balanced(...)` framing that hides `$share` behind queue vocabulary. It
reads well in a README but lies about the model — MQTT shared subscriptions
are not queues (no per-message ack/redelivery to another member on failure at
QoS 0; ordering caveats), and users debugging against `mosquitto_sub`/EMQX
dashboards will see `$share/workers/…` and need the honest name. The typed
value-add here is not renaming the primitive; it is that the group composes
with typed topics, typed payloads, and (later) typed RPC responders (§8).

### 2.4 `ShareGroup`

A public validated newtype over `ArcStr`:

- Spec rules (§4.8.2 / [MQTT-4.8.2-1..2]): a ShareName is at least one
  character and MUST NOT contain `/`, `+`, or `#`. Also reject an empty
  string; UTF-8 is free in Rust.
- `TryFrom<&str>`/`TryFrom<String>`/`FromStr` (so config values `.parse()`),
  `Display`, `Clone` (cheap), `PartialEq`/`Eq`/`Hash`, `Debug`.
- **`From<&ShareGroup> for ShareGroup`** (infallible, cheap `ArcStr` clone) —
  REQUIRED for the `.shared(&group)` reference call form to satisfy the
  `impl TryInto<ShareGroup>` bound (a pre-validated `ShareGroup` must be
  passable by reference without re-validation; `TryFrom<&ShareGroup>` then
  comes free via the blanket `TryFrom`-from-`From`). Without it `.shared(&group)`
  does not compile.
- Validation error: reuse/extend the pattern-error vocabulary
  (`TopicPatternError`-adjacent) or a small dedicated `ShareGroupError`;
  either converts `Into<MqttClientError>` so the `TryInto` bound in
  `.shared()` works. Lean: dedicated error, it has exactly one message.

Validating in the constructor keeps the invariant "a `ShareGroup` is always
wire-legal" and makes everything downstream (`build_v5_filter`, the store)
infallible.

## 3. Q2 — routing key vs broker filter (the crux)

### 3.1 Option A: prefix the routing key (push `$share` into the engine)

Make the pattern itself `$share/workers/sensors/+/temp` so router dedup,
store key, and wire filter all coincide again.

- Fatal: incoming PUBLISHes arrive on `sensors/kitchen/temp`; the trie would
  never match unless `mqtt-topic-engine` learns to strip `$share/<x>/` — but
  the engine is published standalone and protocol-agnostic and must never
  learn `$share` (hard boundary, stated in its charter and in the #49 doc).
  Rejected outright.

### 3.2 Option B: parallel flavored store in the actor

Keep the router on bare patterns; replace the actor's #49 store with
`HashMap<ArcStr /*bare*/, HashMap<Option<ShareGroup>, FlavorState>>` where
`FlavorState` holds options + per-flavor refcount + per-flavor max-QoS, and
move `needs_subscribe`/`topic_now_empty` decisions from the engine into this
store (the engine's per-pattern dedup is wrong once one bare pattern can back
several broker filters).

- Pros: the fully general shape — it is what subscription-identifier demux
  (§4.3) would eventually need, since it genuinely allows N flavors per bare
  pattern.
- Cons: duplicates the engine's refcount/max-QoS bookkeeping in core;
  `add_subscription`'s `needs_subscribe` return becomes vestigial-but-still-
  consulted (two sources of truth); and — decisive — the generality is
  unusable: §4 shows one connection cannot *deliver* two flavors correctly
  anyway, so the multi-flavor map can only ever hold one live entry. Building
  the general store now is machinery for a case we must reject. YAGNI.

### 3.3 Option C: group as a `SubscribeOptions` field (RECOMMENDED)

Add `share_group: Option<ShareGroup>` as a fourth (pub(crate)) field on
`SubscribeOptions`. The `subscribe_options.rs` module note already reserved
exactly this slot ("`$share/…` groups … will be added together with that
wiring"). Everything #49 built then generalizes with **no new mechanism**:

- **Conflict identity** — `SubscribeOptions: PartialEq` now includes the
  group, so the existing reject-conflict check in `handle_subscribe`
  (`subscription_manager.rs`) enforces one flavor per bare pattern per
  connection (§4) with zero new code. `None` vs `Some(g)` conflicts,
  `Some(a)` vs `Some(b)` conflicts, equal groups coexist — precisely the
  correct rule, derived from data.
- **Dedup stays coherent** — because divergent flavors are rejected up front,
  the engine's "N locals → 1 broker filter" invariant is *restored* rather
  than violated: for any active bare pattern there is exactly one flavor,
  hence exactly one broker filter. `needs_subscribe` and the QoS max-merge
  keep their existing meaning untouched.
- **Store** — `pattern_options: HashMap<ArcStr, SubscribeOptions>` is
  unchanged; the group is just part of the stored value. The "keys == active
  patterns" invariant, write-before-send ordering, `or_insert` self-heal,
  cleanup `clear()` — all carry over verbatim.
- **Reconnect** — `handle_resubscribe_all` already joins the engine's
  `pattern -> qos` view with the store and calls
  `subscribe_raw(bare, qos, &options)`; the group rides along (§6).
- **v4 fail-fast** — `requires_v5()` is `*self != Self::default()`; a set
  group trips it automatically at both existing choke points (§5.1). A future
  field cannot bypass it; neither can this one.

The wire prefix is applied at the rumqttc boundary, the one place that builds
wire filters:

```rust
impl SubscribeOptions {
    /// The broker-facing filter path for `bare`: `$share/<group>/<bare>`
    /// when a group is set, `bare` otherwise. SUBSCRIBE and UNSUBSCRIBE
    /// must use the same form.
    pub(crate) fn wire_filter(&self, bare: &str) -> String { .. }
}
```

`build_v5_filter` uses `wire_filter` for `Filter.path`. Two call sites must
join the store to learn the group for the **unsubscribe** path (today they
pass the bare pattern straight to `client.unsubscribe`):

1. `handle_unsubscribe` (`subscription_manager.rs`): on `topic_empty`, read
   the stored options **before** removing the entry, unsubscribe
   `options.wire_filter(bare)`.
2. `cleanup_active_subscriptions`: `get_topics_for_unsubscribe()` returns bare
   patterns; join each against `pattern_options` for the wire form.

   **Missing-entry fallback is NOT benign for shared subscriptions** (critic
   finding #3). For a plain subscription, a lost store entry → `unsubscribe(bare)`
   works. For a shared one, `unsubscribe(bare)` while the broker holds
   `$share/g/f` is a **silent no-op**: this client stays a live group member
   with zero local subscribers, so the broker keeps round-robining a share of
   the *group's* traffic to it, where it is dropped — every other group member
   silently loses messages. That is message theft across the group, strictly
   worse than the reconnect join's single-client degradation. Therefore: on a
   missing store entry during unsubscribe, `error!` (NOT `warn!`), still issue
   the bare unsubscribe as best-effort, and document the `$share` ghost as the
   known worst case. (In `handle_unsubscribe`, `remove()` returns the value, so
   `let opts = self.pattern_options.remove(&pattern)` reads-and-removes in one
   step — do not restructure into a get-then-remove pair; critic finding #5.)

That is the *entire* structural delta: one field, one helper, two unsubscribe
joins, one builder method, one newtype. No engine change, no actor-store
redesign, no new actor state.

**Conceptual objection, answered.** "The group is part of the filter's
identity, not an 'option' — storing it in `SubscribeOptions` is a category
smudge." True in spec terms; in *this codebase's* terms `SubscribeOptions` has
already become "the per-pattern subscription identity that must agree across
local subscribers, persist across reconnects, and gate v4" — which is exactly
what the group is. The alternative (Option B) models the distinction honestly
and buys nothing usable for it. If subscription identifiers ever land and
multi-flavor becomes real, Option B's store is the refactor target *then*, and
it is an internal refactor — nothing in the public API of this design
precludes it.

A group mismatch surfaces as the dedicated
`SubscriptionError::ShareGroupConflict` (§4), keeping the storage compromise
out of the public error vocabulary.

## 4. Q3 — one flavor per bare filter per connection (pushback)

The task brief asserts two local subscribers to the same bare filter in
different groups "should" coexist. **On one connection they must not, and this
is a wire fact, not a policy preference:**

Suppose one client holds `$share/A/f` and `$share/B/f` (or `f` and
`$share/A/f`). The broker treats these as distinct subscriptions and delivers
a copy per subscription — each arriving as a PUBLISH on the bare topic `f`,
carrying **no marker of which subscription matched**. Subscription identifiers
are the only such marker in the protocol; we never *send* them in a SUBSCRIBE,
so the broker never populates them (the receive-side `Mqtt5Meta.
subscription_identifiers` field already exists but stays empty — it is half the
future plumbing, not a usable demux today).
The router can only fan each arrival out to *all* local subscribers of `f`.
Result: the group-A subscriber receives group-B's deliveries and vice versa —
each sees ~2x traffic and, worse, sees messages the broker load-balancer
assigned to the *other* group. Load-balancing semantics silently corrupted,
for both parties, with no error anywhere. This is exactly the silent-footgun
shape the #49 reject-conflict rule exists to kill.

Hence: **the flavor (`Option<ShareGroup>`) is part of the options identity**,
and a mismatched later subscriber is rejected. Surfaced with a **dedicated
`SubscriptionError::ShareGroupConflict { pattern, requested, established }`**
(not the generic `OptionsConflict`): the group is semantically *identity*, not
an "option", so keep the internal storage compromise (§3.3) out of the public
error vocabulary, and give an actionable message ("filter `f` is already
subscribed with group A on this connection; join B from a separate
connection") rather than two `Debug`-dumped `SubscribeOptions`. Cost is a
couple of lines in `handle_subscribe` (compare `share_group` first → group
error; else compare the rest → `OptionsConflict`). What users actually want — several groups on one filter, or a
worker group plus a plain observer — works today the supported way: separate
client connections (separate processes in the real deployment; a second
`MqttClient::connect` in the same process for the observer-tap case, as
`examples/013` already demonstrates for `no_local`). The error message should
say so.

Same client joining *different* groups on *different* filters: fine,
per-pattern, no rule needed.

**Future unlock (recorded, not designed):** MQTT 5 subscription identifiers
would let the event loop demux flavors and lift this restriction. That is the
Option B store plus rumqttc `SubscribeProperties` plumbing plus per-flavor
routing — a separate design if demand ever materializes. The reject rule is
forward-compatible with it (rejecting less later is additive behavior).

## 5. v4 fail-fast and option composition

### 5.0 There is no single subscribe "funnel" — guards live at the actor/wire layer (critic finding #1)

The design originally spoke of "the subscribe funnel" (`subscribe_with_config`)
as if every subscribe flows through it. **It does not.** Both RPC constructors
— `MqttRpcResponder::new` (`rpc/responder.rs`) and `MqttRpcCaller`
(`rpc/caller.rs`) — call `subscription_handler().create_subscription(...)`
**directly**, bypassing `MqttClient::subscribe_with_config`. And `responder_in`
(§8) is *the flagship consumer of `$share`*, so the flagship path is exactly the
one that skips the funnel.

Consequences that make funnel-only checks unsound:

- The **only** guarantee that covers every path is the `subscribe_raw` v4
  backstop (`protocol.rs`, whose own comment says every subscribe path flows
  through it) — NOT the `subscribe_with_config` pre-check. So `requires_v5()`
  is safe (backstop already there), but any NEW check placed only at the funnel
  (the `no_local`×`$share` reject §5.2, the `$share`-in-pattern reject §7)
  silently does nothing on the RPC path.
- The actor **flattens** wire errors: `handle_subscribe` maps any
  `subscribe_raw` failure to `SubscriptionError::SubscribeFailed`
  (`subscription_manager.rs`), destroying a typed `RequiresV5` /
  `NoLocalOnShared`. So a guard that must surface a *typed* error has to run
  **before** the actor's flatten — i.e. either in `subscribe_raw` returning the
  typed error up an un-flattened path, or as an actor-side check
  (`handle_subscribe`) that produces the typed `SubscriptionError` directly.

**Normative rule for this design:** every cross-cutting guard (`no_local`×
`$share`, `$share`-in-pattern) is implemented at the actor/`subscribe_raw`
layer, not (only) at `subscribe_with_config`. A funnel pre-check MAY be added
as an early, friendly duplicate for the typed path, but it is never the sole
enforcement point. Treat `create_subscription` as a first-class second entry
point in every step of the impl plan.

### 5.1 v4

Gate as v5-only, matching `no_local`'s `RequiresV5` pattern — and it costs
zero code: `share_group: Some(..)` makes `SubscribeOptions != default()`, so
`requires_v5()` trips the existing typed pre-check in
`MqttClient::subscribe_with_config` and the unbypassable backstop in
`BackendClient::subscribe_raw`'s v4 arm.

Counter-argument, considered: `$share` predates v5 as a broker extension
(EMQX/HiveMQ honor it on 3.1.1), and the v4 wire could carry the prefixed
path as an ordinary filter string. Rejected anyway: (a) it is not in the
3.1.1 spec — behavior on a non-supporting broker is silent fan-out to
*everyone*, the worst possible failure mode (looks like it works, delivers
duplicates); (b) the library's established posture is spec-v5 gating with
typed errors, not broker-extension sniffing; (c) a v4 user who knows their
broker supports it can subscribe the raw prefixed string via their own escape
hatch — no, actually they cannot cleanly (routing keys on bare), which is
fine: this library's v4 story is deliberately the portable-spec subset.
`feature:` string for the error: `"MQTT 5 shared subscriptions ($share)"`.

### 5.2 Composition with the #49 knobs

- **`no_local`**: the spec makes `no_local` on a shared subscription a
  **protocol error** ([MQTT-3.8.3-4]); a compliant broker disconnects. The
  #49 doc's §9 explicitly left this cross-check to this design. Enforce at
  the same funnel as the `requires_v5` pre-check (`subscribe_with_config`),
  before any wire traffic, with a dedicated typed error — proposal:
  `SubscriptionError::NoLocalOnShared` (or a `MqttClientError::InvalidOptions`
  umbrella if a second such cross-check ever appears; start with the specific
  variant, it is one line). **Enforcement is at the actor/`subscribe_raw`
  layer, per §5.0 — NOT only at the funnel** (the RPC path bypasses the funnel,
  and `responder_in` is where `no_local`+`$share` could realistically collide).
  A funnel pre-check is an optional friendly early-out for the typed path, not
  the guarantee. Whichever site produces the reject must emit the typed error
  *before* the actor flattens it to `SubscribeFailed`.
- **`retain_as_published` / `retain_handling`**: legal to send; inert,
  because the broker MUST NOT send retained messages to a shared subscription
  (spec §4.8.2). Do not reject — a config-driven group applied to a
  subscription that also sets `retain_handling` for its non-shared deployments
  should not explode. Doc-note on `.shared()` and on both retain setters.
- **QoS**: composes normally (per-filter max-merge unchanged). Note in docs:
  for shared subscriptions many brokers additionally cap delivery QoS and
  redelivery-on-member-death semantics vary; out of our control.

## 6. Reconnect persistence

Free, by construction: the group lives in the stored `SubscribeOptions`, the
store survives across reconnects (it is actor state, not connection state),
and `handle_resubscribe_all`'s existing join replays
`subscribe_raw(bare, qos, &stored_options)` → `build_v5_filter` → prefixed
wire filter. The client rejoins its group; messages that arrived while it was
down went to the surviving group members — which is precisely the feature's
value proposition, worth one sentence in the `.shared()` docs (contrast with a
plain subscription + persistent session, where the broker queues for *you*;
a shared subscription's session-queueing behavior for offline members is
broker-dependent — spec leaves it open — so do not promise either way).

The one reconnect test that matters: subscribe shared, force reconnect,
assert the re-SUBSCRIBE went out with the `$share/…` path (broker integration
test; observable behaviorally — after reconnect, messages still split between
two group members rather than duplicating).

## 7. Keeping `$share` out of the pattern language

A user can today write `client.subscribe("$share/g/sensors/+/temp")` or
`.with_pattern("$share/g/…")` — the engine treats `$share` and `g` as literal
segments, so the broker subscription "works" while local routing tries to
match incoming `sensors/kitchen/temp` against a pattern expecting a `$share`
first segment: never matches, messages silently vanish. That trap exists
today; this design must close it, not inherit it:

- Reject a pattern whose first segment is `$share` with a typed error whose
  message points at `.shared()`. Check the **resolved/bound** pattern's first
  segment — `mqtt_pattern()` of the `TopicPatternPath` *after* parameter
  binding — because a leading `{param}` can become `$share` via
  `bind_parameter`, not only a literal or `with_pattern("$share/…")` string
  (critic finding #7). The engine stays untouched and `$share`-illiterate.
- Per §5.0 this reject must also cover the `create_subscription` entry point
  (the RPC path), not only `subscribe_with_config`. Place the check where every
  subscribe passes — actor-side on the bound pattern — with an optional funnel
  early-out. (Harmless for RPC today since its patterns are macro-generated,
  but the invariant must hold on every path.)
- Broader `$`-prefix hygiene (`$SYS`, etc.) is a separate question — those
  are *matchable* as literal subscriptions and legitimately used; do not
  lump them in. Only `$share/` is claimed by this feature.

Publish side: publishing *to* `$share/…` is meaningless (brokers treat it as
a normal topic or reject); no guard — the typed publish path can't produce it
unless the user writes it into their pattern, and the topic-struct pattern is
shared with subscribe, where the §7 check fires first in any realistic flow.
Not worth a publish-path check.

## 8. Q6 — the aspirational story: load-balanced typed RPC services

This is the launch narrative `docs/ROADMAP_v5.md` §3d and `DESIGN_RPC.md` §8
already point at: *"a typed RPC service that scales to N instances."* A
responder group is nothing more than the responder's underlying subscription
being shared — `$share/workers/devices/+/rpc/get_temp` — and the RPC design
explicitly deferred it until `$share` lands, noting "the responder API needs
no change for it."

Aspirational API (follow-up work, shown to prove this design unlocks it):

```rust
// Instance 1..N of the temperature service — identical code, one group:
let mut responder = client
    .get_temp()
    .responder_in(&group)        // ShareGroup, from config
    .await?;

while let Some(request) = responder.receive().await {
    // Each request reaches exactly ONE instance; replies flow back to the
    // caller's private response topic as today. Horizontal scaling with
    // zero coordination — the broker is the load balancer.
    request.respond(&read_temp(request.device_id)).await?;
}
```

Mechanics: `MqttRpcResponder` sits on the raw subscriber layer built by the
same `SubscriptionConfig`; `responder_in` is `responder()` with
`subscribe_options.share_group = Some(group)` threaded through — one extra
generated method in `codegen.rs`/`codegen_typed_client.rs` and a
`ShareGroup` parameter on the core responder constructor. Correlation/reply
routing is untouched (the *response* topic is per-caller and never shared).
**But note §5.0:** the RPC responder subscribes via `create_subscription`,
bypassing `subscribe_with_config`, so this follow-up ships correctly ONLY if
the §5.2/§7 guards are enforced at the actor/`subscribe_raw` layer as §5.0
mandates. Threading `share_group` through the RPC constructor is "one extra
method" *given that guard placement*; it is NOT free if the guards were funnel-
only.
Combined with the deferred `serve(handler)` sugar (RPC §8), the end state is:

```rust
client.get_temp().serve_in(&group, |req| async move {
    read_temp(req.device_id)
}).await?;
```

Neither method is in this design's implementation scope; both are additive
and need nothing from `$share` beyond what §2–§7 specify. Sequencing per
ROADMAP: `$share` first, then responder groups (+ optionally `serve`) as the
launch-story capstone.

## 8b. Demand, positioning, and sequencing (rumqttc-consumer recon)

From the ~60-repo rumqttc-consumer recon: shared subscriptions sit on the
**scaling axis**, not the typed-routing-ergonomics axis that drives the
library's modal Strong-fit. Demand for `$share` is narrow and absent from the
single-consumer majority (home-automation servers, device bridges, HA-discovery,
publish-only telemetry — none need a consumer group). It matches three segments,
in priority order:

1. **Load-balanced typed RPC services (§8) — the strongest, strategically
   aligned with the RPC-first launch.** Concrete precedents: `mqtt-service`,
   `ng-gateway`, control-channel patterns.
2. **Stream/ingest processors** (fiddler, arkflow, telegraf, fluvio) — a real
   scaling need, but Partial/Poor fits on the core value-prop.
3. **High-volume backend consumers** (chirpstack-style).

Note Sparkplug is a *weak* match despite being "industrial": its Primary-Host
model is single/hot-standby, not a load-balanced group.

**Implications (positioning/sequencing, not mechanics):**

- **Position `$share` through §8 (load-balanced typed RPC), not as a standalone
  knob.** Do NOT lead README/marketing with `$share`; the modal audience gains
  nothing from it.
- **The demonstrating example (open-q §10.5) foregrounds the scaled-RPC-service
  story** (N responder instances in one group), optionally with the generic
  worker-split as a minimal warm-up — not a generic split alone.
- **Sequence `$share` tightly with the RPC responder-groups follow-up (§8),**
  since that follow-up is its main justification; a standalone `$share` cut has
  thin demand.
- **The runtime-group-value decision (§2.1) is confirmed by the recon:**
  deployment-configured values (share group, topic prefix) must be runtime and
  compose with the builder / `with_pattern`.

## 9. Semver / additivity

Rides the current unreleased breaking window (post-0.3 v5-launch line), but is
in fact almost entirely additive:

- New public items: `ShareGroup` (+ its error), `SubscriptionBuilder::shared`,
  one or two error variants (`NoLocalOnShared`; the §7 pattern reject may
  reuse an existing pattern-error) — additive.
- `SubscribeOptions` gains a private (`pub(crate)`) field — invisible; its
  derived `PartialEq` now compares the group, which only affects the
  crate-internal conflict check.
- `SubscriptionError` is **already `#[non_exhaustive]`** (`routing/error.rs:16`,
  shipped in #49), so adding `ShareGroupConflict` / `NoLocalOnShared` is
  **additive today** — no exhaustive-match break for downstream users.
- Behavioral: no existing program changes — no group was expressible before,
  `Option::None` compares equal to `None`, `wire_filter(None) == bare`.
- The §7 `$share`-in-pattern reject is technically a behavioral break for
  anyone subscribing a literal `$share/…` pattern today — but that
  configuration silently delivers nothing (routing never matches), so it
  converts a silent black hole into a typed error. Break it proudly; note in
  CHANGELOG.

## 10. Open questions

1. **Name: `.shared("workers")` vs `.with_share_group(...)`.** Recommended
   `.shared` (§2.2); pure taste, decide at review. Cost of changing later:
   breaking, so decide before release.
2. **`no_local`+shared reject: dedicated variant vs generic invalid-options
   error.** Recommended dedicated `NoLocalOnShared` (§5.2); revisit if a
   third options cross-check ever appears.
3. **Group-mismatch error — RESOLVED: dedicated `ShareGroupConflict`.** The
   group is semantically identity, not an option (§3.3 is a deliberate internal
   storage compromise); surface it with a dedicated
   `SubscriptionError::ShareGroupConflict { pattern, requested, established }`
   carrying the two groups and an actionable message, rather than leaking the
   `SubscribeOptions` compromise through the generic `OptionsConflict`. Costs a
   couple of lines in `handle_subscribe` (§4). Also add naming decision:
   `.shared(group)` (not `with_share_group`) — RESOLVED per §2.2.
4. **Broker-behavior notes to include in user docs:** QoS caps on shared
   delivery, offline-member queueing, redelivery on member death — all
   broker-defined. Decide how much to say in `.shared()` docs vs a
   COMPARISON/README section.
5. **Example numbering:** a dedicated `01x_shared_subscriptions.rs` (two
   in-process clients, one group, prove the split + a plain observer on a
   second connection seeing everything) — near-certain yes, pick the number
   at implementation time.
6. **Subscription identifiers** as the eventual multi-flavor unlock (§4.3):
   explicitly out of scope; record in ROADMAP's deferred tail when this
   ships.
