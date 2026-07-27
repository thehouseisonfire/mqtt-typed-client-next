# DESIGN: MQTT 5 subscribe options (`no_local`, `retain_as_published`, `retain_handling`) — #49

*Design doc for activating the per-filter MQTT 5 SUBSCRIBE knobs that
`SubscribeOptions` has carried as reserved fields since 0.4 (FOUNDATION §6c).
Internal working doc; `docs/` is excluded from the published package, so
internal module paths are referenced freely. Status: DESIGN, nothing
implemented.*

## 0. Summary of decisions

| Question | Decision |
|---|---|
| Public API | Three per-knob setters on `SubscriptionBuilder`, mirroring `with_qos`: `with_no_local(bool)`, `with_retain_as_published(bool)`, `with_retain_handling(RetainHandling)`. No new builder type, no macro changes (FIXED input) |
| v4 behavior | Fail-fast with `CapabilityError::RequiresV5` when any non-default option is set — never a silent no-op (FIXED input) |
| Reconnect | Options persist across reconnect via a core-side per-pattern store; `handle_resubscribe_all` replays them (FIXED input) |
| N subscribers → 1 filter | **Reject-conflict**: the first subscriber to a pattern establishes its options; a later subscriber to the same pattern with *different* options gets `SubscriptionError::OptionsConflict`. Identical (incl. all-default) options coexist freely |
| "Non-default set" predicate | `SubscribeOptions::requires_v5(&self) -> bool` = `*self != Self::default()` (derive `PartialEq`/`Eq`), mirroring the publish path's derive-from-data predicate (`props != PublishProperties::default()`) |
| v4 choke points | Typed user-facing check in `MqttClient::subscribe_with_config` (the single public subscribe entry) + hard backstop in `BackendClient::subscribe_raw`'s v4 arm (exact mirror of `publish_raw`) |
| Options store | `pattern_options: HashMap<ArcStr, SubscribeOptions>` inside `SubscriptionManagerActor` (core side). The engine (`mqtt-topic-engine`) stays protocol-agnostic and never sees `SubscribeOptions` |
| Engine changes | **None.** `TopicRouter` is untouched; qos keeps its existing max-merge, options ride the core-side store keyed by the same `mqtt_pattern()` |

## 1. Scope

Activate the three per-`Filter` MQTT 5 SUBSCRIBE options that
`core/src/client/subscribe_options.rs` already maps to the wire
(`build_v5_filter` covers every field; `RetainHandling` is already public and
exported from the crate root). What is missing, and what this design adds:

1. Public setters so the options are reachable at all.
2. A conflict/merge rule for the router's pattern-level dedup (§2) — the
   precondition stated in the 0.4 comments ("no setter ships until the
   merge/conflict rules for these knobs are specified").
3. The v4 capability check (§3).
4. Persistence across reconnect (§4) — `handle_resubscribe_all` currently
   passes `SubscribeOptions::default()`, which would silently revert a live
   option after a reconnect. Unacceptable once a setter exists.

Out of scope (unchanged from the 0.4 foundation doc): subscription
identifiers, `$share/…` groups, SUBSCRIBE user properties — those map to
`SubscribeProperties` / a path rewrite, not the per-`Filter` options here.

## 2. The conflict rule: reject-conflict

### 2.1 The problem

`TopicRouter::add_subscription` dedups by MQTT pattern: N local subscribers to
`sensors/+/temp` produce ONE broker SUBSCRIBE, re-sent only when a newcomer
raises the effective QoS (`needs_subscribe`). This matches MQTT protocol
reality — one connection holds one subscription per filter, and a re-SUBSCRIBE
*replaces* it, options and all. So two local subscribers to the same filter
with divergent `no_local`/`retain_*` can never both be honored by the broker.
QoS has a lossless merge rule (max: a higher QoS strictly dominates for
delivery purposes). The three subscribe options have **no** such merge — every
combination changes observable delivery semantics, so any automatic merge
silently breaks someone.

### 2.2 The rule

- The **first** subscriber to a pattern (the one that creates the broker
  subscription) establishes the pattern's canonical `SubscribeOptions`.
- A **later** subscriber to a pattern that is already active:
  - with **equal** options (field-wise `==`, qos excluded) → coexists, exactly
    as today. Since default options are equal to default options, the 95 %
    case — nobody sets anything — is completely unaffected.
  - with **different** options → the subscribe fails with
    `SubscriptionError::OptionsConflict { pattern, requested, established }`.
    The router is untouched (the check runs *before* `add_subscription`, so no
    rollback path is needed), the broker sees nothing, the existing
    subscribers are undisturbed.
- QoS stays entirely outside the conflict check and keeps its existing
  max-merge + `needs_subscribe` mechanics. When a newcomer raises the QoS, the
  re-SUBSCRIBE is sent with the **stored** canonical options — which, by the
  rule, equal the newcomer's own options, so the replacement filter differs
  from the previous one only in QoS. The two rules stay coherent: options are
  an invariant of an active pattern; qos is its only mutable dimension.

The error message should point at the escape hatch: subscribe with matching
options, or use a distinct filter per option set.

### 2.3 Rejected alternatives

**Last-wins (re-SUBSCRIBE, replacing the filter).** Honors the newcomer by
silently changing delivery semantics for every *existing* subscriber on the
pattern: a new `no_local = true` starves an established subscriber of the
client's own publishes; a new `retain_handling` replay setting can re-fire
retained messages into established subscribers' streams. That is a silent
footgun by proxy — the harmed party never called anything. It also makes
behavior order-dependent in the worst way (semantics flip under the feet of
running code). Rejected outright.

**First-wins + warn.** The later subscriber's *explicitly set* option is
dropped, with only a log line as witness. This is precisely the "silently
dropping a user-set option" failure mode the project fail-fasts against —
`warn!` is not consent. It also produces the nastiest possible bug shape: code
that works when started alone and misbehaves when another component subscribed
first. Rejected.

**Reject-conflict** is the only rule under which no subscriber ever observes
semantics different from what it asked for. Its one cost is order-dependence
in *who gets the error* (whoever comes second) — but the error is immediate,
typed, and self-explanatory, versus the alternatives' order-dependence in
silent *behavior*. Chosen.

### 2.4 Detection mechanics

Conflict detection lives in `SubscriptionManagerActor::handle_subscribe`
(core side), against the store described in §5, keyed by
`topic.mqtt_pattern()` — the same key the engine's dedup uses. The engine
needs no change and stays free of `SubscribeOptions` (it is published
standalone and must remain protocol-agnostic). Detection requires
`SubscribeOptions: PartialEq`, added in §3.

Check order inside `handle_subscribe` (before `add_subscription`):

```text
match pattern_options.get(&pattern) {
    Some(established) if *established != config.subscribe_options
        => respond Err(OptionsConflict { .. }); return;   // router untouched
    Some(_)  => (),      // equal options: proceed as today
    None     => (),      // first subscriber: will establish
}
```

The store's key set is, by invariant, exactly the set of patterns with ≥ 1
active router subscription (§5), so `Some(..)` doubles as "pattern already
active" without asking the engine anything new.

## 3. v4 fail-fast

### 3.1 The predicate

Mirror `publish_options.rs`: derive the capability requirement from the data,
not from a parallel field list, so a future field cannot silently bypass the
check.

```rust
#[derive(Clone, Debug, Default, PartialEq, Eq)]   // + PartialEq, Eq
pub struct SubscribeOptions { .. }

impl SubscribeOptions {
    /// Whether any MQTT 5 subscribe option is set (non-default).
    /// The single source of truth for the v4 capability check —
    /// the subscribe-side analogue of `PublishPropsWire::v5.is_some()`.
    pub(crate) fn requires_v5(&self) -> bool {
        *self != Self::default()
    }
}
```

`PartialEq` on `SubscribeOptions` is also what §2 needs for conflict
detection — one derive serves both.

### 3.2 The choke points

**Backstop (the unbypassable one), mirroring `publish_raw`:** the v4 arm of
`BackendClient::subscribe_raw` (core/src/backend/rumqttc/protocol.rs) rejects instead
of ignoring:

```rust
| BackendClient::V4(client) => {
    if options.requires_v5() {
        return Err(CapabilityError::RequiresV5 {
            feature: "MQTT 5 subscribe options",
        }
        .into());
    }
    client.subscribe(topic, qos::to_backend_v4(qos)) ...
}
```

Every subscribe — initial, qos-raise, resubscribe-all — flows through
`subscribe_raw`, so no internal path can ever silently drop an option. (On
the resubscribe path this backstop is vacuous by construction: a non-default
option can only enter the store on a v5 connection, and the protocol cannot
change across a reconnect. It stays anyway; defense in depth is the point of
a backstop.)

**User-facing typed check:** the actor's error path flattens subscribe
failures into `SubscriptionError::SubscribeFailed`, which would bury the
`CapabilityError` where the user cannot match on it. So the *primary* check
runs before the actor round-trip, in `MqttClient::subscribe_with_config`
(core/src/client/async_client.rs) — the single entry every subscribe surface
funnels through (`subscribe()`, the typed `SubscriptionBuilder::subscribe`,
`with_pattern` flows; the RPC machinery uses `subscription_handler()` directly
but only ever with default options and is v5-gated at `client.rpc()` anyway):

```rust
if config.subscribe_options.requires_v5() && !self.is_v5() {
    return Err(CapabilityError::RequiresV5 {
        feature: "MQTT 5 subscribe options",
    }
    .into());
}
```

This mirrors the RPC precedent exactly: gate at the setup point with a typed
`CapabilityError::RequiresV5`, rather than letting the request die obscurely
deeper in the stack. Note this check must NOT be conditional on
`needs_subscribe`: a v4 user setting `with_no_local(true)` on a pattern
someone else already holds must still get the error, and at this layer dedup
state is unknowable — which is exactly why the check sits here,
unconditionally on the option data alone.

## 4. Reconnect persistence

`handle_resubscribe_all` joins the engine's per-pattern view with the
core-side store:

```rust
let subscriptions = self.topic_router.get_topics_for_resubscribe(); // pattern -> max qos
for (mqtt_topic, qos) in subscriptions {
    let options = match self.pattern_options.get(&mqtt_topic) {
        Some(options) => options.clone(),
        None => {
            // Invariant breach (store tracks exactly the active patterns).
            // Never fail the whole reconnect over bookkeeping: warn loudly,
            // resubscribe with defaults.
            warn!(topic = %mqtt_topic, "BUG: no stored SubscribeOptions for active pattern; resubscribing with defaults");
            SubscribeOptions::default()
        }
    };
    self.client.subscribe_raw(mqtt_topic.as_str(), qos, &options).await ...
}
```

The stale comment in `handle_resubscribe_all` ("Track B will persist full
options") and the `SubscriptionConfig::subscribe_options` / `subscribe_raw`
doc comments ("no setter ships in 0.4") are updated in the same step.

**Inherent MQTT quirk — documented, not defeated.** A resubscribe after
reconnect is a fresh SUBSCRIBE on the wire. What `retain_handling` then does
is broker-session-dependent, per spec:

- `OnEverySubscribe` (default): retained messages are re-delivered on every
  reconnect's resubscribe.
- `OnNewSubscribe`: retained messages are re-delivered only if the broker did
  NOT resume a session already holding the subscription (`session_present`
  governs whether it "already exists").
- `Never`: never re-delivered at subscribe time.

We faithfully re-send the user's chosen options; we do not (and cannot)
suppress the spec-mandated interaction between retained replay and session
state. The `with_retain_handling` doc comment carries this note.

A related pre-existing behavior worth one sentence in the same doc comment:
a qos-raise by a second local subscriber also re-sends SUBSCRIBE, so with
`OnEverySubscribe` the broker replays retained messages to the connection —
existing subscribers on that pattern see the replay. True today with the
default filter; the knob merely makes it configurable.

## 5. The core-side options store

### 5.1 Shape

```rust
pub struct SubscriptionManagerActor<T> {
    ...
    /// Canonical MQTT 5 subscribe options per active broker filter.
    /// Invariant: key set == set of patterns with >= 1 active router
    /// subscription. Maintained by handle_subscribe / handle_unsubscribe /
    /// cleanup; read by handle_resubscribe_all and the conflict check.
    pattern_options: HashMap<ArcStr, SubscribeOptions>,
}
```

Core side only — `mqtt-topic-engine` is published standalone, has no rumqttc
dependency, and stays that way. The store is keyed by the same
`mqtt_pattern(): ArcStr` the engine's dedup and `get_topics_for_resubscribe`
use, so the join in §4 is a plain hash lookup. Single-threaded actor state; no
synchronization, same as `topic_path_cache`.

### 5.2 Lifecycle

**Subscribe (`handle_subscribe`).**
1. `pattern = topic.mqtt_pattern()` (already computed as `topic_patern_str`).
2. Conflict check per §2.4 — on conflict, respond `Err(OptionsConflict)` and
   return before touching the router.
3. `add_subscription` as today.
4. If `needs_subscribe` (first subscriber, or qos raise):
   `subscribe_raw(pattern, qos, &config.subscribe_options)` — for a qos raise
   these equal the stored options by the §2 invariant.
   - On `Err`: rollback the router entry exactly as today; the store is only
     written on success, so nothing to undo. (If the router rollback
     `topic_router.unsubscribe(&id)` itself *also* errors — a BUG-level
     condition, warn-only today — the router keeps a subscriber for a pattern
     with no store entry. This is the ONE known invariant-breach source; the
     §2.4 `or_insert` self-heal and the §4 warn-fallback exist precisely for it,
     so neither is dead code.)
5. On wire success (or when no subscribe was needed), ensure the store entry:
   `pattern_options.entry(pattern).or_insert(config.subscribe_options)`. For
   the establishing subscriber this inserts; for followers it is a no-op
   (options equal by the conflict check). `or_insert` also self-heals the
   (bug-only) case of an active pattern missing its entry.
   **Ordering is load-bearing:** this store write MUST happen strictly BEFORE
   the `response_tx.send(Ok(subscriber))`. If that send fails (the requester
   dropped its oneshot), `handle_subscribe` calls `handle_unsubscribe(&id)` for
   cleanup — which, on the now-empty pattern, does `pattern_options.remove`.
   Writing the store entry AFTER a failed send (or after that cleanup) would
   resurrect an entry for a dead pattern: a permanent leak that the reconnect
   join replays as phantom options and that makes the conflict check reject the
   next legitimate first subscriber against a ghost. Write-then-send closes this.

**Unsubscribe (`handle_unsubscribe`).**
- Router returns `(topic_now_empty, pattern)`.
- `topic_now_empty == true`: `pattern_options.remove(pattern)` alongside the
  broker unsubscribe — removed even if the broker unsubscribe errors, since
  the local subscription set (the invariant's ground truth) no longer contains
  the pattern.
- `topic_now_empty == false` — **the establisher leaves, others remain**: the
  entry PERSISTS untouched and the broker subscription is untouched. This is
  not a special case needing resolution: under reject-conflict, every
  coexisting subscriber holds *identical* options, so "the establisher" enjoys
  no privileged options to revert. The canonical options belong to the
  pattern, not to any subscriber, and nothing changes silently — on the wire
  or in the store — when any one subscriber departs.

**Resubscribe-all (`handle_resubscribe_all`).** Read-only join, §4.

**Shutdown/cleanup (`cleanup_active_subscriptions` and any
`topic_router.cleanup()` site).** `pattern_options.clear()` next to the router
cleanup, keeping the invariant trivially true at rest.

## 6. Public API

All in `core/src/client/subscription_builder.rs`, consuming-`self` like the
existing setters. `SubscribeOptions` fields change from private to
`pub(crate)` so the builder (same crate, different module) can assign them;
the type's public surface stays opaque. `RetainHandling` is already public and
re-exported (`core/src/client.rs:57`, `core/src/lib.rs:153`) — no export
changes needed.

```rust
/// Do not receive this client's own publications on this subscription
/// (MQTT 5 No Local). Requires an MQTT 5 connection: subscribing on a v4
/// connection with this set fails with `CapabilityError::RequiresV5`.
///
/// All subscribers to the same topic filter must agree on their subscribe
/// options — see `SubscriptionError::OptionsConflict`.
pub fn with_no_local(mut self, no_local: bool) -> Self {
    self.config.subscribe_options.no_local = no_local;
    self
}

/// Keep the RETAIN flag as the publisher set it instead of having the
/// broker clear it on forwarded messages (MQTT 5 Retain As Published).
/// Requires an MQTT 5 connection (fails fast on v4). Same-filter agreement
/// rule as `with_no_local`.
pub fn with_retain_as_published(mut self, retain_as_published: bool) -> Self {
    self.config.subscribe_options.retain_as_published = retain_as_published;
    self
}

/// Control when the broker delivers retained messages for this
/// subscription (MQTT 5 Retain Handling). Requires an MQTT 5 connection
/// (fails fast on v4). Same-filter agreement rule as `with_no_local`.
///
/// Note: a reconnect resubscribes on the wire, so retained-message replay
/// then follows this setting against the broker's session state
/// (`OnNewSubscribe` replays only if the session did not survive).
pub fn with_retain_handling(mut self, retain_handling: RetainHandling) -> Self {
    self.config.subscribe_options.retain_handling = retain_handling;
    self
}
```

New error variant in `core/src/routing/error.rs`:

```rust
/// Another active subscriber already holds this topic filter with
/// different MQTT 5 subscribe options. One connection carries one
/// subscription per filter, so divergent options cannot coexist:
/// subscribe with matching options or use a distinct filter.
///
/// Unsubscribe is processed asynchronously on a separate channel, so a
/// just-dropped subscriber may still hold the filter for a brief window —
/// a resubscribe with different options in that window can transiently see
/// this error even though the caller believes the filter is free.
#[error(
    "subscribe options conflict on '{pattern}': requested {requested:?}, \
     established {established:?}"
)]
OptionsConflict {
    pattern: ArcStr,
    requested: SubscribeOptions,
    established: SubscribeOptions,
},
```

(`SubscribeOptions` is already public, `Clone + Debug`, so carrying both sides
makes the error actionable without new exports.)

## 7. Implementation plan

Each step compiles green and passes the full gate (`check` / `test` /
`clippy --workspace --all-targets --all-features -D warnings` /
`+nightly fmt --check`). Guards land BEFORE the public setters so no commit
exists where a settable option can be silently dropped.

1. **Groundwork + v4 fail-fast (ONE commit).** These MUST land together:
   step 1's `pub(crate) fn requires_v5()` has no non-test caller until step 2,
   and `pub(crate)` items ARE subject to dead-code analysis in the non-test lib
   build that `clippy --workspace --all-targets -D warnings` runs (`#[cfg(test)]`
   uses don't count), so a step-1-only commit fails the mandated gate. Combined:
   - `core/src/client/subscribe_options.rs`: derive `PartialEq, Eq` on
     `SubscribeOptions`; make its three fields `pub(crate)`; add
     `requires_v5()`. Unit tests: default does not require v5; each knob alone
     trips the predicate (subscribe-side analogue of
     `each_v5_field_alone_trips_capability_predicate`).
   - v4 guards: backstop in the v4 arm of `BackendClient::subscribe_raw`
     (`core/src/backend/rumqttc/protocol.rs`), replacing the "nothing to reject yet"
     note; typed pre-check in `MqttClient::subscribe_with_config`
     (`core/src/client/async_client.rs`). Unit test in protocol.rs using the
     existing `v4_client()` helper: non-default options →
     `MqttClientError::Capability(CapabilityError::RequiresV5 { .. })`; default
     options still enqueue.
   This keeps the "guards before any public setter" ordering with no guardless
   intermediate commit.
2. **Conflict rule + store — `core/src/routing/subscription_manager.rs` and
   `core/src/routing/error.rs`.** Add `SubscriptionError::OptionsConflict`;
   add `pattern_options: HashMap<ArcStr, SubscribeOptions>` to the actor (and
   its two test constructors); implement the §5.2 subscribe/unsubscribe/
   cleanup lifecycle (including the write-before-send ordering).

   **Test harness — the existing `make_actor` is insufficient for the success
   paths.** It (a) drops the event loop (`let (client, _eventloop) = …`, so the
   binding dies at return) and (b) builds a `BackendClient::V4`. Both break the
   establishing-subscribe tests: the first subscriber has `needs_subscribe ==
   true` → `subscribe_raw` → `RequestChannelClosed` wire-failure rollback (store
   never written), and after step 1 the v4 backstop rejects any non-default
   options outright. So add a **V5 actor constructor that hands the event loop
   back and keeps it alive** in the test (the same discipline as
   `protocol.rs`'s `v4_client()` at :426-430, but v5). Actor unit tests on it:
   second subscriber same pattern + different options → `OptionsConflict` and
   router unchanged (this one alone is reachable on the old V4 `make_actor`
   since the conflict check precedes any wire call); equal non-default options
   coexist (single store entry); establisher unsubscribes while another remains
   → store entry persists; last subscriber leaves → entry removed;
   send-failure cleanup path removes the entry (§5.2). The "qos raise re-sends
   with stored options" assertion needs to observe `subscribe_raw` args —
   inherit step 3's observability resolution (below) rather than assume it.
3. **Reconnect persistence.** Rewrite `handle_resubscribe_all` per §4
   (store join, warn-on-missing fallback); drop the stale
   "default options / Track B" comment. Unit test: populate router + store,
   run `handle_resubscribe_all` — requires observing `subscribe_raw` args, so
   either assert via the store path only (state-level test) and defer wire
   assertions to step 5's broker test, or route through a v5 client whose
   eventloop is inspected; the broker integration test is the authoritative
   check.
4. **Public activation — `core/src/client/subscription_builder.rs`.** The
   three setters with the §6 doc comments. Sweep the now-stale prose:
   `subscribe_options.rs` module + struct docs ("no active setter"),
   `SubscriptionConfig::subscribe_options` field doc, `subscribe_raw` doc,
   `SubscriptionConfig` type doc ("MQTT 5 will add…"). Update
   `docs/COMPARISON_WITH_RUMQTTC.md` if it lists subscribe options as missing.
5. **Integration tests — `tests/subscribe_options_integration.rs`.**
   Broker-gated in the established style (`MQTT_BROKER_URL`, graceful no-op
   without a broker, `MQTT_REQUIRE_BROKER` to force): the §8 wire/behavioral
   rows.
6. **CHANGELOG + example.** Changelog entry; optionally extend an existing
   numbered example (e.g. a retained-message example gains
   `.with_retain_handling(RetainHandling::Never)`) rather than adding a new
   one.

*(6 commits, not 7: the original groundwork + v4-guard steps merge into step 1
to satisfy the dead-code gate — see step 1.)*

## 8. Test matrix

| # | Test | Kind | Assertion |
|---|---|---|---|
| 1 | Default options ≡ plain filter | unit (exists: `default_options_build_a_plain_filter`) | `build_v5_filter` with defaults == `Filter::new(topic, qos)` |
| 2 | Each knob reaches the wire | unit | `build_v5_filter` maps `no_local`→`nolocal`, `retain_as_published`→`preserve_retain`, each `RetainHandling`→`retain_forward_rule` (extend the existing 1:1 test) |
| 3 | `requires_v5` predicate | unit | default → false; each knob alone → true |
| 4 | v4 fail-fast, backstop | unit (protocol.rs, `v4_client()`) | `subscribe_raw` with non-default options → `Capability(RequiresV5)`; default options enqueue |
| 5 | v4 fail-fast, user-facing | integration (v4 broker URL) | `.with_no_local(true).subscribe()` on `protocol=4` → typed `CapabilityError::RequiresV5`, before any wire traffic |
| 6 | Two subscribers, same filter, divergent options | actor unit + integration | second subscribe → `SubscriptionError::OptionsConflict`; first subscriber unaffected; router/state unchanged |
| 7 | Two subscribers, same filter, equal non-default options | actor unit | both succeed; single store entry |
| 8 | Establisher unsubscribes, other remains | actor unit | store entry persists; no broker unsubscribe; after the last leaves, entry removed |
| 9 | QoS raise on an option-bearing pattern | actor unit | re-subscribe issued with stored options + raised qos |
| 10 | `no_local` behavioral | integration (v5 broker) | subscriber with `no_local` never receives the same client's own publish; a control subscriber (distinct filter) does |
| 11 | `retain_as_published` behavioral | integration | forwarded retained-flag matches publisher's when set; cleared when unset |
| 12 | `retain_handling` behavioral | integration | retained message pre-published; `Never` subscriber gets nothing at subscribe time, default subscriber gets it |
| 13 | Reconnect restores options | integration | subscribe with `retain_handling = Never` on a retained topic; force reconnect (broker restart or connection drop); after resubscribe no retained replay arrives (defaults would replay) — proves the store, not defaults, fed the resubscribe |
| 14 | Store invariant across lifecycle | actor unit | key set == active patterns after each of: subscribe, follower subscribe, partial unsubscribe, full unsubscribe, cleanup, AND the `response_tx.send(Ok).is_err()` → `handle_unsubscribe` cleanup path (§5.2 write-before-send: entry must be gone, not resurrected) |

## 9. Semver / edge notes

- **`SubscriptionError` gains a variant.** The enum is public
  (`errors::SubscriptionError`) and NOT `#[non_exhaustive]`, so this is
  technically breaking for exhaustive matches. This ships inside the
  unreleased v5-launch line (post-0.3 minor bump already owed), so it is free
  now; consider adding `#[non_exhaustive]` to `SubscriptionError` in the same
  breaking window so the next variant is not another break.
- **`SubscribeOptions` gains `PartialEq`/`Eq` and three builder-reachable
  fields** — purely additive.
- **Behavioral break: none reachable.** No setter existed before, so no user
  could hold a non-default option; every currently-possible program behaves
  identically (default options coexist under reject-conflict, resubscribe of
  defaults with defaults is a no-op change).
- **`no_local` vs shared subscriptions:** the spec forbids `no_local` on
  `$share/…` filters. Shared subscriptions are out of scope of this crate
  today; when they land, their design must add that cross-check — noted here
  so it isn't rediscovered on the wire.
- **`no_local` scope:** it suppresses the *broker's* echo of this client's own
  publishes. This library has no client-side loopback, so the knob's effect is
  exactly the broker-side one; no local special-casing.
- **Broker leniency:** some brokers accept but ignore v5 subscribe options
  they don't implement; the SUBACK does not report this. Out of our control —
  we guarantee the options are on the wire, `SubAckObserved` continues to
  surface outright rejections as today.
