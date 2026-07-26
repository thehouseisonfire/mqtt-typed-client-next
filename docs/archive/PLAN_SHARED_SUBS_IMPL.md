# PLAN: MQTT 5 shared subscriptions (`$share`) — implementation

*Step-by-step implementation plan for ROADMAP §3d. The design and all decisions
live in `docs/DESIGN_SHARED_SUBS.md` (SHIP-WITH-TWEAKS, critic folded); this doc
is ONLY the ordered, committable step sequence. Read the design first —
especially §0 (decisions table) and §5.0 (no single subscribe funnel).*

> **ARCHIVED — shipped in 0.4.0 (2026-07-26).** `.shared(group)` and the
> `ShareGroup` newtype are live; the status line below was accurate only while
> the plan was unstarted.

*Original status:
PLAN + adversarial plan-critic (Fable), verdict SHIP-WITH-TWEAKS, all tweaks
folded — nothing implemented yet.*

*Plan-critic verdict: anchors verified exact against the tree; every DESIGN §0
row and all five design-critic findings assigned to a step. The load-bearing
deviation — "actor-produced `SubscriptionError`s surface typed on BOTH the
`subscribe_with_config` path AND the `create_subscription`/RPC path, so no
funnel duplicate is needed" — was traced and CONFIRMED CORRECT (the `:507`
flatten wraps only `subscribe_raw` wire errors, which every guard precedes).
Three tweaks folded: (1) `unsubscribe_uses_prefixed_filter` needs members on
SEPARATE connections and only subscriber-1 dropped (client alive) or the test
is vacuous; (2) the spawned-actor RPC-path test must keep the `controller`
(`shutdown_tx`) alive or the actor exits and races the command; (3)
`subscribe_with_opts` hardcodes `test/topic`, so the `$share`-pattern and
bound-`{param}` tests call `handle_subscribe` directly. Everything else
CONFIRMED CLEAN (green-gate chain, `Cow` typing, breaking-reject collides with
nothing, `.shared()` bound resolves for all three call forms).*

## Scope

Implements every DESIGN §0 decision: the public `ShareGroup` newtype (§2.4),
`share_group` as a fourth `SubscribeOptions` field with the wire prefix applied
only at the rumqttc boundary (§3.3), the two unsubscribe store-joins with
`error!`-on-missing posture (§3.3 critic finding #3), the dedicated
`ShareGroupConflict` reject (§4), the `no_local`×`$share` and
`$share`-in-pattern guards placed at the ACTOR layer per §5.0, v4 fail-fast via
the existing `requires_v5()` machinery (§5.1), free reconnect persistence (§6),
and the `.shared(group)` builder method (§2.2).

**Out of scope** (recorded in the design, not planned here):

- Subscription-identifier demux / multi-flavor-per-filter (DESIGN §4, §10.6).
- The RPC responder-group follow-ups `responder_in` / `serve_in` (DESIGN §8).
  This plan UNBLOCKS them by honoring §5.0 — every guard is enforced in
  `handle_subscribe`, which `create_subscription` (the RPC entry point) funnels
  into — but generates no RPC surface.
- Broader `$`-prefix hygiene (`$SYS` etc. stay subscribable literals, §7).

## Anchors (verified against the current tree)

- `SubscribeOptions` — `core/src/client/subscribe_options.rs:34`: three
  `pub(crate)` fields, `derive(Clone, Debug, Default, PartialEq, Eq)`,
  `requires_v5()` = `*self != Self::default()` (:52), `build_v5_filter` builds
  `Filter { path: topic.to_string(), .. }` (:60). The module doc (:18-22) still
  carries the reserved-slot prose ("`$share/…` groups … will be added together
  with that wiring") — goes stale in Step 2.
- `handle_subscribe` — `subscription_manager.rs:444`: computes
  `topic_patern_str = topic.mqtt_pattern()` (:459, the **bound** pattern — the
  actor receives the already-parameter-bound `TopicPatternPath`, so a leading
  `{param}` bound to `$share` IS visible here, critic finding #7), runs the #49
  conflict check (:464), `add_subscription` (:483), `subscribe_raw` (:487) whose
  wire error is **flattened to `SubscriptionError::SubscribeFailed`** (:507 —
  the §5.0 trap), `or_insert` store write before the response send (:524).
- `handle_unsubscribe` — `subscription_manager.rs:592`: on `topic_empty` does
  `self.pattern_options.remove(&mqtt_pattern);` **discarding the value** (:611),
  then `client.unsubscribe(mqtt_pattern.as_str())` (:613). Store-join site #1.
- `cleanup_active_subscriptions` — `subscription_manager.rs:387`: iterates
  `get_topics_for_unsubscribe()` (bare patterns) and unsubscribes each bare
  (:394). Store-join site #2. `pattern_options.clear()` at :441.
- `handle_resubscribe_all` — `subscription_manager.rs:542`: already joins
  store → `subscribe_raw(bare, qos, &options)`; the group rides along
  unchanged (DESIGN §6). No code change in this plan.
- `subscribe_raw` — `protocol.rs:204`: v4 arm rejects `options.requires_v5()`
  with `feature: "MQTT 5 subscribe options"` (:214); v5 arm calls
  `options.build_v5_filter(topic, qos)` (:224). Its doc comment: "every
  subscribe path (initial, qos-raise, resubscribe) flows through here".
- Typed-path pre-check — `async_client.rs:396`: `subscribe_with_config` rejects
  `requires_v5() && !self.is_v5()` before the actor round-trip.
- RPC bypass (§5.0): `MqttRpcCaller::new` (`rpc/caller.rs:125`) and
  `MqttRpcResponder::new` (`rpc/responder.rs:77`) call
  `subscription_handler().create_subscription(..)` directly — but
  `create_subscription` (`subscription_manager.rs:754`) sends
  `Command::Subscribe`, which the actor loop dispatches to `handle_subscribe`.
  **So `handle_subscribe` is the one point every subscribe passes through**,
  and actor-side guards there return typed `SubscriptionError`s through the
  response oneshot — never through `subscribe_raw`, never flattened.
- `SubscriptionError` — `routing/error.rs:17`: already `#[non_exhaustive]`;
  carries `OptionsConflict { pattern, requested, established }` from #49.
- `MqttClientError` — `client/error.rs:307`: `#[non_exhaustive]`, so a new
  `#[from]` variant for the `ShareGroup` validation error is additive.
  `From<Infallible> for MqttClientError` exists (:377) — needed for
  `.shared(&group)` via the blanket `TryFrom`-from-`From`.
- Builder precedent — `subscription_builder.rs:220`: `with_pattern(self, impl
  TryInto<TopicPatternPath, Error: Into<MqttClientError>>) -> Result<Self, _>`.
  `.shared()` mirrors this signature shape exactly.
- Test harnesses already in `subscription_manager.rs` tests: `make_actor` (v4,
  dead loop), `make_actor_v4_live` (:845 — the resubscribe oracle),
  `make_actor_v5` (:877 — live loop, wire success without a broker),
  `subscribe_with_opts` helper (:1186). Reuse all of them.
- Re-export sites: `core/src/client.rs:57` (`subscribe_options` types),
  `core/src/lib.rs:151-155` (root), `lib.rs errors` module (:283). The facade
  crate glob-re-exports core (`src/lib.rs:22`) — new types flow automatically.
- Integration-test style: `tests/subscribe_options_integration.rs`
  (`MQTT_BROKER_URL`, graceful skip, `MQTT_REQUIRE_BROKER`). Note: #49 shipped
  NO broker-restart reconnect test — reconnect is proven by the
  `make_actor_v4_live` oracle unit test. Same posture here.
- Examples: `013_subscribe_options.rs` + `examples/README.md` (three touch
  points: list ~:31, section ~:266, link def ~:492). `src/lib.rs`'s doc
  `examples` module stops at 010 — no doc-module entry needed for a new example.

## Green gate (every step)

`cargo check --workspace` · `cargo test --workspace` ·
`cargo clippy --workspace --all-targets --all-features -D warnings` ·
`cargo +nightly fmt --check`. Known env caveat: on this Windows box
`--all-features` fails at LINK (paho), so **clippy-all-features is the
all-features gate that actually runs**; tests run with default features. Broker
integration tests run against `localhost:1883` (graceful skip without a
broker). One commit per step.

## Step ordering rationale

Follows the design-suggested spine with one adjustment: the reconnect oracle
test (v4-live actor) lands in Step 2, not later — it needs only the
`share_group` field plus the existing `handle_resubscribe_all` join, and it
pins the §6 "reconnect is free" claim at the moment the field exists.
Guard-bearing steps (2, 4) land before the public setter (Step 5), preserving
#49's "no commit where a settable option can be silently dropped" invariant —
between Steps 2 and 4 the field is settable only crate-internally, and even
then a group mismatch already rejects via the derived-`PartialEq`
`OptionsConflict` (the dedicated `ShareGroupConflict` merely refines the error
in Step 4).

---

## Step 1 — `ShareGroup` newtype (core, pure-additive, no wiring)

**Commit boundary:** the public validated carrier type + its error + exports.
Nothing consumes it yet (public items are exempt from dead-code lints).

**Files:** new `core/src/client/share_group.rs`; `core/src/client.rs` (module
decl + re-export); `core/src/client/error.rs` (`MqttClientError` variant);
`core/src/lib.rs` (root + `errors` re-exports).

**Changes:**

- `pub struct ShareGroup(ArcStr)` with
  `derive(Clone, Debug, PartialEq, Eq, Hash)`.
- Validation per [MQTT-4.8.2-1..2] in one private `fn validate(&str) ->
  Result<(), ShareGroupError>`: reject empty; reject any of `/`, `+`, `#`
  (and NUL, which MQTT strings forbid globally). Constructor-validated so a
  `ShareGroup` is always wire-legal and everything downstream is infallible
  (DESIGN §2.4).
- `impl TryFrom<&str>`, `TryFrom<String>` (move the `String` into the `ArcStr`
  on success), `FromStr` (delegates), `Display` (the bare group name),
  `pub fn as_str(&self) -> &str`.
- **`impl From<&ShareGroup> for ShareGroup`** (cheap `ArcStr` clone) — REQUIRED
  so `.shared(&group)` satisfies the `TryInto<ShareGroup>` bound via the
  blanket `TryFrom`-from-`From` with `Error = Infallible` (critic finding #2);
  `From<Infallible> for MqttClientError` already exists.
- `#[non_exhaustive] pub enum ShareGroupError` (thiserror): `Empty` and
  `IllegalCharacter { ch: char }` (message cites the spec rule and shows the
  offending char). Add `MqttClientError::ShareGroup(#[from] ShareGroupError)` —
  additive, the enum is `#[non_exhaustive]`.
- Re-exports: `client.rs` → `pub mod share_group;` +
  `pub use share_group::{ShareGroup, ShareGroupError};`; `lib.rs` root next to
  the `SubscribeOptions` group; `ShareGroupError` also in `lib.rs::errors`.
  (Facade crate: automatic via the glob. NOT added to `prelude` —
  `RetainHandling` isn't either; the prelude stays minimal.)

**Unit tests** (in-module):

- `valid_group_parses` — `"workers".parse::<ShareGroup>()` ok; `Display` and
  `as_str` round-trip the input.
- `empty_group_rejected` — `""` → `ShareGroupError::Empty`.
- `wildcard_and_separator_chars_rejected` — each of `"a/b"`, `"a+b"`, `"a#b"`
  (and `"+"`, `"#"` alone) → `IllegalCharacter` with the right `ch`.
- `utf8_group_accepted` — e.g. `"воркери"` parses (UTF-8 is free, §2.4).
- `from_ref_is_infallible_clone` — `ShareGroup::from(&g) == g`.
- `try_from_string_and_str_agree`.

**Gate:** full green gate. Commit.

## Step 2 — `share_group` on `SubscribeOptions` + `wire_filter()` + v4 backstop message (the wire core)

**Commit boundary:** the internal carrier + the ONE place the `$share/` prefix
is computed. After this commit the subscribe wire path is fully group-correct
(SUBSCRIBE + reconnect replay + v4 fail-fast); unsubscribe joins follow in
Step 3.

**Files:** `core/src/client/subscribe_options.rs`;
`core/src/client/protocol.rs` (v4-arm feature string + tests);
`core/src/client/async_client.rs` (funnel pre-check feature string);
`core/src/routing/subscription_manager.rs` (one oracle test).

**Changes:**

- `subscribe_options.rs`:
  - Fourth field `pub(crate) share_group: Option<ShareGroup>` (`Default` =
    `None`). Derived `PartialEq` now includes the group → the #49 conflict
    identity and `requires_v5()` generalize with zero code (DESIGN §3.3).
  - ```rust
    /// The broker-facing filter path for `bare`: `$share/<group>/<bare>` when
    /// a group is set, `bare` unchanged otherwise. SUBSCRIBE and UNSUBSCRIBE
    /// must use the same form (the prefix is part of the wire identity).
    pub(crate) fn wire_filter<'a>(&self, bare: &'a str) -> Cow<'a, str>
    ```
    (`Cow::Borrowed(bare)` when `share_group.is_none()` — the hot default path
    allocates nothing.)
  - `build_v5_filter`: `path: self.wire_filter(topic).into_owned()`. Everything
    else untouched.
  - Module + struct docs: drop the now-false reserved-slot prose ("`$share/…`
    groups … deliberately absent"); describe the group as part of the filter's
    subscription identity on this connection.
- `protocol.rs`, v4 arm of `subscribe_raw`: specialize the feature string —
  `if options.share_group.is_some() { "MQTT 5 shared subscriptions ($share)" }
  else { "MQTT 5 subscribe options" }` (DESIGN §5.1). Same specialization in
  the `subscribe_with_config` pre-check (`async_client.rs:396`).

**Unit tests:**

- `subscribe_options.rs`:
  - `default_wire_filter_is_bare` — `wire_filter("sensors/+/temp")` ==
    `"sensors/+/temp"` and is `Cow::Borrowed`.
  - `group_wire_filter_is_prefixed` — group `workers` →
    `"$share/workers/sensors/+/temp"`.
  - `group_reaches_v5_filter_path` — `build_v5_filter` with a group set yields
    `Filter.path == "$share/workers/…"`, other slots unchanged; with no group
    equals the plain filter (extend the existing wire-slot tests).
  - `share_group_alone_requires_v5` — extend
    `each_option_alone_requires_v5` with the fourth field.
- `protocol.rs` (existing `v4_client()` helper):
  - `v4_subscribe_with_share_group_is_capability_error` — options with only
    `share_group` set → `Capability(RequiresV5 { feature })` and the feature
    string mentions `$share`.
- `subscription_manager.rs` (existing `make_actor_v4_live`, mirroring
  `resubscribe_feeds_stored_options_not_defaults` — the #49 oracle style):
  - `resubscribe_replays_share_group_from_store` — insert stored options with
    `share_group: Some(..)` for an active pattern; `handle_resubscribe_all` on
    the v4-live actor → `Err(ResubscribeFailed)` via the `RequiresV5` backstop.
    Proves the group rides the store through the reconnect join (a regression
    that dropped the group would resubscribe bare and return `Ok`). This is
    the unit-level half of DESIGN §6; the behavioral half is Step 6 row 12.

**Gate:** full green gate. Commit.

## Step 3 — Unsubscribe store-joins (the two wire sites; `error!` posture)

**Commit boundary:** UNSUBSCRIBE now uses the same wire form as SUBSCRIBE
(wire fact #1, DESIGN §1). Both call sites verified complete by the design
critic — these two are the only places that pass a bare pattern to
`client.unsubscribe`.

**Files:** `core/src/routing/subscription_manager.rs`
(`handle_unsubscribe`, `cleanup_active_subscriptions`).

**Changes:**

- `handle_unsubscribe` (:604-622): replace the discard-remove with a
  read-and-remove **in one step** (critic finding #5 — do NOT restructure into
  get-then-remove):
  ```rust
  let removed = self.pattern_options.remove(&mqtt_pattern);
  let wire = match &removed {
      Some(options) => options.wire_filter(mqtt_pattern.as_str()),
      None => {
          // NOT benign for shared subscriptions: unsubscribing bare while
          // the broker holds `$share/g/f` is a silent no-op — this client
          // stays a live group member dropping its round-robin share of the
          // GROUP's traffic (message theft, DESIGN §3.3). Best-effort bare
          // unsubscribe; the `$share` ghost is the known worst case.
          error!(topic_pattern = %mqtt_pattern,
              "BUG: no stored SubscribeOptions for an emptied pattern; \
               unsubscribing bare (a shared subscription would leave a \
               ghost group member)");
          Cow::Borrowed(mqtt_pattern.as_str())
      }
  };
  let res = self.client.unsubscribe(wire.as_ref()).await;
  ```
  (`error!`, not `warn!` — critic finding #3.) Store removal stays
  unconditional-before-wire, as today: the local subscription set is the
  invariant's ground truth even if the broker call errors.
- `cleanup_active_subscriptions` (:390-402): join each bare pattern from
  `get_topics_for_unsubscribe()` against `pattern_options` (`get`, not
  `remove` — `clear()` at :441 stays the single store teardown):
  same `Some → wire_filter` / `None → error! + bare` shape as above.

**Unit tests** (`subscription_manager.rs`; the actual wire string is not
observable through rumqttc's request channel — outgoing UNSUBSCRIBE events
carry only a pkid — so unit tests pin the store/join mechanics and Step 6's
broker test row 13 is the authoritative wire check, same division of labor as
#49 Step 3):

- `unsubscribe_missing_store_entry_still_unsubscribes_bare` — router holds a
  subscription, store deliberately emptied; `handle_unsubscribe` completes
  (no panic), pattern removed from router. (Pins the best-effort fallback
  path exists; the `error!` is by inspection.)
- Extend `unsubscribe_removes_store_entry_only_when_pattern_empties` to use
  options with `share_group: Some(..)` — proving the join compiles against a
  populated shared entry and the remove-once semantics are unchanged.
- `cleanup_clears_store` already covers the cleanup teardown; extend its setup
  with a shared entry so the new join runs under test.

**Gate:** full green gate. Commit.

## Step 4 — Actor-layer guards + dedicated errors (§5.0 — the correctness core)

**Commit boundary:** every cross-cutting reject exists, typed, at the one
point all subscribe paths pass (`handle_subscribe`), BEFORE the router is
touched and BEFORE any wire call — hence before the actor's
`SubscribeFailed` flatten can destroy it, and covering the RPC
`create_subscription` entry with zero extra code.

**Files:** `core/src/routing/error.rs`;
`core/src/routing/subscription_manager.rs` (`handle_subscribe`);
`core/src/client/subscribe_options.rs` (one `debug_assert`).

**Changes:**

- `routing/error.rs` — three additive variants (enum is `#[non_exhaustive]`):
  ```rust
  /// This topic filter is already subscribed on this connection with a
  /// different share group (or none). The broker delivers on the bare topic
  /// with no group marker, so one connection cannot carry two flavors of one
  /// filter without silently cross-delivering between groups. Join the other
  /// group from a separate client connection instead.
  ShareGroupConflict {
      pattern: ArcStr,
      requested: Option<ShareGroup>,
      established: Option<ShareGroup>,
  },
  /// `no_local` on a shared subscription is an MQTT 5 protocol error
  /// [MQTT-3.8.3-4]; a compliant broker would disconnect. Rejected before
  /// any wire traffic.
  NoLocalOnShared { pattern: ArcStr },
  /// The (bound) pattern's first segment is `$share`. Raw `$share/…`
  /// patterns subscribe on the wire but never match locally (messages
  /// arrive on the bare topic) — use `.shared(group)` instead.
  SharePrefixInPattern { pattern: ArcStr },
  ```
  Error `Display` strings per DESIGN §4/§7: actionable, pointing at separate
  connections / `.shared()`. (Groups render via `Option<ShareGroup>` `Debug`.)
- `handle_subscribe`, inserted at :460 — **before** the existing conflict
  check, before `add_subscription`, in this order:
  1. **`$share`-in-pattern** (§7, on the BOUND pattern — critic finding #7):
     `topic_patern_str.split('/').next() == Some("$share")` → respond
     `Err(SharePrefixInPattern { pattern })`, return. Covers literal patterns,
     `with_pattern("$share/…")`, a leading `{param}` bound to `$share`, and
     the RPC path alike (all arrive here). An UNBOUND leading `{param}`
     renders as `+` and correctly passes. The engine stays `$share`-illiterate.
  2. **`no_local` × `$share`** (§5.2): `config.subscribe_options.no_local &&
     config.subscribe_options.share_group.is_some()` → respond
     `Err(NoLocalOnShared { pattern })`, return.
  3. **Refined conflict check** (§4): in the existing
     `if let Some(established)` block, compare `share_group` FIRST — mismatch
     → `Err(ShareGroupConflict { pattern, requested, established })` (clone
     the two `Option<ShareGroup>`s, not the whole options); only then the
     existing whole-options `!=` → `OptionsConflict` (which now, by
     construction, fires only for equal-group/different-knobs divergence).
  No funnel duplicate in `subscribe_with_config`: these errors travel the
  `create_subscription` oneshot as `SubscriptionError` and surface typed on
  BOTH the typed path (`MqttClientError::Subscription(..)`) and any future RPC
  path — §5.0 permits a funnel early-out but it would be pure duplication.
- `subscribe_options.rs`: `debug_assert!(!(self.no_local &&
  self.share_group.is_some()), ..)` at the top of `build_v5_filter` — a free
  backstop that any future path which skirts the actor trips in tests.

**Unit tests** (`subscription_manager.rs`, on `make_actor_v5` /
`subscribe_with_opts`, plus a spawned-actor test for the RPC-shaped path):

- `two_groups_on_one_filter_conflict` — establish group `a`, subscribe group
  `b` → `ShareGroupConflict { requested: Some(b), established: Some(a) }`;
  store still holds `a`; router unchanged (second subscriber absent).
- `plain_vs_shared_on_one_filter_conflict` — establish bare (no group), then
  group `a` → `ShareGroupConflict { requested: Some(a), established: None }`;
  and the reverse order → `{ requested: None, established: Some(a) }`.
- `same_group_coexists` — two subscribers, same group → both Ok, ONE store
  entry (the §3.3 "dedup coherence restored" invariant).
- `equal_group_different_knobs_is_options_conflict` — same group, divergent
  `retain_handling` → `OptionsConflict` (NOT `ShareGroupConflict`): the check
  order is pinned.
- `no_local_on_shared_rejected` — options with both set →
  `NoLocalOnShared`, router untouched, no wire call (reachable even on the
  dead-loop `make_actor`: the guard precedes any wire).
- `share_prefix_pattern_rejected` — literal `TopicPatternPath::try_from("$share/g/jobs/#")`
  → `SharePrefixInPattern`.
- `bound_param_becoming_share_rejected` — pattern `"{head}/jobs"`,
  `bind_parameter("head", "$share")`, subscribe → `SharePrefixInPattern`
  (critic finding #7 pinned).
- `guards_cover_create_subscription_path` — the §5.0 proof: spawn a REAL actor
  via `SubscriptionManagerActor::spawn` with a live v5 client (keep the event
  loop alive), call `handler.create_subscription(pattern, config)` with
  `no_local + share_group` set — assert the returned error is the TYPED
  `SubscriptionError::NoLocalOnShared`, not `SubscribeFailed`. This is the
  exact shape `responder_in` will use; it must never see a flattened error.
  **Controller-liveness trap (plan-critic #2):** `spawn` returns
  `(controller, handler)`; the controller owns `shutdown_tx`, and `run()`
  selects on `shutdown_rx` — dropping the controller fires the shutdown arm and
  the actor exits, racing (and usually beating) the `Subscribe` command, so the
  test would get `ChannelClosed`/`ResponseLost` instead of `NoLocalOnShared`.
  Bind `let (_controller, handler) = SubscriptionManagerActor::spawn(..)` for
  the test's whole duration (same trap `make_actor_with_channels` documents at
  :907-912). Note: `subscribe_with_opts` (:1186) hardcodes `PATTERN =
  "test/topic"`, so the `$share`-pattern and bound-`{param}` tests
  (`share_prefix_pattern_rejected`, `bound_param_becoming_share_rejected`)
  cannot reuse it — call `handle_subscribe` directly with the arbitrary/bound
  pattern (plan-critic #3).

**Gate:** full green gate. Commit.

**Review boundary:** run the critic agent after this step — Steps 2–4 are the
correctness-critical core (wire identity, store joins, guard placement).

## Step 5 — Public `.shared(group)` builder method

**Commit boundary:** the feature becomes reachable. Guards (Steps 2, 4) are
already in place — no guardless exposure at any commit.

**Files:** `core/src/client/subscription_builder.rs`;
`core/src/client/subscribe_options.rs` (retain-doc note);
`docs/COMPARISON_WITH_RUMQTTC.md` (if it lists `$share` as missing/manual).

**Changes:**

- On `SubscriptionBuilder`, mirroring the `with_pattern` fallible precedent:
  ```rust
  pub fn shared(
      mut self,
      group: impl TryInto<ShareGroup, Error: Into<MqttClientError>>,
  ) -> Result<Self, MqttClientError> {
      self.config.subscribe_options.share_group =
          Some(group.try_into().map_err(Into::into)?);
      Ok(self)
  }
  ```
  Doc comment = DESIGN §2.2 verbatim in spirit: broker load-balances each
  message to exactly ONE group member across all clients; requires MQTT 5
  (fails fast on v4); the group is part of this filter's subscription identity
  on this connection (`ShareGroupConflict` on mismatch — join another group
  from a separate connection); not combinable with `with_no_local`
  ([MQTT-3.8.3-4] → `NoLocalOnShared`); retained messages are never delivered
  to shared subscriptions (spec §4.8.2) so the retain knobs are inert;
  reconnect rejoins the group (messages during downtime went to surviving
  members — that IS the feature; offline-member queueing is broker-defined,
  no promise either way). Name is `.shared`, resolved in DESIGN §10.1/§10.3.
- One-line "inert on shared subscriptions (spec §4.8.2)" note on
  `with_retain_as_published` / `with_retain_handling` docs (§5.2).

**Tests:** none new at this layer — the builder needs a connected `MqttClient`
(no offline constructor; #49's setters were likewise not builder-unit-tested).
Validation is Step 1's tests; plumbing is Steps 2/4's; the typed end-to-end
paths are Step 6. `.shared(&group)`, `.shared("literal")`, and
`.shared(owned_string)` all compiling is exercised by Step 6's tests/example.

**Gate:** full green gate (doc tests included). Commit.

## Step 6 — Broker integration tests + example + CHANGELOG

**Commit boundary:** the observable feature, demonstrated and documented.

**Files:** new `tests/shared_subscriptions_integration.rs`; new
`examples/014_shared_subscriptions.rs`; `examples/README.md` (list line,
section, link def — three touch points); `CHANGELOG.md` `[Unreleased]`.

**Changes:**

- `tests/shared_subscriptions_integration.rs`, in the established
  `subscribe_options_integration.rs` style (`MQTT_BROKER_URL` default
  `mqtt://localhost:1883`, graceful skip, `MQTT_REQUIRE_BROKER`, `protocol=5`;
  requires a broker with MQTT 5 shared-subscription support — mosquitto ≥ 2.0
  qualifies; use distinct `test/share/…` topics per test):
  - `shared_group_splits_delivery` — two clients, same group, same filter;
    publish N messages from a third client; assert every message is received
    EXACTLY once across the two members (sum == N, no duplicates) — the
    broker's balancing choice per message is not asserted, only the
    exactly-once-per-group invariant.
  - `plain_observer_sees_everything_shared_members_split` — add a plain
    subscriber on a separate connection to the same filter: it receives all
    N while the group still splits (the §4 "supported way" story).
  - `two_groups_same_filter_same_connection_rejected` — one client, `.shared("a")`
    then `.shared("b")` on the same topic → typed
    `MqttClientError::Subscription(ShareGroupConflict { .. })`; then plain
    (no group) on the same topic → also `ShareGroupConflict`.
  - `no_local_plus_shared_rejected_before_wire` —
    `.with_no_local(true).shared("g")` → `NoLocalOnShared` (broker never sees
    a protocol-error SUBSCRIBE; connection stays healthy — publish/subscribe
    something else afterwards to prove it).
  - `v4_shared_is_capability_error` — `protocol=4` + `.shared("g")` → typed
    `CapabilityError::RequiresV5` whose feature string mentions `$share`.
  - `share_literal_pattern_rejected` — `client.subscribe::<..>("$share/g/test/share/lit")`
    → `SharePrefixInPattern` (the §9 "break it proudly" behavior, pinned).
  - `unsubscribe_uses_prefixed_filter` — **two conditions are load-bearing
    (plan-critic #1), or the test is vacuous:** member 1 and member 2 must be
    on **separate client connections** (on one connection they are one router
    pattern with refcount 2 — dropping subscriber 1 leaves `topic_empty` false
    and NO unsubscribe is ever sent, so member 2 gets all N regardless), and
    drop **only member 1's subscriber** while keeping member 1's client +
    connection **alive** (dropping the whole client removes the group member at
    connection close and masks a bare-unsubscribe bug equally). Only then does
    the store-join UNSUBSCRIBE actually fire on a live connection. Then a small
    settle delay, publish N; assert member 2 receives ALL N. If the unsubscribe
    had gone out bare (the theft bug), the broker would still round-robin ~half
    the
    messages to the departed ghost and member 2 would observably lose them.
    This is the authoritative check for Step 3.
  - Broker reconnect replay: NOT automated (no scriptable broker restart in
    this suite; #49 set the precedent) — covered by Step 2's
    `resubscribe_replays_share_group_from_store` oracle. Note this in the
    test-file header.
- `examples/014_shared_subscriptions.rs` — the generic worker-split shape
  (DESIGN §10.5): two in-process clients join `ShareGroup` `"workers"` on a
  jobs topic (group parsed once from config-style input, passed by reference
  — showing the §2.2 idiom), a publisher fans in numbered jobs, each job
  printed by exactly one worker; plus a plain observer on its own connection
  seeing everything. Header note: the load-balanced typed-RPC-service capstone
  (`responder_in`, DESIGN §8) is the follow-up — per §8b the RPC framing is
  the launch story, but it cannot be exemplified until `responder_in` exists.
  Wire into `examples/README.md` (all three touch points).
- `CHANGELOG.md` `[Unreleased] / Added`: MQTT 5 shared subscriptions —
  `.shared(group)` on the subscription builder, public `ShareGroup` (validated,
  config-parseable), broker load-balancing across group members, one
  group-or-none per filter per connection (`ShareGroupConflict`), `no_local`
  cross-check (`NoLocalOnShared`), v5-only fail-fast, reconnect rejoins the
  group, see `examples/014_shared_subscriptions.rs`. Under **Changed** (the §9
  proud break): subscribing a literal `$share/…` pattern is now rejected with
  a typed error — previously it subscribed on the wire but silently delivered
  nothing locally.

**Gate:** full green gate + the integration suite against the local broker
(`MQTT_REQUIRE_BROKER=1` locally). Commit.

**Review boundary:** second critic pass over the whole feature diff (public
surface + tests), fold fixes, commit.

---

## Test matrix

| # | Scenario | Kind | Test fn | Asserts |
|---|---|---|---|---|
| 1 | `ShareGroup` validation (empty, `/` `+` `#`, UTF-8 ok) | unit (share_group.rs) | Step 1's six tests | constructor is the invariant gate; `From<&ShareGroup>` compiles/clones |
| 2 | Default options ⇒ bare wire filter | unit (subscribe_options.rs) | `default_wire_filter_is_bare` | `wire_filter` borrows, no prefix; existing `default_options_build_a_plain_filter` still green |
| 3 | Group ⇒ `$share/<g>/<bare>` filter | unit | `group_wire_filter_is_prefixed`, `group_reaches_v5_filter_path` | prefix reaches `Filter.path`; other wire slots untouched |
| 4 | Group alone trips `requires_v5` | unit | `share_group_alone_requires_v5` | derive-from-data predicate covers the fourth field |
| 5 | v4 + share ⇒ `RequiresV5` (backstop, `$share` feature string) | unit (protocol.rs, `v4_client()`) | `v4_subscribe_with_share_group_is_capability_error` | typed error at the unbypassable layer; message names `$share` |
| 6 | v4 + share ⇒ `RequiresV5` (typed user path) | broker integration (protocol=4) | `v4_shared_is_capability_error` | `.shared()` on v4 fails before wire, matchable |
| 7 | Two groups, one filter, one connection ⇒ reject | actor unit + broker integration | `two_groups_on_one_filter_conflict`, `plain_vs_shared_on_one_filter_conflict` / `two_groups_same_filter_same_connection_rejected` | `ShareGroupConflict` with both groups; store/router untouched; None-vs-Some both directions |
| 8 | Same group coexists; equal-group knob divergence stays `OptionsConflict` | actor unit | `same_group_coexists`, `equal_group_different_knobs_is_options_conflict` | one store entry; check order group-first pinned |
| 9 | `no_local`+share ⇒ `NoLocalOnShared`, typed path | actor unit + broker integration | `no_local_on_shared_rejected` / `no_local_plus_shared_rejected_before_wire` | reject before router/wire; connection unharmed |
| 10 | `no_local`+share ⇒ typed on the RPC-shaped (`create_subscription`) path | actor unit (spawned actor) | `guards_cover_create_subscription_path` | §5.0: error is `NoLocalOnShared`, NOT flattened `SubscribeFailed` |
| 11 | Literal `$share/…` pattern ⇒ rejected; bound `{param}`⇒`$share` ⇒ rejected | actor unit + broker integration | `share_prefix_pattern_rejected`, `bound_param_becoming_share_rejected` / `share_literal_pattern_rejected` | check runs on the BOUND pattern's first segment; engine untouched |
| 12 | Reconnect replays the prefixed filter | actor unit (oracle, `make_actor_v4_live`) | `resubscribe_replays_share_group_from_store` | stored group hits the v4 backstop ⇒ store (not defaults) fed the resubscribe; broker-restart test deliberately not automated (#49 precedent) |
| 13 | Unsubscribe uses the prefixed filter (no group ghost) | broker integration | `unsubscribe_uses_prefixed_filter` | surviving member receives 100% after the other leaves — a bare unsubscribe would steal ~half |
| 14 | Missing store entry on unsubscribe ⇒ `error!` + best-effort bare | actor unit | `unsubscribe_missing_store_entry_still_unsubscribes_bare` | no panic; router cleaned; fallback path exists (log level by inspection) |
| 15 | Group splits delivery; plain observer on 2nd connection sees all | broker integration | `shared_group_splits_delivery`, `plain_observer_sees_everything_shared_members_split` | exactly-once-per-group across members; observer gets N |

## Semver / CHANGELOG

Rides the unreleased post-0.3 v5-launch line; in fact almost entirely additive
(DESIGN §9):

- **Additive:** `ShareGroup`, `ShareGroupError`,
  `MqttClientError::ShareGroup` (enum is `#[non_exhaustive]`),
  `SubscriptionError::{ShareGroupConflict, NoLocalOnShared, SharePrefixInPattern}`
  (enum is `#[non_exhaustive]`), `SubscriptionBuilder::shared`.
- **Invisible:** the `pub(crate)` `share_group` field; its inclusion in the
  derived `PartialEq` only affects the crate-internal conflict check.
- **Behavioral break (deliberate, §9):** literal `$share/…` patterns are now
  rejected with a typed error. That configuration was a silent black hole
  (wire-subscribes, never locally matches) — converting it to an error is the
  fix. CHANGELOG **Changed** entry, written in Step 6.
- No existing program changes otherwise: no group was expressible before,
  `None == None`, `wire_filter` without a group is the identity.

## Risks / watch-items

- **The §5.0 actor-flatten trap (the one that bites silently).**
  `handle_subscribe` maps ANY `subscribe_raw` error to
  `SubscriptionError::SubscribeFailed` (`subscription_manager.rs:507`). A
  typed guard placed in `subscribe_raw` would therefore surface as an opaque
  `SubscribeFailed` on every actor-mediated path. This plan's placement rule,
  explicitly: `ShareGroupConflict`, `NoLocalOnShared`, and
  `SharePrefixInPattern` are produced ONLY inside `handle_subscribe`, before
  `add_subscription` and before any wire call, and travel the response
  oneshot — so they arrive typed on the typed path AND the RPC
  `create_subscription` path. `RequiresV5` for `$share` is produced at the
  `subscribe_with_config` pre-check (typed path) and at the `subscribe_raw` v4
  backstop (unbypassable; flattened if ever reached via the actor — today
  unreachable there, since nothing sets a group on a v4 connection past the
  guards, and RPC is v5-gated at construction). Step 4's
  `guards_cover_create_subscription_path` test pins all of this; do not
  "simplify" a guard down into `subscribe_raw` during review.
- **Check order inside `handle_subscribe` is load-bearing:** `$share`-pattern
  → `no_local`×share → group conflict → options conflict, all before
  `add_subscription` (no rollback path needed, mirroring #49). Reordering the
  conflict comparisons flips which error users see for mixed divergence
  (Step 4's `equal_group_different_knobs_is_options_conflict` pins it).
- **`remove()`-returns-value in `handle_unsubscribe`** (critic finding #5): a
  refactor into `get` + later `remove` reopens a window where the wire form
  and the store disagree. The Step 3 shape reads-and-removes atomically.
- **Broker split-behavior flakiness:** the broker chooses the member per
  message (round-robin typical, not guaranteed). Integration tests must assert
  set-level invariants (exactly-once-per-group, totals) — never "member A got
  message 1". `unsubscribe_uses_prefixed_filter` needs a settle delay between
  the drop (async unsubscribe channel) and the publishes.
- **`Cow` in `wire_filter`:** keeps the default path allocation-free but
  `build_v5_filter` still owns its `String` (rumqttc `Filter.path` demands
  it). If clippy objects to the borrow gymnastics anywhere, degrading to
  `String` is fine — it is two call sites on cold paths.
- **`responder_in` follow-up dependency:** the RPC follow-up threads
  `share_group` into the responder's `SubscriptionConfig` and relies ENTIRELY
  on this plan's actor-layer guards (DESIGN §8). If any Step 4 guard moves to
  `subscribe_with_config` during review, the follow-up silently loses its
  protection — the Step 4 spawned-actor test is the tripwire.
- **Env caveat:** `cargo test --all-features` does not link on this box
  (paho); the all-features gate is clippy. Broker tests assume
  `localhost:1883` with MQTT 5 + shared-subscription support (mosquitto ≥ 2.0).
