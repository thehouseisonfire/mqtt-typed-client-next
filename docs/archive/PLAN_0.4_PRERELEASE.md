# PLAN: 0.4.0 pre-release polish batch (A′ → B → D)

> **ARCHIVED — all three items landed before the 0.4.0 cut (2026-07-26).**

Status (historical): DRAFT for plan-critic. Sequential, one item per commit; single overall
code-review at the end. Scope = three additive/mechanical items that must land
before the 0.4.0 cut, because two of them change signatures that are free to
break pre-release and costly after.

**C (with_pattern reordering, #4) is DEFERRED** — extraction is positional
(`codegen.rs` bakes `wildcard_index`; `extract_topic_parameter` = `get_param(index)`),
so relaxing `check_pattern_compatibility` to a multiset is unsound (silent param
misassignment). Correct support needs a permutation-mapping design spanning
engine (semver-minor) + core + extraction — its own cycle, not pre-release polish.

Execution flow per item: implement → green-gate → commit. After D: one overall
code-review over the summed diff → fold → commit → then cut 0.4.0.

Green-gate = `cargo check --workspace` · `cargo test --workspace` ·
`cargo clippy --workspace --all-targets --all-features -- -D warnings` ·
`cargo +nightly fmt --check`.

---

## A′ — count-knob ergonomics (`usize` + panic-on-0, `NonZeroUsize` internal)

Executable spec: `docs/DESIGN_NONZERO_ERGONOMICS.md` (Fable-designed, approved).
Decision: public builder count-knobs take `usize` and panic on 0 with a named
message; internal fields keep `NonZeroUsize`; add `.sequential()`.

Concrete changes:

1. **`core/src/client/rpc/options.rs`**
   - `ServeOptionsBuilder::concurrency_limit(usize)` — `NonZeroUsize::new(limit)
     .expect("concurrency_limit must be > 0")`; add `/// # Panics` doc.
   - Add `ServeOptionsBuilder::sequential(self) -> Self` = `self.concurrency_limit(1)`,
     doc "Strictly sequential, accept-ordered service (`concurrency_limit(1)`)."
   - `RpcOptionsBuilder::response_channel_capacity(usize)` — same expect + `# Panics`.
   - Update the two unit tests in this file: `serve_options_builder_overrides_
     concurrency_limit` drops `NonZeroUsize::new(4)…` → `.concurrency_limit(4)`.

2. **`core/src/client/subscription_builder.rs`**
   - `SubscriptionBuilder::with_channel_capacity(usize)` — expect + `# Panics`.
     (Field `SubscriptionConfig::channel_capacity` stays `NonZeroUsize`.)

3. **Keep `NonZeroUsize`** on `SubscriptionConfig::channel_capacity` public FIELD
   (struct-literal path keeps the typed invariant). Do NOT touch.

4. **Config validation consistency** — `command_channel_capacity` /
   `unsubscribe_channel_capacity` are unvalidated `usize` and feed
   `tokio::sync::mpsc::channel` (`subscription_manager.rs:253`), which panics on 0.
   Add checks in `core/src/client/async_client.rs::connect_with_config`, right
   beside the existing `topic_cache_size` check (:70-76): 0 →
   `MqttClientError::ConfigurationValue("… must be greater than 0")`. This converts
   a post-CONNACK tokio panic into a clean pre-connect error at the single
   validation point.
   **Do NOT guard `event_loop_capacity`**: it feeds rumqttc's `flume::bounded(cap)`,
   and `flume::bounded(0)` is a valid rendezvous channel (no panic) — 0 is
   functional there, so rejecting it would be a behavior regression, not a fix.
   (Plan-critic corrected the earlier "rumqttc asserts >0" claim — false.)

5. **Do NOT touch `mqtt-topic-engine`** — released standalone; `CacheStrategy::new
   (usize)` with `0 = NoCache` is already the ergonomic door.

6. **`with_max_parked_messages(usize)`** stays as-is — 0 = "drop immediately" is
   meaningful.

7. **Tests** — `tests/rpc_serve_core.rs:197` and `tests/rpc_serve_integration.rs:269`
   build `NonZeroUsize::new(1).unwrap()` for the limit-1 cases; swap to
   `.sequential()`. Add
   `#[should_panic(expected = "concurrency_limit must be > 0")]` (and the matching
   message) tests for `concurrency_limit(0)` and `response_channel_capacity(0)` —
   pin the message, not a bare `#[should_panic]`.

8. **Doc cross-ref** — after adding `sequential()`, update the "Set to `1` for a
   strictly sequential…" paragraph in `concurrency_limit`'s doc
   (`options.rs:236-239`) to point at `sequential()`. `DEFAULT_SERVE_CONCURRENCY`
   stays a `pub const NonZeroUsize` (`options.rs:192`) — intentional residue, fine.

Non-breaking? Signature change `NonZeroUsize → usize` on public builder methods
IS technically breaking for anyone who already passes a `NonZeroUsize`, but all
in-repo call sites are ours and this is pre-release. Free now.

Commit: `refactor(options)!: count-knob builders take usize, panic on 0; add sequential()`

---

## B — server-side handler execution timeout (ROADMAP_v5 §3c)

Additive knob on `ServeOptions`: bound how long a single handler invocation may
run. On elapse: log + drop the in-flight task, publish NO reply (the library
cannot synthesize a generic `ReplyT` error value) — the caller's own RPC timeout
fires and it retries. Purpose: bound server resources against a wedged handler.

Concrete changes:

1. **`core/src/client/rpc/options.rs`**
   - `ServeOptions` gains `pub(crate) handler_timeout: Option<Duration>`, default
     `None` (unchanged behavior unless set).
   - `ServeOptionsBuilder::handler_timeout(mut self, timeout: Duration) -> Self`.
     Doc MUST state: (a) on elapse the task is dropped, NO reply is published, the
     caller's own RPC timeout fires and it retries; (b) **the yield-point
     limitation** — `tokio::time::timeout` only fires at handler `.await` points, so
     a handler wedged in blocking/CPU work (`std::thread::sleep`, busy loop) is NOT
     interrupted and holds its permit; the knob bounds async-pending handlers (slow
     DB, dead device), which is the common case; (c) users who want a reply on
     timeout should wrap their own `tokio::time::timeout` inside the handler and
     return a domain `Result::Err`. `Duration`, NOT a count → the A′ panic-on-0
     convention does not apply; a zero Duration is a valid instant-timeout, leave it.

2. **`core/src/client/rpc/responder.rs::serve_with`** — inside the spawned task,
   wrap the handler future:
   ```rust
   let reply = match handler_timeout {
       Some(dur) => match tokio::time::timeout(dur, handler(message)).await {
           Ok(reply) => reply,
           Err(_elapsed) => {
               warn!("RPC serve handler exceeded {dur:?}; dropping, caller times out");
               return; // permit released via `_permit` drop; no reply published
           }
       },
       None => handler(message).await,
   };
   ```
   Read `handler_timeout` out of `options` alongside `reply_options` before the
   loop (it's `Copy`), so the closure captures a plain `Option<Duration>`.

3. **Tests** — `tests/rpc_serve_integration.rs`: a handler that sleeps past a
   short `handler_timeout` → the call times out / errors (no reply arrives), and
   the service stays alive to handle a subsequent fast request (isolation, same
   shape as the panic test). Keep it timing-robust (generous caller timeout vs a
   very short handler_timeout).

4. **Example/docs** — optional one-line mention in 015 doc-comment or CHANGELOG;
   no new example. CHANGELOG `[Unreleased]` Added entry.

Depends on A′ (same `ServeOptions`/file). Critic-relevant (new serve-loop
behavior) — covered by the final overall review.

Commit: `feat(rpc): add ServeOptions::handler_timeout to bound handler execution`

---

## D — edition 2024 migration (core, macros, root; NOT engine)

MSRV already 1.85.1 (edition 2024 needs 1.85). Migrate the three workspace
members that are versioned together for the 0.4.0 line; keep `mqtt-topic-engine`
on 2021 (released standalone, migrate on its own cadence).

Concrete steps:

1. **First, while still on 2021**, run `cargo fix --edition --all-features
   --all-targets --workspace --exclude mqtt-topic-engine` — the migration lints only
   fire on the OLD edition (once on 2024 there's no next edition and the run is a
   no-op). `--all-features` is mandatory: core gates serializers (Cbor, Postcard,
   …) + TLS/ws behind features, and the clippy gate runs `--all-features`, so
   default-feature fix would leave gated code unmigrated. Review every rewrite by
   hand — do not blind-accept.
2. **Then** bump `edition = "2024"` in `core/Cargo.toml`, `macros/Cargo.toml`, and
   the root/workspace manifest (all four are `2021` today: root:13, core:4,
   macros:4). Leave `mqtt-topic-engine/Cargo.toml` at `2021`. Then full green-gate.
3. Known 2024 semantic shifts to eyeball in review:
   - RPIT lifetime capture (`impl Trait` now captures all in-scope lifetimes) —
     check the `serve*` / facade `-> impl Future` sites and any returned `impl
     Trait`; add `+ use<...>` bounds only if the compiler demands.
   - `let`-temporary drop-scope / tail-expression drop order changes — check
     `tokio::select!` bodies, `MutexGuard`-in-tail-expr, RAII permits.
   - `gen`/other new reserved keywords, `unsafe_op_in_unsafe_fn`, `static_mut_refs`.
4. Green-gate MUST include the full clippy + nightly-fmt (fmt rules can differ
   under 2024).

Last and solo (touches every file). No functional change intended.

Commit: `chore: migrate core/macros/root to edition 2024`

---

## After D — overall review + release cut (separate authorization gate)

- One code-review over the summed A′+B+D diff → fold → commit.
- Then 0.4.0 cut (own steps, not in this plan): showcase-README, close
  `[Unreleased]`, docs.rs render check (debt from 0.3), `cargo publish --dry-run`
  in order engine → core → macros → root.
