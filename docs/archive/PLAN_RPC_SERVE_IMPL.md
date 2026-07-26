# PLAN: RPC `serve(handler)` + `responder_shared(group)` — implementation

*Step-by-step implementation plan for the RPC-service capstone. The design and all decisions live in `docs/DESIGN_RPC_SERVE.md`; **§9.0 "DECISIONS LOCKED" overrides everything else in that doc**, and §10 is the folded critic (B1 loop, S-priv `into_parts`, S1 where-clause, S2 framing, S3 double-serve doc, S4→abort, S5 tax). This doc is ONLY the ordered, committable step sequence.*

> **ARCHIVED — shipped in 0.4.0 (2026-07-26).** `serve` / `serve_with` /
> `serve_shared` / `responder_shared` are live in `core/src/client/rpc/`, with
> `ServeOptions::handler_timeout` and the bounded-concurrency loop. The
> "nothing implemented" status above was true only at drafting time.

Prerequisites (DONE): typed RPC (`call`/`responder`, Tasks #57–63) and MQTT 5 shared subscriptions (`.shared(group)`, `SubscribeOptions.share_group`, actor-layer guards, Tasks #72–77). This feature threads the already-shipped `share_group` slot into the responder and adds a push-mode `serve` loop over the existing pull `receive()` API.

## Anchors (verified against the current tree)

- **`RpcRequest`** — `core/src/client/rpc/responder.rs:175`: private fields `message: MessageT`, `client: MqttClient<F>`, `response_topic: String`, `correlation_data: Vec<u8>`, `_reply: PhantomData<ReplyT>`. `Deref<Target = MessageT>` (`:183`). **No `Drop`** → fields are destructurable in-module. `respond`/`respond_with` (`:200`/`:210`) take `self`, bound `F: Default + Clone + Send + Sync + 'static + MessageSerializer<ReplyT>`; `respond_with` does `options.set_correlation_data(self.correlation_data)` then `self.client.get_publisher::<ReplyT>(self.response_topic.as_str())?.publish_with(reply, options)`.
- **`MqttRpcResponder::new`** — `responder.rs:66`: v5 fail-fast, `create_subscription(topic_pattern, SubscriptionConfig::default())` — the `default()` is the **only** thing to generalize for `new_shared`. `receive()` (`:104`) returns `Option<RpcEvent<..>>`; `None` = subscriber closed. Second impl block bounds (`:91-97`): `MessageT: FromMqttMessage<PayloadT, F::DeserializeError>, PayloadT: Send + Sync + 'static, F: MessageSerializer<PayloadT> + Clone`. `dropped_messages()` at `:167`.
- **`RpcEvent`** — `responder.rs:35`: `ReceiveEvent<RpcRequest<..>, MessageConversionError<..>>`; the `receive()` loop already folds `DecodeFailed`/`Lagged`/`SubscriptionGranted`/`SubscriptionLost`.
- **`SubscriptionConfig`** — `routing/subscription_manager.rs:80`: `#[non_exhaustive]`, `pub(crate) subscribe_options: SubscribeOptions` (`:98`). `SubscribeOptions.share_group: Option<ShareGroup>` is `pub(crate)` (`subscribe_options.rs:59`) — both reachable from within `core`. Actor guards (`ShareGroupConflict`, `NoLocalOnShared`, v5-gate) already fire on the `create_subscription` path (this is exactly what $share Step 4's `guards_cover_create_subscription_path` test pinned).
- **`ShareGroup`** — public, re-exported at `core/src/lib.rs:153` and `client.rs`. Ergonomic contract `impl TryInto<ShareGroup, Error: Into<MqttClientError>>` proven by `SubscriptionBuilder::shared` (`subscription_builder.rs:203`).
- **caller log/abort conventions** — `rpc/caller.rs`: `dispatch_loop` (`:242`) matches every `ReceiveEvent`; `Lagged` → `warn!(missed, "…lagged; …callers will time out")` (`:268`); `SubscriptionLost` → `warn!`; JoinHandle aborted in `Drop` (`:66-73`). Mirror this log style for serve.
- **`RpcOptions`/`CallOptions`** — `rpc/options.rs`: `#[derive(Clone, Debug)]`, `pub(crate)` fields, `Default`, `builder() -> …Builder`, builder holds `opts` and `build(self)`. `ServeOptions` mirrors this exactly.
- **`generate_rpc_methods`** — `macros/src/codegen.rs:447`: destructures `(serializer_ty, publisher_client_expr, decode_serializer_expr, responder_client_expr, where_clause)` from the custom-serializer/default split (`:466`/`:484`); **both `where_clause` arms end in a trailing comma** (`:482`/`:499`) and already carry `F/S: … + MessageSerializer<#payload_type> + MessageSerializer<#response_ty>`. `responder` static emitted at `:568`, body `MqttRpcResponder::new(#responder_client_expr, Self::MQTT_PATTERN).await`.
- **`rpc_tokens`** — `macros/src/codegen_typed_client.rs:91`: returns `(serializer_ty, where_clause, decode_err)`; **both arms trailing-comma** (`:118`/`:131`). `generate_facade_responder` (`:144`) emits `responder(&self)` → `#struct_name::responder(&self.client).await`. Facade `Self` is the `XClient` wrapper, so handler/message bounds must name `#struct_name` explicitly (NOT `Self`).
- **Re-export sites** — `core/src/client/rpc/mod.rs` (`pub use options::{…}`, `pub use responder::{MqttRpcResponder, RpcEvent, RpcRequest}`); `core/src/client.rs:54-58`; `core/src/lib.rs:140-144`. Facade crate glob-re-exports core (new names flow automatically); facade `prelude` enumerates explicitly.
- **Integration/example precedent** — `tests/shared_subscriptions_integration.rs` header (`MQTT_BROKER_URL` default `mqtt://localhost:1883`, graceful skip, `MQTT_REQUIRE_BROKER`, distinct topics per test); `tests/rpc_integration.rs`; `examples/011_rpc_request_response.rs::serve` (`:69` — the hand-rolled `responder()` + `select!` + `match` + `respond` loop this feature replaces).

## Green gate (every step)

`cargo check --workspace` · `cargo test --workspace` · `cargo clippy --workspace --all-targets --all-features -- -D warnings` · `cargo +nightly fmt --check`. **Env caveat (unchanged from #49 / RPC plans):** `cargo test --all-features` fails at LINK on this Windows box (paho static lib), so **clippy-all-features is the all-features gate that actually runs**; tests run with default features. Broker integration tests run against `localhost:1883` (graceful skip without a broker; `MQTT_REQUIRE_BROKER=1` locally to force). One commit per step.

## Step ordering rationale

Core-before-macro (the RPC-plan spine): the generated `serve*`/`responder_shared` methods are thin glue over core `MqttRpcResponder`, so the core must exist and be independently testable (hand-written `serve` in a `#[tokio::test]`) before codegen emits calls into it. Within core, the `ReplyAddress`/`into_parts` refactor (Step 1) lands first as a **pure, behavior-preserving refactor** so its diff is reviewable in isolation and the pull API is proven byte-identical before any new surface builds on it. `ServeOptions` (Step 2) is pure types, so it precedes the loop that consumes it (Step 3). Broker tests split by layer, mirroring RPC: Step 3 carries core-level `#[tokio::test]`s against a hand-built `serve`; Step 5 carries the macro-generated-surface broker suite. This keeps every commit green on its own.

---

## Step 1 — Core `ReplyAddress<F>` + `RpcRequest::into_parts` (pure refactor, pull API byte-identical)

**Commit boundary:** the reply address is split out of `RpcRequest`; the pull `receive()`/`respond`/`respond_with` surface is source- and behavior-identical. Nothing new is reachable yet.

**Files:** `core/src/client/rpc/responder.rs`; `core/src/client/rpc/mod.rs`, `core/src/client.rs`, `core/src/lib.rs` (re-export `ReplyAddress`).

**Changes:**

- New `pub struct ReplyAddress<F> { client: MqttClient<F>, response_topic: String, correlation_data: Vec<u8> }` (no `ReplyT` param — it stays free, matching the design's `ReplyAddress<F>`).
- **Move** the reply logic off `RpcRequest` onto `ReplyAddress`, generic over the reply type at the method (not the struct):
  ```rust
  impl<F> ReplyAddress<F> {
      pub async fn respond<ReplyT>(self, reply: &ReplyT)
          -> Result<PublishReceipt, MqttClientError>
      where F: Default + Clone + Send + Sync + 'static + MessageSerializer<ReplyT>;
      pub async fn respond_with<ReplyT>(self, reply: &ReplyT, mut options: PublishOptions)
          -> Result<PublishReceipt, MqttClientError>
      where F: Default + Clone + Send + Sync + 'static + MessageSerializer<ReplyT>;
  }
  ```
  Receiver is `self` (by value) to preserve the current zero-clone move of `correlation_data` into `options.set_correlation_data(..)`; the reply arg stays `&ReplyT`. Body is the current `respond_with` verbatim (`get_publisher::<ReplyT>(self.response_topic.as_str())` etc.).
- `RpcRequest::into_parts(self) -> (MessageT, ReplyAddress<F>)` — destructures the (Drop-free) struct, returns the decoded message plus the address. `pub` (additive: gives pull users the same split serve uses).
- `RpcRequest::{respond, respond_with}` become **thin delegating wrappers**, signatures unchanged (still `self`, same bounds, same returns):
  ```rust
  pub async fn respond(self, reply: &ReplyT) -> Result<PublishReceipt, MqttClientError> {
      let (_msg, addr) = self.into_parts();
      addr.respond(reply).await
  }
  // respond_with likewise → addr.respond_with(reply, options).await
  ```
  The `RpcRequest` reply-impl block keeps its bound `F: Default + Clone + Send + Sync + 'static + MessageSerializer<ReplyT>` so the wrappers type-check; `Deref` and all field privacy unchanged.
- `receive()` construction of `RpcRequest { .. }` is untouched (still builds the full struct; the split happens on the consumer side).
- Re-export `ReplyAddress` alongside `RpcRequest` in `rpc/mod.rs`, `client.rs`, `lib.rs`.

**Why green in isolation:** pure refactor — the public pull signatures are byte-identical, so `tests/rpc_integration.rs`, example 011, and the responder unit tests compile and pass unchanged. `into_parts`/`ReplyAddress` are new public items (exempt from dead-code lints).

**Unit test (in `responder.rs`):** `into_parts_round_trips` — build an `RpcRequest` from parts (test-local constructor or via a fabricated meta), call `into_parts()`, assert the returned `MessageT` equals the input and the `ReplyAddress` carries the same `response_topic`/`correlation_data` (fields visible in-module). No broker.

**Gate:** full green gate. **Commit:** `refactor(rpc): split ReplyAddress out of RpcRequest via into_parts`.

## Step 2 — `ServeOptions` + builder (core, pure types)

**Commit boundary:** the options type exists, re-exported; nothing consumes it yet.

**Files:** `core/src/client/rpc/options.rs`; `core/src/client/rpc/mod.rs`, `core/src/client.rs`, `core/src/lib.rs` (re-exports).

**Changes** (mirror `RpcOptions` convention exactly — private fields, `Default`, `builder()`):

```rust
pub const DEFAULT_SERVE_CONCURRENCY: NonZeroUsize = /* 32 */;

#[derive(Clone, Debug)]
pub struct ServeOptions {
    pub(crate) concurrency_limit: NonZeroUsize,   // default 32
    pub(crate) reply_options: PublishOptions,     // default = PublishOptions::default()
}
impl Default for ServeOptions { /* 32, default reply_options */ }
impl ServeOptions { pub fn builder() -> ServeOptionsBuilder { .. } }

#[derive(Clone, Debug)]
pub struct ServeOptionsBuilder { opts: ServeOptions }
impl ServeOptionsBuilder {
    pub fn concurrency_limit(mut self, limit: NonZeroUsize) -> Self { .. }
    pub fn reply_options(mut self, options: PublishOptions) -> Self { .. }
    pub fn build(self) -> ServeOptions { self.opts }
}
```

- Doc the two knobs per DESIGN §3: `concurrency_limit(1)` = accept-ordered sequential (still spawned, panic-isolated); `reply_options` covers the `respond_with` QoS/user-props capability the push model would otherwise lose (correlation is always force-echoed). Note the S2 honest framing in the `concurrency_limit` doc: at the limit serve stops receiving and the subscriber's bounded buffer → grace → **drop** policy takes over — a bounded buffer with drop-on-overload, not broker flow-control; sustained overload loses requests whose callers time out; point at `dropped_messages()` for observability.
- Re-export `ServeOptions`, `ServeOptionsBuilder` next to `RpcOptions`/`RpcOptionsBuilder` in all three sites; add to the facade `prelude` (Step 6 touch-up if not here).

**Why green in isolation:** additive pure types; a `Default` unit test exercises them.

**Unit test:** `serve_options_default` — `ServeOptions::default().concurrency_limit == 32`; builder overrides `concurrency_limit`/`reply_options` and `build()` reflects them.

**Gate:** full green gate. **Commit:** `feat(rpc): add ServeOptions (concurrency_limit, reply_options)`.

## Step 3 — Core `serve` / `serve_with` loop + `new_shared` (the meat)

**Commit boundary:** `MqttRpcResponder` gains the push-mode service and the shared-group constructor; hand-written `serve` works end-to-end. No macro surface yet.

**Files:** `core/src/client/rpc/responder.rs`.

**Changes:**

- **Private config constructor + `new_shared`:** refactor `new` to delegate to a private `async fn new_with_config(client, topic, config: SubscriptionConfig) -> Result<Self, MqttClientError>` (v5 check + `try_into` + `create_subscription(topic_pattern, config)` + build `Self`). `new` = `new_with_config(client, topic, SubscriptionConfig::default())`. Add:
  ```rust
  pub async fn new_shared(
      client: MqttClient<F>,
      topic: impl TryInto<TopicPatternPath, Error: Into<MqttClientError>>,
      group: impl TryInto<ShareGroup, Error: Into<MqttClientError>>,
  ) -> Result<Self, MqttClientError>
  where F: Clone
  {
      let mut config = SubscriptionConfig::default();
      config.subscribe_options.share_group = Some(group.try_into().map_err(Into::into)?);
      Self::new_with_config(client, topic, config).await
  }
  ```
  Import `ShareGroup`. The actor-layer guards (`ShareGroupConflict`/`NoLocalOnShared`/v5) already cover this path — do not re-guard (DESIGN §1). Doc the S3 hazard on `new_shared`/`new`: one responder per client+topic; scale with `serve_shared` across **separate connections/processes**, never two serves on one connection (two same-group serves on one connection are NOT rejected and fan out every request twice → doubled side effects).

- **`serve` / `serve_with`** on a new impl block with the full bound set (DESIGN §2, S1):
  ```rust
  impl<MessageT, PayloadT, ReplyT, F> MqttRpcResponder<MessageT, PayloadT, ReplyT, F>
  where
      // MUST fully-qualify: with TWO MessageSerializer bounds on F below, the
      // shorthand `F::DeserializeError` is E0221 (ambiguous). The existing
      // receive() block gets away with the shorthand only because it has ONE
      // serializer bound. This mirrors the Step-4 macro form exactly.
      MessageT: FromMqttMessage<PayloadT, <F as MessageSerializer<PayloadT>>::DeserializeError>
          + Send + 'static,
      PayloadT: Send + Sync + 'static,
      ReplyT: Send + Sync + 'static,
      F: Default + Clone + Send + Sync + 'static
          + MessageSerializer<PayloadT> + MessageSerializer<ReplyT>,
  {
      pub async fn serve<H, Fut>(self, handler: H) -> Result<(), MqttClientError>
      where H: Fn(MessageT) -> Fut + Send + Sync + 'static,
            Fut: Future<Output = ReplyT> + Send + 'static
      { self.serve_with(handler, ServeOptions::default()).await }

      pub async fn serve_with<H, Fut>(self, handler: H, options: ServeOptions)
          -> Result<(), MqttClientError>
      where H: Fn(MessageT) -> Fut + Send + Sync + 'static,
            Fut: Future<Output = ReplyT> + Send + 'static
      { /* the B1 loop */ }
  }
  ```
  **Both** the core block (above) and the Step-4 macro must fully-qualify
  `<F as MessageSerializer<PayloadT>>::DeserializeError` — the bare
  `F::DeserializeError` is E0221 (ambiguous) here because the block carries two
  `MessageSerializer` bounds (plan-critic blocker). This is NOT a macro-only
  concern.

  **Step-3 imports to add to `responder.rs`** (only `use tracing::warn;` exists
  today): `tracing::debug` (the `SubscriptionGranted` arm), `std::sync::Arc`,
  `tokio::sync::Semaphore`, `tokio::task::JoinSet`, `std::future::Future` (the
  `Fut` bound), `crate::client::share_group::ShareGroup` (for `new_shared`).

- **The B1 loop (verbatim from DESIGN §10):**
  ```rust
  let sem = Arc::new(Semaphore::new(options.concurrency_limit.get()));
  let handler = Arc::new(handler);
  let reply_options = options.reply_options;
  let mut this = self;                 // receive() needs &mut
  let mut tasks = JoinSet::new();
  loop {
      tokio::select! {
          Some(joined) = tasks.join_next(), if !tasks.is_empty() => {
              if let Err(join_err) = joined {
                  warn!(?join_err, "RPC serve handler panicked; request dropped, caller times out"); // S5
              }
          }
          permit = sem.clone().acquire_owned() => {
              let permit = permit.expect("serve semaphore never closed");
              match this.receive().await {
                  None => break,                                   // S4: transport gone
                  Some(ReceiveEvent::Message(req)) => {
                      let (message, reply_addr) = req.into_parts();
                      let handler = handler.clone();
                      let reply_options = reply_options.clone();
                      tasks.spawn(async move {
                          let _permit = permit;                    // dropped on task end / panic (leak-safe)
                          let reply = (handler)(message).await;
                          if let Err(err) = reply_addr.respond_with(&reply, reply_options).await {
                              warn!(?err, "RPC serve reply publish failed; caller times out"); // §5b
                          }
                      });
                  }
                  Some(ReceiveEvent::DecodeFailed(err)) => { warn!(?err, "…decode failed; dropping, caller times out"); } // permit drops here (§5c)
                  Some(ReceiveEvent::Lagged { missed }) => { warn!(missed, "…serve lagged; those requests' callers time out"); }
                  Some(ReceiveEvent::SubscriptionGranted(g)) => { debug!(?g, "…"); }
                  Some(ReceiveEvent::SubscriptionLost(l)) => { warn!(?l, "…"); }
              }
          }
      }
  }
  // Clean close (None) and cancel (future dropped) both drop `tasks` → JoinSet aborts in-flight (S4: no drain).
  Ok(())
  ```
  Load-bearing details to keep in review: **owned permit moved into the task** (`acquire_owned`, `let _permit = permit;`) so a panicking handler releases its permit during unwind (the Semaphore+JoinSet leak trap); **continuous `join_next` reaping** every iteration guarded by `if !tasks.is_empty()` (JoinSet does not self-reap — awaiting only at close would leak one entry per request and defer panic logging); **acquire-before-receive** (at the limit, `acquire_owned` pends, select! only reaps until a task frees a permit — S2 bounded buffer, no deadlock); handler wrapped in `Arc<H>` once, cloned per task (no `Clone` bound on `H`); on the non-Message events the permit is simply dropped and the loop continues. Log wording/level mirrors `caller.rs`.

**Why green in isolation:** `serve` is a new method over the Step-1 `into_parts` split and Step-2 `ServeOptions`; core compiles and the hand-written `#[tokio::test]` exercises it. No generated code depends on it yet.

**Tests (this step):**
- Unit (no broker): reuse Step 1's `into_parts_round_trips`; `serve_options_default` lives in Step 2.
- Broker-gated `#[tokio::test]` (graceful skip, mirroring the RPC caller/responder step tests that publish directly), in `responder.rs` `#[cfg(test)]` or a small `tests/rpc_serve_core.rs`:
  - `serve_replies_end_to_end` — build a responder via `new`, `tokio::spawn` its `serve(handler)`, publish a request from a second client with `response_topic` + `correlation_data`, assert the reply lands on the response topic with the echoed token.
  - `handler_panic_isolated` — handler panics on one request, succeeds on the next; assert the service keeps replying (panic → `warn`, no loop death).
  - `ordering_at_limit_1` — `concurrency_limit(1)`; two requests with staggered handler delays; assert accept-order == reply-order (documented guarantee only at 1).
  - `decode_failure_continues` — publish a garbage payload then a valid request; assert only the valid one is answered and the service survives.
  These need the broker (they drive real delivery); the permit-non-leak/concurrency-overlap invariants are asserted at the generated-surface layer in Step 5. Mark broker-dependency in the file header.

**Gate:** full green gate (broker tests skip without a broker). **Review boundary:** run the critic agent after this step — the B1 loop (reaping, permit ownership, abort-on-close) is the correctness-critical core. **Commit:** `feat(rpc): MqttRpcResponder::serve/serve_with + new_shared`.

## Step 4 — Macro codegen: `serve_where_clause` helper + generated statics + facade

**Commit boundary:** the generated surface (`responder_shared`, `serve`, `serve_shared`, `serve_with`, `serve_shared_with`) exists on both the static struct and the `XClient` facade; the plain pull surface is unchanged.

**Files:** `macros/src/codegen.rs` (`generate_rpc_methods`); `macros/src/codegen_typed_client.rs` (facade + `rpc_tokens` mirror). No core changes.

**Changes:**

- **`serve_where_clause(message_ty)` helper (S1 — build ONCE, reuse across all serve methods, mirror in both files).** It appends to the existing trailing-comma `#where_clause`/`rpc_tokens` where-clause the extra bounds, parameterized by the message-type token (`Self` in the static layer, `#struct_name` in the facade layer, plus `H`/`Fut` idents):
  ```text
  #message_ty: ::mqtt_typed_client_core::FromMqttMessage<
          #payload_type,
          <#serializer_ty as ::mqtt_typed_client_core::MessageSerializer<#payload_type>>::DeserializeError
      > + ::std::marker::Send + 'static,
  #response_ty: ::std::marker::Send + ::std::marker::Sync + 'static,
  #payload_type: ::std::marker::Send + ::std::marker::Sync + 'static,
  H: ::std::ops::Fn(#message_ty) -> Fut + ::std::marker::Send + ::std::marker::Sync + 'static,
  Fut: ::std::future::Future<Output = #response_ty> + ::std::marker::Send + 'static,
  ```
  **S1 CRITICAL:** the `FromMqttMessage` error param is `<#serializer_ty as MessageSerializer<#payload_type>>::DeserializeError`, **NOT `F::DeserializeError`** — for `serializer = S` topics the responder's serializer is the concrete `S` (via `responder_client_expr = client.clone_with_serializer::<S>()`), so `F::DeserializeError` compiles for default-serializer topics and silently fails to compile for custom ones. `F/S: … + MessageSerializer<#payload_type> + MessageSerializer<#response_ty>` is already in both `#where_clause` arms (reply/request coding), so this bound is well-formed. Emit the base `#where_clause` (which for the custom-serializer arm also carries `F: Clone`, `#s: Default + …`) then splice these lines before the closing brace-less end (trailing comma makes concatenation mechanical).

- **`generate_rpc_methods` (static layer), added to the emitted RPC block** (all reuse `serializer_ty`, `payload_type`, `response_ty`, `responder_client_expr`, base `where_clause`):
  - `pub async fn responder_shared<F>(client: &MqttClient<F>, group: impl TryInto<ShareGroup, Error: Into<MqttClientError>>) -> Result<MqttRpcResponder<Self, #payload_type, #response_ty, #serializer_ty>, MqttClientError> #where_clause` → body `MqttRpcResponder::new_shared(#responder_client_expr, Self::MQTT_PATTERN, group).await`.
  - `pub async fn serve<F, H, Fut>(client: &MqttClient<F>, handler: H) -> Result<(), MqttClientError> #serve_where_clause(Self)` → `Self::responder(client).await?.serve(handler).await`.
  - `serve_shared<F, H, Fut>(client, group, handler)` → `Self::responder_shared(client, group).await?.serve(handler).await`.
  - `serve_with<F, H, Fut>(client, handler, options: ServeOptions)` → `Self::responder(client).await?.serve_with(handler, options).await`.
  - `serve_shared_with<F, H, Fut>(client, group, handler, options)` → `Self::responder_shared(client, group).await?.serve_with(handler, options).await`.
  - Fully-qualified `::mqtt_typed_client_core::…` paths per file convention (`ShareGroup`, `ServeOptions`, `Future`, `Fn`).

- **`codegen_typed_client.rs` (facade layer), extend the block next to `generate_facade_responder`** — one-line delegations, using `#struct_name` as the message-type token in `serve_where_clause`:
  - `responder_shared(&self, group)` → `#struct_name::responder_shared(&self.client, group).await`.
  - `serve(&self, handler)` → `#struct_name::serve(&self.client, handler).await`.
  - `serve_shared(&self, group, handler)`, `serve_with(&self, handler, options)`, `serve_shared_with(&self, group, handler, options)` — delegate to the matching statics.
  - Wire these into `generate_typed_client_impl` next to `responder_method` (guarded by `is_rpc()`), or emit them from `generate_facade_responder` renamed/extended. Keep `rpc_tokens` as the single source of the base where-clause; `serve_where_clause` consumes it.
  - **Docs (DECISION 3):** prominently document `serve` and `serve_shared` (and `responder`/`responder_shared`); leave `serve_with`/`serve_shared_with` lightly-documented (they generate but are the options escape hatch). Add the S5 tax note + the Arc-clone dance pointer (example) on `serve`'s doc, and the S3 "one responder per client+topic; scale across connections" note on `serve_shared`.

**Why green in isolation:** additive generated methods on per-topic generated types; the plain `call`/`responder` codegen is unchanged except additions. Everything delegates to Step-1/2/3 core that is already green. The full existing macro test suite (40 macros + 39 core) must stay green — no existing output changes.

**Codegen test (S1 regression guard):** add a `serializer = S` RPC topic to the macro/codegen test fixtures and assert `serve`/`serve_shared`/`serve_with`/`serve_shared_with` are generated **and compile** for it (this is the exact case where `F::DeserializeError` would silently break). A plain default-serializer RPC topic already exercises the other arm. Assert the methods are present on both the static struct and the facade.

**Gate:** full green gate. **Review boundary:** critic pass over the macro diff (the S1 where-clause is the trap). **Commit:** `feat(macros): generate serve/serve_shared/responder_shared RPC surface`.

## Step 5 — Broker integration tests (macro-generated surface)

**Commit boundary:** the observable feature, proven end-to-end through the generated API.

**Files:** new `tests/rpc_serve_integration.rs` (in the `shared_subscriptions_integration.rs` style: `MQTT_BROKER_URL` default `mqtt://localhost:1883`, graceful skip, `MQTT_REQUIRE_BROKER`, `protocol=5`, distinct `test/rpc/serve/…` topics per test; broker with `$share` support — mosquitto ≥ 2.0).

**Tests:**
- `serve_replies_end_to_end` — `client.foo().serve(handler)` spawned; a caller `rpc.foo().call(..)` returns the handler's reply (full generated round-trip).
- `serve_shared_splits_two_members` — two responders on **separate client connections** join the same group via `serve_shared("workers", ..)`; a caller fires N calls; assert every call gets a correct answer and the two members' served-counts sum to N with both non-zero (broker balances; assert set-level invariant, not per-message routing). Uses an `Arc<AtomicU64>` per member.
- `handler_panic_does_not_kill_service` — a handler that panics on a poison input; assert a subsequent normal call still succeeds (the panicked call times out).
- `concurrency_overlaps` — `concurrency_limit ≥ 2` (default) with handlers that sleep on a shared barrier/latch; assert two handlers are in flight simultaneously (measured elapsed ≈ one handler duration, not two) — the permit-non-leak / actual-overlap invariant. Contrast a `concurrency_limit(1)` variant that serializes (≈ two durations).
- `result_reply_domain_error_round_trips` — a `response = Result<T, E>` topic; handler returns `Err(E)`; caller receives `Ok(Err(E))` (domain error is the reply value, not an RPC error), and an `Ok` case returns `Ok(Ok(T))`.

Header note: broker-restart/reconnect for serve is not scripted (precedent: #49); the loop's abort-on-close is covered by dropping the spawned serve future in a test and asserting clean teardown.

**Why green in isolation:** tests only; skip without a broker.

**Gate:** full green gate + the suite against the local broker (`MQTT_REQUIRE_BROKER=1`). **Commit:** `test(rpc): broker integration for serve / serve_shared`.

## Step 6 — Example + CHANGELOG + docs

**Commit boundary:** the feature demonstrated and documented.

**Presentation (READ `docs/DESIGN_RPC_SERVE_USAGE_NOTES.md` before this step — it shapes Step 6 + the `serve`/`serve_shared` doc-comments, NOT the mechanics):**
- **Lead with plain `serve`.** In CHANGELOG/README give the plain-`serve`
  before/after **at least equal billing** with `serve_shared`; the scaled case is
  NOT the headline. (Demotes design §6(ii)'s "launch screenshot" framing to
  co-equal — wider audience is single-consumer apps.)
- **`concurrency_limit(1)` for single-hardware handlers** — in the `serve`
  doc-comment add, beyond the generic concurrency note: *"If your handler drives a
  single non-shareable resource (a serial port, one device, a modbus line), set
  `concurrency_limit(1)` — otherwise concurrent invocations will contend on it."*
- **`serve_shared` "not a job queue"** — in its doc-comment: *"This is not a work
  queue. A failed or panicking handler does not redeliver to another group member;
  reliability comes from the caller timing out and retrying. Cross-member ordering
  is not provided."*
- **Scaling = "across processes/pods"**, not in-process threads, in all promo prose
  (matches the S3 doc note's "separate connections/processes").
- **MQTT-5 requirement explicit and up front** in CHANGELOG/README; don't imply
  `serve` retrofits onto v3.1.1 request/response-over-topic systems.
- Example 015 shared-state handler stays **IoT-flavored** (device registry /
  simulated sensor pool / device-hub connection), **NOT a `pg_pool`** — same
  `Arc`-clone dance shown verbatim, in an idiom the target adopter recognizes.

**Files:** rewrite `examples/011_rpc_request_response.rs::serve` (`:69`) to the new surface (the perfect before/after: the hand-rolled `responder()` + `select!` + `match` + `respond` loop collapses to `serve`); new `examples/015_rpc_serve_shared.rs` (two in-process clients on separate connections joining `serve_shared("workers", ..)`, a caller fanning N requests, plus the §6iii `Arc`-clone-dance handler with shared state); `examples/README.md` (list line, section, link def — three touch points); `CHANGELOG.md` `[Unreleased] / Added`; facade `prelude` (add `ServeOptions` if not done in Step 2); README `## MQTT 5` RPC bullet.

**Changes:**
- Example 015 shows `client.get_temp().serve_shared("temp-workers", handler).await?`, the `Result`-reply flat case, and the honest double-clone verbatim so users copy the working shape instead of fighting `E0373` (mitigates the S5 `!Send`/`'static` confusion). The shared state is **IoT-flavored** (device registry / sensor pool / device-hub handle), not a SQL pool: `let (registry, served) = (registry.clone(), served.clone()); move |req| { let (registry, served) = (registry.clone(), served.clone()); async move { .. } }`.
- CHANGELOG `Added`: `serve(handler)` / `serve_with` push-mode RPC service on the responder + generated `client.foo().serve(..)`; `serve_shared(group, ..)` / `responder_shared(group)` for horizontally-scaled typed RPC services via `$share`; `ServeOptions` (concurrency default 32, reply options); bounded-concurrent-by-default with per-request panic isolation; abort-in-flight on close/cancel; see `examples/015_rpc_serve_shared.rs`. Note the pull `receive()`/`respond` API is unchanged and remains the full-visibility / per-request-v5-metadata escape hatch.

**Why green in isolation:** docs/examples only; examples compile under `cargo check --workspace`.

**Gate:** full green gate (doc tests + examples compile). **Review boundary:** second critic pass over the whole feature diff. **Commit:** `docs(rpc): serve example + CHANGELOG + README`.

---

## Test matrix

| # | Scenario | Kind | Broker? | Test fn (step) | Asserts |
|---|---|---|---|---|---|
| 1 | `into_parts` round-trip | unit (responder.rs) | no | `into_parts_round_trips` (S1) | message equals input; address carries same topic + correlation |
| 2 | `ServeOptions` default = 32; builder overrides | unit (options.rs) | no | `serve_options_default` (S2) | default `concurrency_limit==32`; builder round-trips both knobs |
| 3 | serve replies end-to-end (core) | integration | yes | `serve_replies_end_to_end` (S3) | hand-written serve answers a directly-published request with echoed token |
| 4 | Handler panic isolated (loop survives) | integration | yes | `handler_panic_isolated` (S3) | panicked request → `warn`, next request still answered |
| 5 | Ordering at `concurrency_limit(1)` | integration | yes | `ordering_at_limit_1` (S3) | accept-order == reply-order (only promised at 1) |
| 6 | Decode failure continues | integration | yes | `decode_failure_continues` (S3) | garbage payload dropped, service survives, valid request answered |
| 7 | S1 regression: serve* generated + compiles for `serializer = S` | codegen unit | no | serve-on-custom-serializer fixture (S4) | `#serializer_ty::DeserializeError` bound compiles; `F::DeserializeError` would not |
| 8 | serve replies end-to-end (generated surface) | integration | yes | `serve_replies_end_to_end` (S5) | `client.foo().serve(..)` + `rpc.foo().call(..)` full round-trip |
| 9 | `serve_shared` splits across 2 members / separate connections | integration | yes | `serve_shared_splits_two_members` (S5) | every call answered; per-member counts sum to N, both non-zero |
| 10 | Handler panic doesn't kill the generated service | integration | yes | `handler_panic_does_not_kill_service` (S5) | poison call times out; later normal call succeeds |
| 11 | Concurrency actually overlaps (permit non-leak) | integration | yes | `concurrency_overlaps` (S5) | default limit runs ≥2 handlers concurrently; limit-1 serializes |
| 12 | `Result`-reply domain error round-trips | integration | yes | `result_reply_domain_error_round_trips` (S5) | `Err(E)` → caller `Ok(Err(E))`; `Ok(T)` → `Ok(Ok(T))` |

Broker-dependent rows degrade to graceful skip without a broker (`MQTT_REQUIRE_BROKER=1` forces locally). The `--all-features` gate is clippy (paho link failure on Windows).

## Risks / watch-items

- **B1 reaping + permit-leak trap (the one that leaks silently).** JoinSet does not self-reap: awaiting only at shutdown leaks one entry per request served and defers panic logging while parked in `receive()`. The permit must be `acquire_owned` and **moved into the spawned task** so a panicking handler releases it during unwind — a permit acquired outside and dropped only on the happy path leaks capacity permanently under panics. Do not "simplify" the continuous `join_next` arm or the owned-permit move during review; row 4/11 are the tripwires.
- **S1 serializer where-clause trap.** The `FromMqttMessage` error param in `serve_where_clause` must be `<#serializer_ty as MessageSerializer<#payload_type>>::DeserializeError`, never `F::DeserializeError` — the latter compiles for default-serializer topics and silently fails only for `serializer = S` topics. Build the bounds once, mirror in both codegen files, and keep the Step-4 `serializer = S` codegen test as the permanent guard.
- **S3 double-serve fan-out (doc-only).** Two serves on one client+topic (even same group/options) are NOT rejected by the actor guards — each gets its own delivery channel and every request is handled and answered twice (doubled side effects; the caller silently takes the first reply). `serve(self)` prevents serve+pull on ONE responder, not two responders on one connection. This is a documented constraint on `serve`/`serve_shared`, not a code guard (matching the `$share` stance): one responder per client+topic; scale across separate connections/processes.
- **Always-spawn `Send + 'static` tax (S5) → confusing compiler errors.** Every handler/future/`MessageT`/`ReplyT` must be `Send + 'static`; a `!Send` capture (`Rc`, non-`Send` handle) or a future borrowing from the closure yields `E0373`/`Send`-bound errors that read cryptically. Mitigate with the `serve` doc note (the `catch_unwind`-based non-`Send` sequential variant is a named future option, not a v1 feature) and the example 015 Arc-clone dance shown verbatim.
- **S2 "backpressure" is local drop.** At the concurrency limit serve stops receiving, the subscriber's bounded mpsc (default 500, 2s grace) fills and **drops** already-ACKed requests; their callers time out and retry. Document as bounded-buffer-with-drop-on-overload, surface `dropped_messages()`, and never sell it as broker flow-control.
- **Windows `--all-features` link constraint.** `cargo test --all-features` fails at LINK (paho static lib); the all-features gate is clippy. Broker tests assume `localhost:1883` with MQTT 5 + shared-subscription support (mosquitto ≥ 2.0); reconnect for serve is not scripted (precedent: #49).
- **`self`-consuming `respond` vs serve's task.** `ReplyAddress::respond` takes `self` (zero-clone move of `correlation_data`); the spawned task owns its `reply_addr` and consumes it exactly once. Keep this ownership — a `&self` variant would force a `correlation_data` clone per reply and blur the one-reply invariant.

## What stays UNTOUCHED

- The pull API is **source- and behavior-compatible**: `MqttRpcResponder::{new, receive, dropped_messages}`, `RpcRequest::{respond, respond_with}` (same `self`-consuming signatures, same bounds, same returns via thin delegating wrappers), `Deref`, `RpcEvent`. `tests/rpc_integration.rs` and example 011's original loop compile unchanged.
- `call` / `call_with` / `responder` codegen (static and facade) — unchanged except for the added `responder_shared`/`serve*` methods; `rpc_tokens` gains a consumer (`serve_where_clause`) but its output is unchanged; both existing `where_clause` arms are appended-to, never edited.
- The `$share` machinery (`ShareGroup`, `SubscribeOptions.share_group`, `wire_filter`, actor guards, reconnect replay) — reused verbatim via `new_shared`; no new error surface, no new guard.
- No new dependencies (`Semaphore`/`JoinSet` are already-in-tree tokio). All new public items are new names (`ReplyAddress`, `ServeOptions`, `ServeOptionsBuilder`, `MqttRpcResponder::{new_shared, serve, serve_with}`, `RpcRequest::into_parts`, generated `responder_shared`/`serve*`) — additive, no shadowing.
