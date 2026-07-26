# PLAN: Typed RPC over MQTT 5 — implementation

*Step-by-step implementation plan for the flagship v5 feature. The design and
all decisions live in `docs/DESIGN_RPC.md`; this doc is ONLY the ordered,
committable step sequence. Read the design first.*

> **ARCHIVED — shipped in 0.4.0 (2026-07-26).** The "Status: PLAN, nothing
> implemented" line this file used to carry was true when it was written and has
> been wrong since. Typed RPC (`call` / `call_with` / `responder`, and later
> `serve` / `serve_shared`) is live in `core/src/client/rpc/`.

Prerequisite (DONE): the custom-serializer facade-lift (Task #51, commits
`58f0972` + `d7f1acd`). RPC codegen targets the unified `XClient<F>` facade
shape regardless of the topic's serializer.

## Anchors (verified against the current tree)

- `CapabilityError::RequiresV5 { feature: &'static str }` — `core/src/client/error.rs:130`,
  wrapped as `MqttClientError::Capability` (`error.rs:324`). Already produced by
  `publish_raw` on a v4 connection (`protocol.rs:157`).
- `BackendClient` = `pub(crate) enum { V4(..), V5(..) }` — `core/src/client/protocol.rs:28`.
  **No `is_v5()` yet.**
- `SubscriptionManagerHandler::create_subscription(&self, TopicPatternPath, SubscriptionConfig)
  -> Result<Subscriber<Bytes>, SubscriptionError>` — `pub(crate)`,
  `core/src/routing/subscription_manager.rs:700`. `MqttSubscriber::new(Subscriber<Bytes>, F)`
  wraps it (`subscriber.rs:101`).
- `MqttClient<F>` fields ALL private: `client: BackendClient`,
  `subscription_manager_handler: SubscriptionManagerHandler<Bytes>`, `serializer: F`,
  `state_rx` — `core/src/client/async_client.rs:29`. **No accessors, no stored
  `client_id`/`config`.**
- `PublishOptionsBuilder::{response_topic, correlation_data}` — `publish_options.rs:145/152`.
- `Mqtt5Meta::{response_topic, correlation_data}` under `MessageMeta::v5: Option<..>`
  — `message_meta.rs:97/99`.
- Macro parser: `Punctuated<syn::Expr, Comma>` — `macros/src/lib.rs:351`; `MacroArgs`
  struct `lib.rs:534`; `serializer =` path-only limitation `lib.rs:411-418`.
- Empty-payload skip in `MqttSubscriber::receive` — `subscriber.rs:137`.
- `Subscriber::Drop` best-effort UNSUBSCRIBE `try_send` — `routing/subscriber.rs:197`.
- Facade codegen shape (`XClient<F>` wrapper + `XExt` trait for `MqttClient<F>` +
  `client.x()`) — `macros/src/codegen_typed_client.rs:67`.

## Step ordering rationale

Core types first (Steps 1–4), macro last (Steps 5–6). The macro-generated
`call`/`responder` bodies are thin glue over the core `MqttRpcCaller` /
`MqttRpcResponder` API, so the core must exist and be independently testable
(hand-written call in a `#[tokio::test]`) before the macro emits calls into it.
The parser rewrite (Step 5) is decoupled from codegen (Step 6) so the risky
grammar change lands and goes green on the *existing* surface before any new
generated code depends on it.

---

## Step 1 — Internal accessors + `is_v5()` (core, pure-additive)

No behavior change; unlocks everything downstream.

- `BackendClient::is_v5(&self) -> bool` in `protocol.rs` — `matches!(self, Self::V5(_))`.
- `pub(crate)` accessors on `MqttClient<F>` in `async_client.rs`:
  - `pub(crate) fn is_v5(&self) -> bool` → `self.client.is_v5()`.
  - `pub(crate) fn subscription_handler(&self) -> &SubscriptionManagerHandler<Bytes>`.
  - `pub(crate) fn serializer(&self) -> &F` — the `MqttRpcCaller` re-exposes this
    publicly for the generated default-`F` decode path (see Step 3 / B2); today
    only `clone_with_serializer` reaches the private field.
  - NO raw-backend accessor: caller/responder publish via the existing
    `get_publisher` path, which already owns the backend.

**Gate:** `check` + `clippy` (no test needed; nothing observable). Commit.

## Step 2 — RPC core module: options + error types (core, pure types)

New module `core/src/client/rpc/` with `mod.rs`, `options.rs`, `error.rs`.

- `error.rs`: `RequestError<DE>` exactly as design §6 (`Timeout { elapsed }`,
  `Client(#[from] MqttClientError)`, `Decode(DE)`, `CallerClosed`),
  `#[non_exhaustive]`, `thiserror`.
- `options.rs`:
  - `RpcOptions` (caller-level): `default_timeout: Duration` (30 s),
    `response_topic_prefix: String` (`"rpc/reply"`), response-subscription
    channel capacity + QoS (reuse `SubscriptionConfig`; `qos` defaults to
    `AtLeastOnce` — expose it on the builder). Builder. **Validate the prefix**
    at `rpc_with()` (Step 3), not here: reject empty, wildcard chars (`+`/`#`),
    `{`/`}`, and leading `$` — an unvalidated prefix becomes a wildcard
    `TopicPatternPath`, the SUBSCRIBE succeeds, then every responder's
    `get_publisher(&response_topic)` rejects the wildcard and every call times
    out with no diagnostic (S3).
  - `CallOptions` (per-call): `timeout: Option<Duration>`, `qos: QoS` (default
    `AtLeastOnce`), user-properties pass-through; `into_publish_options()` helper
    that yields a `PublishOptionsBuilder` (response_topic/correlation_data filled
    later by the caller). Builder.
- Re-export `RequestError`, `RpcOptions`, `CallOptions` from
  `mqtt_typed_client_core` (and later the facade crate + its `prelude`, Step 7).

**Gate:** `check` + `clippy`. Commit.

## Step 3 — Caller: registry + dispatch task + `client.rpc()` (core, the meat)

`core/src/client/rpc/caller.rs`.

### Ownership diagram (B1 — get this right BEFORE coding)

The registry is its OWN Arc, held by three parties; the dispatch task holds ONLY
the registry Arc, **never** `Arc<CallerInner>`. Otherwise the task keeps the
inner alive, the inner holds the `JoinHandle` whose `abort()` is the only stop,
and neither ever drops → the subscription/task/`Subscriber` leak forever.

```
type Registry = Arc<Mutex<HashMap<u64, oneshot::Sender<Reply>>>>;

MqttRpcCaller<F>            = Arc<CallerInner<F>>        // Clone = clone the Arc
CallerInner<F> {
    client:        MqttClient<F>,
    response_topic: String,
    registry:      Registry,          // (A) one of three holders
    next_token:    AtomicU64,
    default_timeout: Duration,
    dispatch:      JoinHandle<()>,    // aborted in Drop for CallerInner
}
dispatch task              holds: Registry (B) ONLY  + Subscriber<Bytes>
PendingReply               holds: Arc<CallerInner<F>> (keeps inner alive while
                                  a call is in flight) + Registry (C) + token
                                  + oneshot::Receiver
```

- `Reply` (the design's `ReplyPayload`): `{ payload: Arc<Bytes>, meta: Arc<MessageMeta> }`.
  The raw channel yields `MessageType<Bytes> = (Arc<TopicMatch>, Arc<MessageMeta>, Arc<Bytes>)`,
  so payload is `Arc<Bytes>`, not `Bytes` (nitpick — cheap, don't be surprised).
- `instance_id`: 64-bit entropy from hashing a fresh
  `std::collections::hash_map::RandomState`, combined with a process-wide
  `AtomicU64` counter, hex-encoded. No new dependency (design §3). Hex avoids
  `/ + # { }`, satisfying the topic constraint (Open Risk #2).
- Response topic: `{prefix}/{instance_id}`. Build via
  `TopicPatternPath::new_from_string` (accepts a wildcard-free concrete string;
  Open Risk #2 RESOLVED).

### Construction (`MqttClient::rpc()` / `rpc_with(RpcOptions)` in `async_client.rs`)

1. `if !self.is_v5() { return Err(CapabilityError::RequiresV5 { feature: "typed RPC (request/response)" }.into()) }`.
2. Validate `response_topic_prefix` (S3).
3. `create_subscription(response_topic, config)` → `Subscriber<Bytes>`
   (awaits SUBSCRIBE enqueue on the shared connection — the no-first-call-race
   invariant, verified in `subscription_manager.rs:433-497`).
4. spawn dispatch task, move the `Subscriber<Bytes>` + a clone of the `Registry`
   into it; store its `JoinHandle` in `CallerInner`.

### Dispatch loop (S6 — handle every `ReceiveEvent` variant)

`Subscriber::recv` yields `ReceiveEvent::{Message, Lagged, SubscriptionGranted,
SubscriptionLost}`. Only `Message` is a reply:

- `Message`: read `meta.v5.correlation_data`, parse 8 BE bytes → `u64`,
  `registry.lock().remove(&token)`, `send(Reply)`. Missing/malformed/unknown
  token → `debug!` drop (unknown == late reply after timeout, benign).
- `Lagged`: `debug!` — dropped replies surface as caller-side timeouts (design §7).
- `SubscriptionGranted`/`SubscriptionLost`: `debug!`/ignore.
- stream `None` (shutdown): **drain** = drop every `Sender` in the registry;
  each receiver then observes `oneshot::error::RecvError`, which `await_reply`
  maps to `RequestError::CallerClosed` (S1 — you cannot *send* `CallerClosed`
  through `oneshot::Sender<Reply>`; dropping the sender is the mechanism). Exit.

The **critical section never spans `.await`**: every `registry.lock()` does one
`insert`/`remove` and unlocks. `std::sync::Mutex`.

### `PendingReply` guard

Holds `Arc<CallerInner<F>>` + `Registry` + `token` + `oneshot::Receiver<Reply>`.
`Drop` removes its own registry entry — covers all three exits with no leak:

- completed: dispatch already removed it; drop is a no-op;
- timed out: `tokio::time::timeout` fires, guard drops, entry removed, `Timeout`;
- cancelled (caller future dropped): guard drops, entry removed.

Methods: `token_bytes() -> [u8; 8]`, `await_reply(timeout) -> Result<Reply, RequestError<Infallible>>`
(the guard maps `Elapsed → Timeout`, `RecvError → CallerClosed`; the `Decode`
variant is added by the generated body).

**Invariant that makes the un-drained `abort()` correct (S1):** every
`PendingReply` holds `Arc<CallerInner>`, so `CallerInner` (hence `dispatch`)
cannot drop while any call is pending. Therefore `Drop for CallerInner` fires
only with an empty registry, and aborting without draining loses no waiter.
Add a test that asserts this (spawn a call, drop the last external caller clone,
assert the pending call still resolves or closes cleanly).

### Public building blocks the generated `call` body uses (design §3 sketch)

`register() -> PendingReply`, `response_topic() -> &str`, `client() -> &MqttClient<F>`,
`default_timeout() -> Duration`, and — **B2** — `serializer() -> &F` (the
default-`F` decode path: generated code runs in the *user* crate and cannot
touch `MqttClient`'s private `serializer` field; the `serializer = S` path uses
`S::default()` instead, see Step 6). Without this the plan detonates in Step 6
on the already-reviewed Step 3 surface.

`Drop for CallerInner`: `abort()` the dispatch `JoinHandle`; the task's
`Subscriber` then drops and best-effort UNSUBSCRIBEs.

**Gate:** `check` + `clippy` + a `#[tokio::test]` — **no fake responder needed**
(Open Risk #3 RESOLVED): `register()`, then `client.publish_with` directly to
`rpc.response_topic()` with `correlation_data = pending.token_bytes()`, then
assert `await_reply` returns those raw bytes. Plus the drop-invariant test above.
Graceful skip with no broker (mirror `serializer_macro_integration.rs`). Commit.

## Step 4 — Responder: raw-layer subscriber + reply handle (core)

`core/src/client/rpc/responder.rs`.

- `MqttRpcResponder<T, PayloadT, ReplyT, F>` on the raw `Subscriber<Bytes>`
  (via `create_subscription` on the request topic's `MQTT_PATTERN`, wildcards for
  unbound params), NOT `MqttSubscriber` (design §6): must NOT skip empty payloads
  (fieldless requests) and must apply its own skip.
- `receive() -> Option<RpcEvent<T, PayloadT, ReplyT, F>>`:
  - Missing `response_topic` OR `correlation_data` → `warn!` skip (non-RPC
    publisher wandered in).
  - Else decode `T` via `FromMqttMessage` (topic params + payload), yield
    `RpcEvent::Request(RpcRequest { .. })`; decode failure → `DecodeFailed`;
    `Lagged` forwarded. `RpcEvent<..>` = `ReceiveEvent<RpcRequest<..>, DecodeFailure<..>>`
    (design §6).
- `RpcRequest<T, ReplyT, F>`: `Deref<Target = T>`; holds `response_topic`,
  `correlation_data`, and a `MqttClient<F>` handle privately.
  - `respond(self, &ReplyT) -> Result<PublishReceipt, MqttClientError>` (takes
    `self`: one reply per request, enforced by move).
  - `respond_with(self, &ReplyT, PublishOptions) -> ...`.
  - Publishes via `client.get_publisher::<ReplyT>(&response_topic)` (reuses the
    existing wildcard/empty-topic validation — a hostile peer `response_topic`
    fails cleanly), echoing `correlation_data`. QoS 1 is already the
    `MqttPublisher::new` default (`publisher.rs:37`) — no explicit set needed.
- `Foo::responder(client)` v5 check: same `RequiresV5` fail-fast as `rpc()`.
- **Serializer selection is by instantiation, NOT a parameter (S2):** `respond`
  publishes with the responder's own `F`-slot. For `serializer = S` topics the
  generated `Foo::responder` passes `client.clone_with_serializer::<S>()` so the
  responder's `F` *is* `S` — request decode and reply encode both use `S` with
  zero core changes (mirrors `codegen.rs:277-298`). Handled in Step 6; core
  `respond` stays serializer-agnostic.

**Gate:** `check` + `clippy` + a round-trip `#[tokio::test]` (hand-written
responder + hand-written caller, both against a broker, graceful skip without).
Commit.

## Step 5 — Macro arg-parser rewrite (macros, additive to existing surface)

`macros/src/lib.rs`. Replace `Punctuated<syn::Expr, Comma>` with a custom
`syn::parse::Parse` impl (design §2):

- First token: `LitStr` pattern.
- Then a comma-separated list where each item is either a flag ident (ONLY
  `subscriber` / `publisher` exist as user idents today — `generate_typed_client`
  / `generate_last_will` are internal booleans, not writable; don't widen the
  grammar to them, nitpick) or `ident = <value>`, with the value of `response =`
  and `serializer =` parsed as a full `syn::Type`.
- Preserve current behavior: trailing commas accepted (today's
  `parse_terminated`), and flags / kv-pairs in ANY order/position.
- `MacroArgs` gains `response: Option<syn::Type>`; `serializer =` upgraded from
  path-only to full `syn::Type` (removes the `lib.rs:411-418` limitation, its
  "alias your generic first" workaround, and its error message).

**Gate:** `check` + `clippy` + the FULL existing macro test suite (40 macros +
39 core) MUST stay green — this step changes NO generated output, only widens
what parses (a `serializer = SimplePath` re-parsed as `syn::Type` yields a
token-identical `TypePath`). Add parser unit tests — but note `parse_macro_args`
takes `proc_macro::TokenStream`, **unconstructible outside a real macro
invocation** (S5): the rewrite must define the custom `Parse` type over
`proc_macro2::TokenStream` and test it via `syn::parse2` (`response = TempReply`,
`response = Result<A, B>`, `serializer = some::Path<Generic>`, trailing comma,
flags before/after kv-pairs). Commit.

## Step 6 — Macro codegen for RPC (macros)

Only reached now that Steps 1–5 exist.

- `codegen.rs`, static layer on the struct (design §2 low-level): generate
  `call` / `call_with` / `responder`, reusing `get_publisher_method_params` /
  `get_topic_format_and_args`. Generated `call_with` body = the design §3 sketch,
  with the **timeout extracted BEFORE `options.into_publish_options()` consumes
  `options`** (nitpick). Decode of the reply:
  - `serializer = S` topics → `S::default().deserialize(&payload)` (`S: Default`
    is already bounded on every serializer= path, Open Risk #1 RESOLVED at
    `async_client.rs:442-445`); encode via `get_publisher` which swaps to `S`
    internally.
  - default-`F` topics → `rpc.serializer().deserialize(&payload)` (the B2 public
    accessor). The `FacadeSerializer` token-substitution from #51 selects which
    branch to emit; mirror the blanket-vs-bounded `where` handling
    (`codegen_typed_client.rs:226-236`, Open Risk #5).
- Suppress the plain publish/subscribe surface (static AND facade) when
  `response =` is present, UNLESS re-enabled by the `publisher` / `subscriber`
  flags (design §2 semantics). Two current codegen couplings (S4):
  - `generate_builder_methods` bundles `default_pattern()` with `subscription()`
    — **keep `default_pattern()` always** (the RPC responder subscribes to
    `MQTT_PATTERN` and needs it); suppress only the user-facing subscribe surface.
  - `generate_last_will = generate_publisher` (`lib.rs:492`) — a last-will on an
    RPC request topic is the same silent footgun as plain `publish`; **suppress
    last-will together with the publish surface** under `response =`.
- `codegen_typed_client.rs`, facade layer (design §2 primary): `responder()` on
  `XClient<F>` next to `subscribe()`; a new `XRpcExt` ext trait impl'd for
  `MqttRpcCaller<F>` yielding `rpc.x() -> XCaller<F>` (mirrors `XExt` for
  `MqttClient<F>`). `XCaller<F>` owns a cloned `MqttRpcCaller<F>`; carries
  `call` / `call_with` delegating to the static layer.

**Gate:** `check` + `clippy` + full test suite + codegen unit tests asserting the
new methods are present and the plain surface is suppressed under `response =`.
Commit.

## Step 7 — Example + integration test + docs (workspace)

- `examples/01x_rpc.rs`: requester + responder in one binary, ping-pong shape of
  `001_ping_pong.rs`. Lead with the facade (`rpc.get_temp().call(..)` /
  `client.get_temp().responder()`).
- Integration test `tests/rpc_integration.rs`: full round-trip through the
  macro-generated surface, graceful skip without a broker.
- Re-exports: the facade crate glob-re-exports core (`src/lib.rs:22`), so the
  new types flow to the root automatically — but its `prelude` enumerates types
  explicitly (`src/lib.rs:26-38`); add `RpcOptions` / `CallOptions` /
  `RequestError` / `RpcEvent` (and the caller/responder handles) there (nitpick).
- `CHANGELOG.md` Unreleased/Added; README `## MQTT 5` section gains an RPC
  bullet; fix the stale `wincode`-default lines in `DESIGN_RPC.md` §10 (640/653)
  → bincode default / postcard for compactness (serializer strategy deferred).

**Gate:** full green (`check`/`test`/`clippy --workspace --all-targets
--all-features -D warnings`/`+nightly fmt --check`). Commit.

---

## Review boundary

Architectural review (critic agent) after Step 4 (the core RPC machinery is the
correctness-critical boundary: registry lifecycle, no-leak guard, dispatch
teardown, race invariant) and again after Step 6 (macro codegen correctness).
Fold fixes, then continue.

## Open risks — RESOLVED against the code (plan critic, folded)

All five pre-implementation risks were verified against the tree; none blocks
the plan. The two BLOCKERS the critic found were omissions in Step 3's
ownership/API story (B1 registry-Arc cycle, B2 default-`F` decode path), now
folded into Step 3 above.

1. **Serializer construction (`serializer = S`): RESOLVED — `Default`.**
   `clone_with_serializer::<S>()` = `clone_with_custom_serializer(S::default())`,
   bound `S: Default + Clone + Send + Sync + 'static` (`async_client.rs:442-445`);
   every serializer= codegen path already adds those bounds. Generated RPC
   bodies decode via `S::default().deserialize(..)`, encode via `get_publisher`.
   The default-`F` decode half is B2 (`MqttRpcCaller::serializer()`).
2. **`TopicPatternPath` from a concrete topic: RESOLVED — works.**
   `TopicPatternPath::new_from_string` accepts any wildcard-free string; literal
   subscriptions are already routine. Constraint: instance id avoids `/ + # { }`
   — hex satisfies it (ties to the S3 prefix validation).
3. **Step 3 self-containment: CONFIRMED, simpler than planned.** No fake
   responder — the test publishes directly to `rpc.response_topic()` with the
   token as `correlation_data` and asserts the raw reply bytes. No-race
   invariant holds (`subscription_manager.rs:433-497`).
4. **Responder serializer: RESOLVED by instantiation (S2).** `respond` uses the
   responder's `F`-slot; serializer= topics pass `clone_with_serializer::<S>()`
   in the generated `responder`. No serializer parameter on `respond`.
5. **Blanket vs bounded `where`: model confirmed** at
   `codegen_typed_client.rs:226-236` — serializer= drops the `F::DeserializeError`
   bound, the blanket `FromMqttMessage` covers it. Mirror on RPC methods.
