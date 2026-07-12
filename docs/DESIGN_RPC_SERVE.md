# DESIGN: RPC responder groups (`responder_in`) + `serve(handler)`

Status: DRAFT for review — no code written.
Scope: the capstone of the MQTT-5 + RPC + `$share` launch story: turn the typed
RPC responder into a *typed RPC service that scales to N instances*, with an
end-user surface that is short enough to screenshot.

Grounding: `core/src/client/rpc/responder.rs` (pull-based
`MqttRpcResponder`/`RpcRequest`), `core/src/client/rpc/caller.rs` (options/Arc
conventions), `core/src/client/subscription_builder.rs::shared` (the shipped
`$share` surface), `macros/src/codegen.rs::generate_rpc_methods`,
`macros/src/codegen_typed_client.rs::generate_facade_responder`.

---

## §0 Decisions table

| # | Question | Recommendation | Why (one line) |
|---|----------|----------------|----------------|
| 1a | What the handler receives | The **owned topic struct `MessageT`** (params + payload), not `RpcRequest` | serve owns the reply address; handler is a pure `Request -> Reply` function — the FP shape |
| 1b | What the handler returns | **Exactly `ReplyT`** — domain errors live in `response = Result<T, E>` | one error channel, already modeled in the topic declaration; no second `Result` layer to conflate |
| 1c | Handler bound | `H: Fn(MessageT) -> Fut + Send + Sync + 'static`, `Fut: Future<Output = ReplyT> + Send + 'static`; serve wraps `H` in an internal `Arc` (no `Clone` bound on `H`) | accepts closures **and** plain `async fn` items; direct bounds give the best type inference and error messages |
| 2 | Concurrency model | **Bounded concurrent by default** (spawn per request under a semaphore, default limit **32**); `ServeOptions::concurrency_limit(1)` = sequential/ordered | the launch story is throughput across N instances; a sequential default silently caps the whole `$share` group |
| 3 | Lifecycle | `serve(handler)` is a **plain future that runs until the subscription closes**, returns `Result<(), MqttClientError>`; user spawns/selects it (axum-`serve` shape) | zero magic: cancellation = drop the future; composes with `select!`, `spawn`, `JoinSet` for free |
| 4a | Handler domain error | Encoded in `ReplyT` (`response = Result<T, E>`); never touches the loop | it's an *answer*, not a failure |
| 4b | `respond()` publish failure | `warn!` + continue (caller times out) | nothing smarter exists; must not kill sibling requests |
| 4c | Decode failure / `Lagged` / handler panic | `warn!` + continue; panics are **contained by always spawning** the handler task (even at limit 1) | one bad request must never kill the service |
| 5a | Closure vs trait vs tower | **Plain generic `Fn` bounds** on `serve` (no named `Handler` trait in v1, no tower) | sexiest call site, best inference; a trait can layer on later, tower buys nothing here |
| 5b | Where `serve` lives | Core: `responder.serve(h)` / `serve_with(h, opts)`. Generated facade sugar: `client.foo().serve(h)`, `client.foo().serve_in(group, h)` | one-line headline on the facade; the core method stays macro-free and testable |
| 6 | `responder_in` shape | Generated `Foo::responder_in(client, group)` + facade `client.foo().responder_in(group)`; group is `impl TryInto<ShareGroup, Error: Into<MqttClientError>>` (same as `.shared()`) | mechanically threads a `ShareGroup` into the existing `SubscriptionConfig`; nothing else |

---

## §1 `responder_in(group)` — SHORT

The `$share` machinery is done: `SubscribeOptions.share_group:
Option<ShareGroup>`, actor-layer guards (`ShareGroupConflict`,
`NoLocalOnShared`, v4 fail-fast), reconnect replay. The responder subscribes
through exactly that path but currently hard-codes
`SubscriptionConfig::default()` in `MqttRpcResponder::new`. So:

### Core

```rust
impl<MessageT, PayloadT, ReplyT, F> MqttRpcResponder<MessageT, PayloadT, ReplyT, F>
where F: Clone
{
    /// Subscribe to the request topic as a member of a shared-subscription
    /// group: the broker delivers each request to exactly one member.
    pub async fn new_in(
        client: MqttClient<F>,
        topic: impl TryInto<TopicPatternPath, Error: Into<MqttClientError>>,
        group: impl TryInto<ShareGroup, Error: Into<MqttClientError>>,
    ) -> Result<Self, MqttClientError> { /* new() with share_group set */ }
}
```

Internally `new` and `new_in` share one private constructor taking a
`SubscriptionConfig`. No `ResponderOptions` struct in v1 — there is exactly one
knob today, and options structs are additive to introduce later (the
`RpcOptions` precedent). If a second responder knob ever appears (subscription
QoS, channel capacity), *that* is the moment to add `responder_with(options)`.

### Group parameter ergonomics

Same contract as `SubscriptionBuilder::shared`: `impl TryInto<ShareGroup,
Error: Into<MqttClientError>>` — accepts `"workers"`, a `String`, or a
pre-parsed `ShareGroup`. Validation (`ShareGroupError`) folds into the method's
existing `MqttClientError` return; no new error surface, no `Result` at the
argument position. The group is a runtime value (deployment config, like a
Kafka consumer-group id) — a `&str` at the call site is correct, not a smell.

### Generated

- Static: `Foo::responder_in<F>(client, group)` — same signature family as
  `Foo::responder`, plus the group parameter. Delegates to
  `MqttRpcResponder::new_in(#responder_client_expr, Self::MQTT_PATTERN, group)`.
- Facade: `client.foo().responder_in(group)` — delegates to the static.

That is the whole feature. Existing guards do the rest: a second flavor of the
same request filter on one connection is rejected with `ShareGroupConflict`
(e.g. one task calls `.responder()` and another `.responder_in("g")` on the
same client — exactly the cross-delivery hazard the `$share` design closed).
Document this in the method docs; do not re-guard.

### Naming

`responder_in("workers")` / `serve_in("workers", h)` — reads as "respond *in*
this group". The alternative `responder_shared(group)` is consistent with the
builder's `.shared(group)` but reads worse at the call site and the builder
precedent is a *modifier* on a builder chain, not a constructor name. Flagged
in §9 for a final call; recommendation is `_in`.

---

## §2 Handler signature + bounds

### What the handler receives: the owned topic struct

```rust
// conceptually:
handler: impl Fn(MessageT) -> impl Future<Output = ReplyT>
```

Not `RpcRequest`. Two reasons:

1. **Ownership of the reply.** `RpcRequest::respond(self, ..)` consumes the
   request — that is the pull API's one-reply-per-request guarantee. If the
   handler received the `RpcRequest`, either it must call `respond` itself
   (then `serve` adds nothing) or `serve` cannot respond after the handler
   consumed it. Splitting is the answer: `serve` internally destructures the
   request, keeps the private reply address (`response_topic` +
   `correlation_data` + client), and hands the handler only the decoded
   `MessageT`. The type system keeps enforcing exactly-one-reply — now inside
   `serve` instead of at the user's `.respond()` call.

2. **The FP shape.** The handler is a pure async function `Request -> Reply`.
   `MessageT` already carries everything the user declared: topic params
   (`req.device_id`) and `req.payload`. No `Deref` indirection, no
   `.respond()` plumbing, no correlation anywhere in user code.

What is lost relative to the pull API: per-request v5 metadata (user
properties) and `respond_with(reply, PublishOptions)`. Both remain available
via the pull `receive()` loop, which `serve` is sugar over, and reply-side
publish options get a `ServeOptions` knob (§3). Do **not** grow a second
"handler with meta" entry point in v1.

### What the handler returns: exactly `ReplyT`

The library already has the right two-layer error story, and `serve` must not
invent a third:

- **Remote/domain errors** are declared in the topic:
  `response = Result<f64, DivError>` makes `ReplyT = Result<f64, DivError>`.
  The handler returns that `Result` *as its ordinary return value*; the caller
  receives `Result<Result<f64, DivError>, RequestError<..>>` exactly as today.
  `?` works inside the handler body naturally when the reply type is a
  `Result` — this is the payoff of having modeled remote errors in the type.
- **RPC-machinery errors** (`RequestError`: timeout, transport, decode) are the
  caller's outer layer and never the handler's business.

Rejected alternative — `Fn(Req) -> Result<Reply, E>` with a serve-level `E`
meaning "don't reply": a no-reply is indistinguishable from a crash to the
caller (it times out), so it is a trap, not a feature. A handler that cannot
produce a `ReplyT` should declare `response = Result<..>` and say so in-band.
If a genuine drop-the-request escape hatch is ever needed, it is an additive
`serve`-variant later, not a complication of the flagship signature.

### The concrete bound

```rust
pub async fn serve<H, Fut>(self, handler: H) -> Result<(), MqttClientError>
where
    H: Fn(MessageT) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ReplyT> + Send + 'static,
    // fully-qualified: two MessageSerializer bounds on F make the bare
    // `F::DeserializeError` E0221-ambiguous (plan-critic blocker).
    MessageT: FromMqttMessage<PayloadT, <F as MessageSerializer<PayloadT>>::DeserializeError> + Send + 'static,
    ReplyT: Send + Sync + 'static,
    PayloadT: Send + Sync + 'static,
    F: Default + Clone + Send + Sync + 'static
        + MessageSerializer<PayloadT> + MessageSerializer<ReplyT>,
```

Rust-specific notes for review (the friction, made explicit):

- **`Fn`, not `FnMut`/`FnOnce`.** Concurrent dispatch (§3) means the handler
  is invoked while previous invocations are still running; `FnMut`'s `&mut`
  exclusivity is unsatisfiable there. This is not a loss: mutable state lives
  behind the captures (`Arc<Mutex<..>>`, `Arc<AtomicU64>`, a DB pool) — §6iii.
- **No `Clone` bound on `H`.** `serve` wraps the handler in an internal
  `Arc<H>` once and clones the `Arc` per spawned task. Requiring `H: Clone`
  would work for closures but is ceremony the caller can see; `Arc` is
  ceremony they can't.
- **`Fut: Send + 'static`** because each invocation is `tokio::spawn`ed
  (§3/§4c). `'static` is the one real ergonomic cost: the future cannot borrow
  from the closure's environment, so shared captures are cloned into the
  `async move` block (`let pool = pool.clone(); async move { .. }`). This is
  the standard Rust async-service dance (identical in axum/tonic); §6iii shows
  it once, honestly.
- **Why not `AsyncFn`** (stable since 1.85): `AsyncFn` bounds currently give
  no way to require the returned future to be `Send` (return-type-notation is
  not stable), and spawn-per-request needs `Send`. The classic
  `Fn(..) -> Fut + Fut: Future` pair accepts the same call sites — `|req|
  async move { .. }` closures **and** bare `async fn handle(req: GetTemp) ->
  TempReply` function items (a function item is `Fn(GetTemp) -> impl Future`)
  — with none of the limitation. Revisit when RTN stabilizes; switching the
  bound later is semver-compatible if it accepts a superset.

---

## §3 Concurrency model + default

### Options

**A — Sequential.** `receive → handler(req).await → respond → repeat`.
Simple, preserves per-responder ordering, natural backpressure (the
subscriber's 500-slot channel + grace/drop policy absorbs bursts).
Fatal flaw for the launch story: one slow handler (a 200 ms DB call) caps the
instance at 5 req/s, and — the `$share` tie-in — caps the **whole group** at
`5 × N`. "Scales to N instances" where each instance is a single-lane road is
a broken promise; users would discover it as mysterious tail latency under
load.

**B — Unbounded spawn-per-request.** Maximum throughput, but a burst or a
stuck downstream turns into unbounded task/memory growth. Also loses the
subscriber channel as a meaningful backpressure signal (serve would always
drain instantly).

**C — Bounded concurrent (recommended).** Spawn one task per request, gated by
a `tokio::sync::Semaphore` with a configurable limit; the receive loop `await`s
a permit *before* pulling the next request. At the limit, serve stops
receiving, the subscriber channel fills, and the existing buffer → grace →
drop policy takes over — the flow-control story the library already ships,
reused verbatim. `concurrency_limit(1)` degrades to sequential-with-ordering
for users who need it (still spawned, for panic isolation — §4c — but awaited
one at a time, so ordering holds).

### Default

**Bounded concurrent, limit 32.** Rationale for the number: high enough that
I/O-bound handlers (the common case: DB, HTTP, device round-trip) saturate a
core's worth of useful concurrency; low enough that a pathological handler
can't detonate memory; same order of magnitude as typical connection-pool
sizes, which is what the handler usually contends on anyway. It is a default,
not a law — flagged in §9.

Ordering caveat, stated in docs rather than solved: MQTT shared subscriptions
already provide no cross-member ordering, and RPC calls are independent
request/reply pairs — a caller awaiting `call()` observes its own reply
regardless of neighbor ordering. Concurrency inside one responder is therefore
consistent with what `$share` already means. Users with a genuine
per-responder ordering requirement set `concurrency_limit(1)` and don't join a
group with more than one member.

### `ServeOptions`

Private fields + builder, the `RpcOptions`/`CallOptions` convention exactly:

```rust
#[derive(Clone, Debug)]
pub struct ServeOptions {
    concurrency_limit: NonZeroUsize,   // default 32
    reply_options: PublishOptions,     // QoS / user props for replies; default = today's respond()
}
impl ServeOptions { pub fn builder() -> ServeOptionsBuilder { .. } }
```

`reply_options` covers the `respond_with` capability the push model would
otherwise lose (correlation data is still force-echoed, as `respond_with`
already guarantees). Every future knob (drain timeout, error hook — §9) is an
additive builder method.

---

## §4 Lifecycle / return shape

### Options

**A — Blocking future (recommended).** `serve(handler)` is an ordinary `async
fn` that runs until the subscription closes and returns `Result<(),
MqttClientError>`. The user decides where it runs:

```rust
responder.serve(handler).await?;            // foreground service, axum-style
tokio::spawn(client.foo().serve(handler));  // background
tokio::select! {                             // graceful shutdown
    _ = client.foo().serve(handler) => {},
    _ = shutdown.cancelled() => {},
}
```

**B — Self-spawning guard** (`serve` returns a `ServeHandle` that aborts on
drop, caller-side `JoinHandle` semantics). Rejected for v1: it hides a spawn,
invents a guard type to learn, and answers a question (`how do I stop it?`)
that Rust already answers for any future — drop it. It also mirrors nothing
else in this library, whereas A mirrors how `connection.run()`-shaped things
already read.

### Semantics of A, precisely

- **Consumes `self`** (`serve(self, ..)`). A responder is either pull-driven
  or serve-driven, never both; the move makes mixing unrepresentable and frees
  serve to destructure internals.
- **Clean end**: the underlying `receive()` returns `None` (connection
  shutdown / unsubscribe path) → serve stops receiving, **drains in-flight
  handler tasks** (awaits the JoinSet), then returns `Ok(())`. Draining on
  clean shutdown means an accepted request gets its reply if the connection
  outlives it; replies to a dead connection fail into the §5b policy.
- **Cancellation**: dropping the future (losing a `select!`, `abort()` on the
  spawn) drops the internal `JoinSet`, which **aborts in-flight handlers**.
  Abrupt-on-cancel / drain-on-clean-close is the standard tokio contract;
  documented. A `graceful_shutdown(token)`-style knob is deferred (§9) —
  `ServeOptions` has room for it additively.
- **Return type `Result<(), MqttClientError>`**: today no fatal in-loop error
  exists (everything in §5 is warn-and-continue), so the concrete v1 only ever
  returns `Ok(())` from the responder method — but the `Result` (a) makes the
  generated facade one-shots uniform, since `client.foo().serve(h)` performs
  the subscription *inside* the call and that genuinely fails
  (`RequiresV5`, topic errors, group validation), and (b) reserves the right
  to classify some future condition as fatal without a breaking change.

---

## §5 Error-handling policy — three classes, three answers

**(a) Handler domain error.** Not an error to the loop at all. It is encoded
in `ReplyT` by declaring `response = Result<T, E>` and returned by the handler
as its value (§2). Published like any reply; caller unwraps its inner
`Result`. The loop cannot even observe it — correct by construction.

**(b) `respond()` publish failure** (hostile/malformed peer `response_topic`
caught by `get_publisher` validation, serialize error, publish-time client
error). Policy: `warn!` with topic context, drop, continue. The caller times
out — which is precisely what the caller's `RequestError::Timeout` is for, and
there is no channel back to that caller other than the reply that just failed.
Killing the loop would convert one bad peer into a denial of service for every
other caller; it must not. (Note the asymmetry: a *malicious* response_topic is
the peer's fault; a *serialize* error is a local bug — both still land in
warn-and-continue because per-request isolation dominates, but the log line
should distinguish them.)

**(c) Decode failure / `Lagged` / handler panic.** All warn-and-continue; none
may kill the service:

- **Decode failure** (`ReceiveEvent::DecodeFailed`): `warn!` and continue. No
  reply is possible — the reply type is `ReplyT` and there is no wire-level
  "your request was garbage" frame in this protocol design; the caller times
  out. (The pull API exposes `DecodeFailed` for users who want to count or
  alert; `serve` deliberately trades that visibility for brevity.)
- **`Lagged { missed }`**: `warn!(missed)` and continue — mirrors the caller's
  dispatch-loop treatment; the missed requests' callers time out.
- **`SubscriptionGranted` / `SubscriptionLost`** (reserved, Track B): forward
  to `warn!`/`debug!` like the caller's dispatch loop does; continue.
- **Handler panic**: because every invocation runs in a spawned task — *even
  at `concurrency_limit(1)`* — a panic is contained by tokio and surfaces to
  serve as a `JoinError` from the JoinSet, logged with `warn!` and skipped.
  Always-spawn is the entire reason sequential mode still spawns: a raw
  `handler(req).await` inline in the loop would let one panicking request
  unwind the whole service. The caller of the panicked request times out.

No error channel / callback in v1. The pull `receive()` API *is* the
full-visibility escape hatch — it already exposes every one of these events as
typed values, and it stays. If field experience demands programmatic
observation inside serve (metrics hooks), `ServeOptions::on_error(impl
Fn(ServeError))` with a `#[non_exhaustive] ServeError` enum is a clean additive
extension (§9); designing that enum before anyone needs it is YAGNI.

---

## §6 The ergonomic surface

### (i) Simple in-process responder

```rust
// async fn — a plain function item is a valid handler:
async fn get_temp(req: GetTemp) -> TempReply {
    TempReply { value: read_sensor(&req.device_id).await, unit: req.payload.unit }
}

client.get_temp().serve(get_temp).await?;
```

or inline:

```rust
client
    .get_temp()
    .serve(|req: GetTemp| async move {
        TempReply { value: 21.5, unit: req.payload.unit }
    })
    .await?;
```

Compare with today's pull loop (responder + `while let` + `match` on
`RpcEvent` + manual `respond` + ignoring the error): ~12 lines to 4, and the
four remaining lines are all domain. `req` is the topic struct itself —
`req.device_id`, `req.payload` — no `Deref`, no correlation, no reply address.

### (ii) Scaled worker in a shared group — the launch screenshot

```rust
// Run this binary N times; the broker load-balances requests across the group.
client.get_temp().serve_in("temp-workers", get_temp).await?;
```

One line is the whole pitch: *typed RPC service, horizontally scaled, no
gateway, no correlation code, no topic strings beyond the one in the macro.*
The `Result` reply case is equally flat:

```rust
client
    .divide()
    .serve_in("math-workers", |req: Divide| async move {
        let DivRequest { numerator, denominator } = req.payload;
        if denominator == 0.0 {
            Err(DivError { message: "division by zero".into() })
        } else {
            Ok(numerator / denominator)
        }
    })
    .await?;
```

The handler returns `Result<f64, DivError>` because `response =` declared it —
the domain error is just the return value.

### (iii) Handler with shared state (pool, counter)

```rust
let pool = Arc::new(pg_pool);
let served = Arc::new(AtomicU64::new(0));

client
    .get_temp()
    .serve_in("temp-workers", {
        let (pool, served) = (pool.clone(), served.clone());
        move |req: GetTemp| {
            // Per-invocation clones: the future is spawned ('static), so it
            // can't borrow from the closure — it takes owned Arcs instead.
            let (pool, served) = (pool.clone(), served.clone());
            async move {
                served.fetch_add(1, Ordering::Relaxed);
                let value = pool.fetch_temp(&req.device_id).await;
                TempReply { value, unit: req.payload.unit }
            }
        }
    })
    .await?;
```

Honest note: the double clone (into the closure, then into each `async move`)
is the standard Rust async-service tax — axum/tonic handlers pay exactly it.
It should be shown verbatim in the example file so users copy the working
shape instead of fighting `E0373`. For an OCaml/F# reader: the outer closure is
the partially-applied environment; the inner clone exists because each
invocation's future outlives the call frame (it's shipped to a task), so it
must own its captures — Rust makes the capture-by-value explicit where a GC'd
runtime would share silently.

### Closure vs trait `Handler` vs `tower::Service`

| | Call site | Bounds/errors | Extensibility |
|---|---|---|---|
| **Plain `Fn` generic (recommended)** | `serve(\|req\| async move { .. })` — zero ceremony | Direct bounds → best inference, clearest compiler errors | A named trait can be layered later; middleware = wrap the closure (it's just a function) |
| Named `trait RpcHandler` + blanket impl for `Fn` | Same for closures, plus `impl RpcHandler for MyService` | Blanket impl + closures is a known inference pain point (turbofish, "expected fn" errors); RPITIT + `Send` bound needs the explicit `-> impl Future + Send` trait shape | Structs-as-handlers; but a struct handler is expressible today as `move \|req\| self_.handle(req)` |
| `tower::Service` | `poll_ready`/`call` ceremony, `Service<Req>` impls | Heavy; `BoxError` erasure fights the typed-reply story | The tower middleware ecosystem — which is HTTP-shaped and buys MQTT nothing |

Recommendation: **plain `Fn` bounds** on `serve` itself. Functions are the
interface — the most type-driven answer available, and the one that keeps the
flagship call site clean. The trait row is explicitly *not* burned: if 0.5
wants `client.foo().serve(MyService)`, introduce `trait RpcHandler` with a
blanket impl and relax `serve`'s bound to it; because the blanket impl covers
every `H` the old bound accepted, existing call sites keep compiling (the
residual risk is inference-only, acceptable across a minor with a changelog
note). tower is rejected, not deferred.

### Where `serve` lives — both layers, each earning its place

```text
core (hand-written, testable without macros):
    responder.serve(handler)                       // consumes the responder
    responder.serve_with(handler, ServeOptions)

generated facade (the headline):
    client.get_temp().serve(handler).await?                  // = responder().await?.serve(h)
    client.get_temp().serve_in("group", handler).await?      // = responder_in(..).await?.serve(h)
    client.get_temp().serve_with(handler, opts).await?       // options variant
    client.get_temp().serve_in_with("group", handler, opts)  // see §9 — may cut
```

The facade one-shots win the call-site comparison decisively:
`client.get_temp().serve_in("temp-workers", get_temp)` reads
subject-verb-object with zero intermediate bindings, and there is nothing the
intermediate responder value is *for* under the push model — you'd bind it
only to immediately consume it. The core methods remain the composition point
(pull users upgrading, tests, non-macro users) and keep all real logic out of
codegen. Static forms (`GetTemp::serve(client, h)`) follow for free since the
facade delegates through them — consistent with `call`/`responder` today.

---

## §7 Codegen impact

All changes are additions inside the existing RPC-only branches; non-RPC topics
generate nothing new.

**`macros/src/codegen.rs::generate_rpc_methods`** — add to the emitted block:

- `pub async fn responder_in<F>(client, group: impl TryInto<ShareGroup, Error:
  Into<MqttClientError>>) -> Result<MqttRpcResponder<..>, MqttClientError>` —
  body: `MqttRpcResponder::new_in(#responder_client_expr, Self::MQTT_PATTERN,
  group)`. Reuses `#where_clause` / `#serializer_ty` /
  `#responder_client_expr` untouched.
- `pub async fn serve<F, H, Fut>(client, handler: H)` and `serve_in`,
  `serve_with` variants — body: `Self::responder(client).await?.serve(handler)
  .await` etc. **New codegen wrinkle**: these are the first generated methods
  with extra type parameters beyond `F`, so the emitted `where` clause is the
  existing `#where_clause` tokens **plus** the `H`/`Fut` bounds. Since
  `#where_clause` is a self-contained `where …,` token stream ending in a
  comma, appending is mechanical concatenation — but it must be built once in a
  helper (e.g. `serve_where_clause()`), not duplicated across the four
  methods, and mirrored in `codegen_typed_client.rs::rpc_tokens` for the
  facade. The handler bounds name `Self`/`#response_ty` directly:
  `H: Fn(Self) -> Fut + Send + Sync + 'static, Fut: Future<Output =
  #response_ty> + Send + 'static` (with fully-qualified `::std::…` paths, per
  the file's convention).

**`macros/src/codegen_typed_client.rs`** — extend the facade block next to
`generate_facade_responder`:

- `responder_in(&self, group)`, `serve(&self, handler)`, `serve_in(&self,
  group, handler)`, `serve_with(..)` — one-line delegations to the statics,
  same `rpc_tokens()`-derived where clauses plus the `H`/`Fut` bounds.

**Serializer subtlety** — nothing new to solve: every generated method
delegates through `#responder_client_expr`, which already swaps in the
concrete `S` for `serializer = S` topics; `serve`'s `F: MessageSerializer<
#response_ty>` requirement is already in both existing `where_clause` arms
(reply encoding was needed by `respond` all along).

**Core (`core/src/client/rpc/`)** — `responder.rs` (or a sibling `serve.rs`):
private config-taking constructor + `new_in`; `serve`/`serve_with` on
`MqttRpcResponder` (Semaphore + JoinSet loop, destructuring `RpcRequest`
internals — same module, private fields reachable); `options.rs`:
`ServeOptions` + builder; re-exports in `lib.rs` (`ServeOptions` next to
`RpcOptions`/`CallOptions`).

---

## §8 Semver / additivity

- **Everything is additive.** `receive()` and the whole pull surface are
  untouched; `serve` consumes the responder by value, so no existing method's
  signature or bound changes. New generated methods on existing structs/traits
  are additive (the facade structs and ext traits are per-topic generated
  types, not user-implementable).
- `ServeOptions`: **private fields + builder** (the `RpcOptions` convention) —
  every future knob (drain timeout, error hook, reply-QoS refinements) is a
  new method, never a struct change. Constructed only via
  `builder()`/`Default`, so no `#[non_exhaustive]` needed (nothing to
  exhaustively construct or match).
- Return type `Result<(), MqttClientError>` on all serve entry points reserves
  fatal-error surfacing without a future signature change (§4).
- The `H`/`Fut` bounds are the riskiest long-term commitment: **relaxing** to
  a blanket-implemented trait later is compatible in practice (§6); switching
  to `AsyncFn` + RTN when stable is compatible iff it accepts a superset of
  today's call sites — both migrations are why v1 should resist any *extra*
  cleverness (no `IntoServeReply`, no handler-arg tuple magic) that would
  shrink the future option space.
- New public items: `ServeOptions`, `ServeOptionsBuilder`,
  `MqttRpcResponder::{new_in, serve, serve_with}`, generated
  `responder_in`/`serve*` — all new names, no shadowing hazards. `ShareGroup`
  is already public.
- No new deps: `Semaphore`/`JoinSet` are already-in-tree tokio.

---

## §9.0 DECISIONS LOCKED (maintainer, 2026-07-12)

These override the recommendations/open-questions below; the plan follows THESE.

1. **Naming = `_shared`.** `responder_shared(group)` / `serve_shared(group, h)`,
   consistent with the shipped builder method `.shared(group)`. This REPLACES
   every `_in` occurrence in §1/§6/§7 of this doc (`responder_in` →
   `responder_shared`, `serve_in` → `serve_shared`, `serve_in_with` →
   `serve_shared_with`).
2. **Concurrency default = bounded concurrent, limit 32** (§3 option C). The
   launch story is throughput across N instances; Rust makes unsynchronized
   shared state a compile error, so the concurrent default carries no data-race
   footgun; concurrent→sequential is a one-line opt-in
   (`ServeOptions::concurrency_limit(1)`) whereas sequential-default would hide
   the feature. The uniform always-spawn `Send + 'static` tax (S5) is accepted
   for v1; a `catch_unwind`-based non-`Send` sequential variant stays a future
   additive option.
3. **Facade surface = generate all four, document two.** `serve`,
   `serve_shared`, `serve_with`, `serve_shared_with` all generate (one-liners);
   only `serve` + `serve_shared` are prominently documented. Same for the
   responder constructors (`responder` / `responder_shared`).
4. **Clean-close = abort-in-flight** (S4 option a). `None` from `receive()`
   means the transport is gone, so draining would only delay return while every
   reply fails; abort in-flight on both clean-close and cancel. A
   `graceful_shutdown(token)` that stops *accepting* while the connection is up
   is a future additive `ServeOptions`/variant knob.
5. **Error-observability hook deferred** (§9.4). No `on_error`/`ServeError` in
   v1; the pull `receive()` API is the full-visibility escape hatch.
6. **B1 loop + S1 where-clause + S-priv `into_parts` + S2 honest framing + S3
   double-serve doc** all apply as folded in §10.

---

## §9 Open questions for the maintainer

1. **Default concurrency limit — 32?** Any small power of two defends; if the
   flagship examples are IoT-ish (device round-trips), 32 is comfortable. Veto
   option: default to 1 (sequential) and make concurrency opt-in — safer for
   naive handlers touching non-`Sync`-assuming resources, but it undercuts the
   scaling story and hides the feature. I recommend 32; needs your sign-off
   because it's the one behavioral default users will feel.
2. **Naming: `responder_in`/`serve_in` vs `responder_shared`/`serve_shared`.**
   `_in` recommended (§1); `_shared` is more discoverable next to the
   builder's `.shared()`. Pick one family and use it for both methods.
3. **Method-count trim: keep `serve_in_with`?** Four facade entry points
   (`serve`, `serve_in`, `serve_with`, `serve_in_with`) is one more than
   lovely. Alternative: drop both `_with` facade forms and let options users
   take the two-step `client.foo().responder_in(g).await?.serve_with(h, opts)`
   — the core methods exist anyway. I lean: generate all four (they're
   one-liners) but only *document* `serve`/`serve_in` prominently.
4. **Error observability hook** (`ServeOptions::on_error` +
   `#[non_exhaustive] ServeError`): defer until asked-for (my recommendation),
   or ship in v1 because retrofitting the enum's variants from logged strings
   is annoying? Deferring is safe additively; the only cost is users who need
   metrics fall back to the pull API meanwhile.
5. **Graceful shutdown knob**: is drop-aborts-in-flight (with
   drain-on-clean-close) acceptable for the launch, with a
   `CancellationToken`-taking variant later? The RPC caller side tolerates it
   (aborted requests time out), so I believe yes.
6. **Example strategy**: rewrite `examples/011_rpc_request_response.rs`'s
   `serve()` fn to use the new surface (it literally hand-rolls what
   `serve(handler)` automates — the perfect before/after), plus a new
   two-binary-ish example demonstrating `serve_in` with two in-process clients
   in one group? The before/after diff of example 011's server half is promo
   material by itself.

---

## §10 Critic fold (adversarial review, resolutions)

An adversarial critic ran the design against the actual code. One BLOCKER and
five SHOULD-FIX findings; corrections folded here, decisions routed to §9.

### B1 (BLOCKER, §3/§4/§5c) — the serve loop must continuously reap, not drain-at-close

The original §3/§4 text ("spawn per request into a JoinSet, await it only at
shutdown") is the **buggy** version: `JoinSet` does not self-reap — a completed
task's entry stays until `join_next` pulls it, so awaiting only at shutdown
leaks one entry per request served (unbounded, proportional to total request
count) AND defers panic logging (§5c) indefinitely while the loop is parked in
`receive()`.

**Resolution — the pinned loop.** serve runs a single `select!` that both
accepts and reaps every iteration, with an **owned** permit moved into each
task so a panicking handler drops its permit during unwind (the classic
Semaphore+JoinSet leak trap, closed):

```rust
let sem = Arc::new(Semaphore::new(limit.get()));
let mut tasks = JoinSet::new();
loop {
    tokio::select! {
        // Reap finished/panicked tasks promptly: log panics, free JoinSet slots.
        Some(joined) = tasks.join_next(), if !tasks.is_empty() => {
            if let Err(join_err) = joined {
                warn!(?join_err, "RPC serve handler panicked; request dropped, caller times out");
            }
        }
        // Acquire a permit BEFORE receiving, so at the limit we stop pulling.
        permit = sem.clone().acquire_owned() => {
            let permit = permit.expect("serve semaphore never closed");
            match self.receive().await {
                None => break,                       // transport gone (see S4)
                Some(ReceiveEvent::Message(req)) => {
                    let (message, reply_addr) = req.into_parts();   // see S-priv
                    let handler = handler.clone();                  // Arc<H>
                    tasks.spawn(async move {
                        let _permit = permit;        // dropped on task end / panic
                        let reply = handler(message).await;
                        reply_addr.respond(&reply).await            // §5b on failure
                    });
                }
                Some(other) => { /* DecodeFailed/Lagged/… → warn, drop permit, continue (§5c) */ }
            }
        }
    }
}
// Clean close: see S4 for drain-vs-abort decision.
```

`concurrency_limit(1)` = semaphore of 1: still spawned (panic isolation), but
only one task in flight — accept-ordered. Note the honest limit of "ordering at
1": the reply is published *inside* the task, so at limit 1 accept-order and
reply-order coincide; at limit > 1 neither is promised (consistent with
`$share`, §3).

### S-priv (SHOULD-FIX, §7) — serve must live in `responder.rs`, needs `into_parts()`

`RpcRequest` has no `Drop`, so its private fields (`message`, `client`,
`response_topic`, `correlation_data`) can be destructured to split the decoded
`MessageT` from the reply address — **but only from within `responder.rs`**. The
design's parenthetical "or a sibling `serve.rs`" is wrong: a sibling module is
not a descendant, so it cannot touch private fields. **Resolution:** either put
`serve` in `responder.rs`, or add a `pub(crate) fn into_parts(self) -> (MessageT,
ReplyAddress<F>)` on `RpcRequest` where `ReplyAddress` carries
`client`/`response_topic`/`correlation_data` and grows the `respond`/`respond_with`
methods (currently on `RpcRequest`). The `into_parts` + `ReplyAddress` split is
cleaner (serve in its own file, reply logic shared with the pull API) — recommend
it. Drop the "sibling serve.rs works for free" claim.

### S1 (SHOULD-FIX, §7) — the serve where-clause is more than `#where_clause + H/Fut`

Confirmed: both `where_clause` arms (codegen.rs:472/490) and both `rpc_tokens`
arms (codegen_typed_client.rs:108/122) end in a trailing comma, so appending is
mechanically valid — **but H/Fut are not the only new bounds.** `serve` calls
`receive()` (bounded `MessageT: FromMqttMessage<PayloadT, F::DeserializeError>`,
responder.rs:91-97) and moves `MessageT`/`ReplyT` into spawned tasks, so
`serve_where_clause()` must ALSO add:

```text
Self: FromMqttMessage<#payload_type, <#serializer_ty as MessageSerializer<#payload_type>>::DeserializeError>
      + Send + 'static,
#response_ty: Send + Sync + 'static,
#payload_type: Send + Sync + 'static,
```

**Critical serializer trap:** the `FromMqttMessage` error param must reference
**`#serializer_ty::DeserializeError`, NOT `F::DeserializeError`** — for
`serializer = S` topics the responder's serializer is the concrete `S` (via
`responder_client_expr = client.clone_with_serializer::<S>()`), so writing
`F::DeserializeError` compiles for default-serializer topics and silently fails
to compile for custom ones. Build these bounds once in a `serve_where_clause()`
helper, mirror in `rpc_tokens`. (`F: MessageSerializer<#response_ty>` for reply
encoding is already in both arms — that part of §7 was correct.)

### S2 (SHOULD-FIX, §3) — "backpressure" is local drop, not broker flow-control

Not receiving from the `Subscriber<Bytes>` does NOT backpressure the broker: the
actor already ACKed the QoS-1 PUBLISH and handed it to the subscriber's bounded
mpsc (default 500, 2s grace, then **drop** — subscription_builder.rs:215-231).
At the concurrency limit, that channel fills and silently drops requests after
the grace window; their callers hit `RequestError::Timeout` and the request is
gone (already ACKed). **Resolution — honest framing:** call it "bounded buffer
with drop-on-overload," not backpressure. Sustained overload = lost requests +
caller timeouts (acceptable for RPC — callers retry on timeout — but must be
documented, not sold as flow-control). Observability hook:
`responder.dropped_messages()` (responder.rs:167) — surface it in serve docs.

### S3 (SHOULD-FIX, §1/§6) — double-`serve` fan-out hazard is undocumented

The `ShareGroupConflict`/`OptionsConflict` guards fire only on **divergent**
options (subscription_manager.rs:545-570). Two plain `serve()`s — or two
`serve_in` with the *same* group and options — on one client+topic are NOT
rejected: each gets its own delivery channel and the router fans out every
request to both. Every request handled twice, answered twice (caller takes the
first reply; the second is dropped as an unknown correlation token,
caller.rs:262) → doubled side effects (DB writes, device commands) with no error
anywhere. **Resolution:** document "one responder per client+topic; scale with
`serve_in` across separate connections/processes, never two serves on one
connection." The `serve(self)`-consuming-the-responder move only prevents
serve+pull on ONE responder, not two responders on one client. This is a doc
fix, not a code guard (matching the `$share` design's stance).

### S4 (SHOULD-FIX, §4) — drain-on-clean-close is near-pointless → maintainer decision

`None` from `receive()` means `self.subscriber.recv()` returned `None`
(responder.rs:108) = subscription/connection shutdown. Since the subscriber is
serve-owned, "unsubscribed elsewhere" is unreachable — so `None` ≈ the reply
publish path is already dead. Draining in-flight tasks then just delays serve's
return by up to one handler duration while **every** drained reply fails into
§5b. **Routed to §9 as a decision:** either (a) make clean-close abort-in-flight
(same as cancel — simpler, honest) and reserve draining for a future explicit
`graceful_shutdown(token)` that stops *accepting* while the connection is still
up; or (b) keep draining if a real "connection outlives subscription" path can
be named. Recommendation: **(a)** — abort on close, no pointless drain, add the
token knob additively later.

### S5 (SHOULD-FIX, §3/§5c) — "always-spawn is the ONLY way to contain panics" is false

`std::panic::catch_unwind` / `FutureExt::catch_unwind` contains a panic without a
spawn and without `Fut: Send + 'static`. Always-spawn forces `H: Send + Sync +
'static`, `Fut: Send + 'static`, `MessageT/ReplyT: Send` on **everyone** —
including a user wanting a cheap sequential in-process responder capturing a
`!Send` resource (`Rc`, non-`Send` handle); they can't use `serve` at all and
must drop to the pull loop. **Resolution:** the concurrent flagship genuinely
needs spawn, so the uniform `Send + 'static` model is a defensible **accepted
tax** — but state it as such, with the `catch_unwind`-based non-`Send` sequential
variant named as a future additive option (not claim inline execution is
impossible). No v1 change; honesty fix + reserved future path.

### Confirmed sound (critic verified against code, no change)

Handler-gets-`MessageT` split is mechanically real (given S-priv); `response =
Result<T,E>` delivers `Result<Result<T,E>, RequestError>` as claimed (codegen.rs
:510-517) — minor: `?` inside a handler still needs `E: From<_>` the inner error;
`F: MessageSerializer<#response_ty>` already present both arms; cancellation-safety
holds **iff** tasks are in a JoinSet (not detached spawn) per B1; `responder_in`
group ergonomics, `ServeOptions` builder convention, and §8 additivity/semver — no
landmines. NIT: per-request reply user-properties computed from the request (e.g.
echo a request-id into reply v5 props) are genuinely lost under per-serve
`reply_options` — disclose "use the pull API" in serve docs.
