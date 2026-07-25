# DESIGN: Typed request/response (RPC) over MQTT 5

*Design doc for the flagship feature of the v5 launch (ROADMAP_v5.md §3c).
Internal working doc; `docs/` is excluded from the published package, so
internal module paths are referenced freely.*

*Status: IMPLEMENTED / as shipped. The design below records the decisions and
their rationale; every section has been reconciled with the shipped code
(`core/src/client/rpc/`, `macros/src/`). Where the first-draft plan deferred a
feature that later shipped — `serve`/`serve_with`, shared-subscription
responder groups (`serve_shared`), and handler-execution timeout — the
relevant section now says so. Sections still written in the proposing
("we will…") voice are kept as the historical design record; the file:line
references point at the real code so any drift is checkable.*

## 0. Summary of decisions

| Question | Decision |
|---|---|
| End-user shape | Typed-client facade is PRIMARY: `client.rpc()` handle then `rpc.get_temp().call(..)` (caller) and `client.get_temp().responder()` (server), mirroring `client.get_temp().publish(..)` / `.subscribe()`. The static `GetTemp::call(&rpc, ..)` is the low-level layer beneath it |
| Macro shape | Extend `#[mqtt_topic]` with a `response = Type` argument; NO new macro. Requires a one-time rewrite of the macro arg parser (`Punctuated<Expr>` to a custom `Parse` impl); `serializer =` gains full-type support as a bonus |
| Plain pub/sub on RPC structs | Suppressed by default when `response =` is present (a plain `.publish()` is a silent footgun); the `publisher`/`subscriber` flags become the opt-in to re-add it |
| Custom-serializer facade | Available: the facade-lift change lands as a prerequisite, so `rpc.get_temp()` / `client.get_temp().responder()` work for `serializer = ...` topics too |
| Correlation | Per-caller unique response topic + `AtomicU64` counter token (8 BE bytes in `correlation_data`) |
| Timeout | Caller-level default (`RpcOptions`, 30 s) + per-call override (`CallOptions`); late replies dropped safely |
| v4 support | **v5-only** in the first release; fails fast with `CapabilityError::RequiresV5` |
| Remote errors | Application-level: declare `response = Result<Reply, MyError>`; no built-in error frame |
| Concurrency | Type-erased registry (`Mutex<HashMap<u64, oneshot::Sender<..>>>`), one dispatch task per caller, no head-of-line blocking |

## 1. The end-user API

### Declaring an RPC endpoint

One struct, one attribute, both sides. The request struct is a normal
`#[mqtt_topic]` topic struct; `response = Type` adds the RPC surface:

```rust
use bincode::{Decode, Encode};
use mqtt_typed_client_macros::mqtt_topic;

#[derive(Encode, Decode, Debug)]
struct TempQuery {
	unit: String,
}

#[derive(Encode, Decode, Debug)]
struct TempReply {
	value: f64,
}

/// Request topic. `device_id` is a topic parameter, `payload` is the request
/// body, `response = TempReply` binds the reply type at compile time.
#[mqtt_topic("devices/{device_id}/rpc/get_temp", response = TempReply)]
struct GetTemp {
	device_id: String,
	payload: TempQuery,
}
```

The request type and response type are bound in ONE place. Both sides reuse
the client's serializer `F` (the generated bounds are
`F: MessageSerializer<TempQuery> + MessageSerializer<TempReply>`), so
serialization works exactly like every other topic struct, including
`serializer = JsonSerializer` overrides.

### Requester side

```rust
// v5 connection required (see §5).
let (client, connection) =
	MqttClient::<BincodeSerializer>::connect("mqtt://localhost?client_id=app&protocol=5")
		.await?;

// Once per client: subscribes to this caller's unique response topic and
// owns the in-flight-request registry.
let rpc = client.rpc().await?;

// The headline call, through the generated typed facade. `rpc.get_temp()`
// mirrors `client.get_temp()`; `.call(params, &data)` mirrors `.publish(..)`.
let reply: TempReply =
	rpc.get_temp().call("dev42", &TempQuery { unit: "C".into() }).await?;

// Per-call knobs, mirroring the publish/publish_with pair:
let reply = rpc
	.get_temp()
	.call_with(
		"dev42",
		&TempQuery { unit: "C".into() },
		CallOptions::builder()
			.timeout(Duration::from_secs(5))
			.qos(QoS::AtLeastOnce)
			.build(),
	)
	.await?;
```

`call` returns `Result<TempReply, RequestError<..>>` directly; the reply type
never has to be named at the call site, it flows from the `response =`
binding.

The facade is the primary surface, exactly like every other example uses
`client.some_topic().publish(..)` rather than the static
`SomeTopic::publish(&client, ..)`. The static form still exists as the
low-level layer (`GetTemp::call(&rpc, "dev42", &q)`, see §2), but docs and
examples lead with the facade. (Note `GetTemp` itself gets no plain
`publish`/`subscribe` by default; `response =` suppresses them, see §2.)

### Responder side

The responder is a typed subscriber whose events carry a reply handle. This
deliberately mirrors the existing `subscriber.receive()` loop that every
example uses, rather than inventing a callback registration style:

```rust
// Server side needs no registry, so the responder sits on the plain typed
// client, right next to `.subscribe()`.
let mut responder = client.get_temp().responder().await?;

while let Some(event) = responder.receive().await {
	if let ReceiveEvent::Message(request) = event {
		// `request.device_id`, `request.payload` etc. via Deref to `GetTemp`
		// (topic params parsed, payload deserialized -- the normal
		// `FromMqttMessage` path).
		let reply = TempReply { value: read_temp(&request.device_id) };

		// Publishes to the requester's `response_topic`, echoing its
		// `correlation_data`. The user never touches either primitive.
		request.respond(&reply).await?;
	}
}
```

A `serve(|req| async { .. })` convenience wrapper (auto-spawned handler per
request) SHIPPED on top of this loop (§7, §8): the receive loop is the
primitive it is built on, and `serve` adds bounded concurrency (a `Semaphore` +
`JoinSet`) plus an optional per-request handler timeout. Example 011 uses
`client.get_temp().serve(handler)`.

### What each side does on the wire

- `call`: publish `TempQuery` to `devices/dev42/rpc/get_temp` with
  `PublishOptions { response_topic: <caller's unique topic>, correlation_data:
  <token> }` (both setters already exist on `PublishOptionsBuilder`), then
  await the registry oneshot.
- `respond`: publish `TempReply` to `meta.v5.response_topic`, echoing
  `meta.v5.correlation_data` (both already surfaced on `Mqtt5Meta`).
- Caller's dispatch task: match the reply's `correlation_data` back to the
  waiting oneshot.

Nothing new on the wire; RPC composes the two shipped v5 primitives.

## 2. Macro shape: extend `#[mqtt_topic]`, no new macro

**Decision: `#[mqtt_topic("pattern", response = Type)]`. Rejected: a separate
`#[mqtt_rpc(...)]` macro.**

Rationale:

1. An RPC request topic IS a topic. Everything the macro already does applies
   unchanged: pattern parsing/validation, `{param}` extraction and publisher
   params, `FromMqttMessage`, payload/serializer plumbing, `TOPIC_PATTERN` /
   `MQTT_PATTERN` constants. A second macro would duplicate `analysis.rs` and
   most of `codegen.rs` (a parallel stack; DRY violation) or share them
   through an awkward internal API for zero user benefit.
2. The argument grammar does NOT support it today; making it work is a
   one-time parser rewrite, not a trivial extra match arm. The current parser
   is `Punctuated<syn::Expr, Comma>` (`macros/src/lib.rs:348`), and
   `response = Result<T, E>` does not parse as an expression (`<` is a
   comparison in expression position, and the comma splits the punctuated
   list); it parses cleanly only as a `syn::Type`. The fix: replace the
   `Punctuated<Expr>` grammar with a custom `syn::parse::Parse` impl -- first
   arg a `LitStr` pattern, then a comma-separated list where each item is
   either a flag ident (`subscriber` / `publisher`) or `ident = <value>`,
   with the value of `response =` parsed as a full `syn::Type`.
3. Deliberate bonus of the rewrite: `serializer =` is upgraded to accept a
   full `syn::Type` as well, removing today's "serializer must be a simple
   path, alias your generic first" limitation (`macros/src/lib.rs:410-415`)
   and making the whole arg surface consistent. After the rewrite,
   `response =` composes with `serializer = ...` and the mode flags, and
   `response = Result<TempReply, TempError>` parses inline (the ergonomic
   Rust-to-Rust remote-error form, §6).

Semantics of `response = Type`:

- The RPC surface (`call*` / `responder`, both layers below) is generated for
  both roles; the plain `publish` / `subscribe` surface (static AND facade)
  is SUPPRESSED by default. Rationale: a plain `.publish()` on an RPC struct
  sends a request with no `response_topic`/`correlation_data`, which every
  responder skips (§6) with no error on the caller side -- a silent footgun.
  So `response =` changes the default from "generate everything" to
  "generate the RPC surface only"; the existing `publisher` / `subscriber`
  flags keep their side meaning but flip role under `response =`: they are
  the opt-in to also generate the plain publish / subscribe surface for that
  side.

The macro generates TWO layers, exactly like it already does for publish
(low-level static `GetTemp::publish` + facade `client.get_temp().publish`):

**Low-level static layer** on the struct:

```rust
impl GetTemp {
	/// Requester: publish the request and await the typed reply.
	pub async fn call<F>(
		rpc: &MqttRpcCaller<F>,
		device_id: String,          // one arg per topic param, existing order
		data: &TempQuery,
	) -> Result<TempReply, RequestError<DecodeErr<F, TempReply>>>
	where
		F: MessageSerializer<TempQuery> + MessageSerializer<TempReply>;

	/// Requester with per-call options (timeout, QoS, user properties).
	pub async fn call_with<F>(
		rpc: &MqttRpcCaller<F>,
		device_id: String,
		data: &TempQuery,
		options: CallOptions,
	) -> Result<TempReply, RequestError<DecodeErr<F, TempReply>>>
	where ...;

	/// Responder: subscribe to the request topic (MQTT_PATTERN, wildcards for
	/// unbound params) and yield reply-capable requests.
	pub async fn responder<F>(
		client: &MqttClient<F>,
	) -> Result<MqttRpcResponder<Self, TempQuery, TempReply, F>, MqttClientError>
	where ...;
}
```

(`DecodeErr<F, T>` above is shorthand for
`<F as MessageSerializer<T>>::DeserializeError`; the generated code spells it
out.)

**Typed facade layer** (the PRIMARY surface, generated in
`codegen_typed_client.rs`), mirroring the existing `GetTempClient<F>` /
`GetTempExt` / `client.get_temp()` machinery:

- **Caller facade.** A new ext trait `GetTempRpcExt` is impl'd for the core
  `MqttRpcCaller<F>` (just as `GetTempExt` is impl'd for `MqttClient<F>`),
  giving `rpc.get_temp() -> GetTempCaller<F>`. `GetTempCaller<F>` owns a
  clone of `MqttRpcCaller<F>` (as `GetTempClient` owns a cloned
  `MqttClient`), so `client.rpc().await?.get_temp().call(..)` one-liners
  don't break on temporary drop. It carries `call(device_id, &data)` /
  `call_with(..)`, delegating to the static `GetTemp::call`. Topic params sit
  on `call`, matching how `.publish(params, &data)` places them on the facade
  method, not on the accessor.
- **Responder facade.** `GetTempClient<F>` gains `responder()` next to its
  `subscribe()`, so the server writes `client.get_temp().responder()`. The
  server needs no registry, so it stays on the plain typed client, not on
  `MqttRpcCaller`.

The facade layer is available for `serializer = ...` topics too: lifting the
custom-serializer facade limitation (the disable at `codegen.rs:51-53` is not
load-bearing; the generated statics already swap to the concrete `S` via
`clone_with_serializer::<S>()`) is a prerequisite change that lands before
RPC, so RPC codegen targets the unified `XClient<F>` facade shape
unconditionally.

This mild asymmetry (caller via `rpc.get_temp()`, responder via
`client.get_temp()`) is deliberate: a caller needs the registry + response
topic, a responder does not, and forcing the server through `client.rpc()`
would open a response-topic subscription it never uses.

New generated names (`call`, `call_with`, `responder`, plus the `serve` /
`serve_with` and shared-subscription `responder_shared` / `serve_shared` /
`serve_shared_with` families that shipped alongside — §8) follow the existing
`publish` / `publish_with` / `get_publisher` naming rhythm. The core types live
in `core/src/client/rpc/` (`caller.rs`, `responder.rs`, `options.rs`,
`error.rs`), exported from `mqtt_typed_client_core` like their peers:
`MqttRpcCaller`, `MqttRpcResponder`, `RpcEvent`, `RpcRequest`, `ReplyAddress`,
`PendingReply`, `CallOptions`, `RpcOptions`, `ServeOptions`, `RequestError`.

## 3. Correlation registry and the caller handle

### Why an explicit `MqttRpcCaller` (not hidden state in `MqttClient`)

An RPC caller needs one broker subscription (the response topic) and a
background dispatch task. Two options:

- Implicit: stash a lazily initialized registry inside `MqttClient` and
  subscribe on first `call`. Best-looking call site, but hides an async
  subscription inside an unrelated call, complicates `clone_with_serializer`
  sharing, and has no clear teardown point.
- Explicit handle: `let rpc = client.rpc().await?;`. One visible async setup,
  RAII teardown on drop, and it matches how everything else in this library
  works (`get_publisher`, `subscribe`, `SubscriptionBuilder` all return
  explicit handles).

**Decision: explicit handle.** Proposed constructor on `MqttClient<F>`:

```rust
impl<F> MqttClient<F> {
	/// Set up this client as an RPC requester: subscribes to a unique
	/// response topic and starts the reply dispatch task.
	/// Fails with `CapabilityError::RequiresV5` on a v4 connection.
	pub async fn rpc(&self) -> Result<MqttRpcCaller<F>, MqttClientError>;
	pub async fn rpc_with(&self, options: RpcOptions)
		-> Result<MqttRpcCaller<F>, MqttClientError>;
}
```

`MqttRpcCaller<F>` is `Clone` (shared `Arc` inner) so it can be handed to many
tasks; all clones share one response topic, one registry, one dispatch task.
Calling `client.rpc()` twice yields two subscriptions and two dispatch tasks:
the `MqttRpcCaller` handle is the sharing unit -- clone it, don't re-create.

### Response topic: per-client-instance, not per-request

**Decision: one unique response topic per caller instance.** A per-request
topic would mean a broker SUBSCRIBE/UNSUBSCRIBE round-trip per call (latency,
broker load) and interacts badly with the subscription manager's routing
cache. One long-lived subscription plus correlation tokens is the classic
MQTT 5 pattern and is what `correlation_data` exists for.

- Default topic: `rpc/reply/{instance_id}` where `instance_id` is a
  per-caller unique hex string. Configurable via
  `RpcOptions::response_topic_prefix` (some deployments have topic ACL
  namespaces). Not `$`-prefixed: `$...` topics are broker-reserved.
- `instance_id` generation: `MqttClient` does not currently store the
  `client_id` (it lives only in `MqttClientConfig`), and we should not require
  it to, since two processes could reuse a client_id briefly across restarts
  while replies are in flight. Instead: 64-bit entropy from
  `std::collections::hash_map::RandomState` (hashing a fresh `RandomState` is
  the standard no-new-dependency entropy source) combined with the process id
  and a process-wide `AtomicU64` counter, hex-encoded
  (`{entropy:016x}{pid:x}{sequence:x}`, `caller.rs:308-317`). No `uuid`/`rand`
  dependency; if we ever want prettier ids, `uuid` v4 is an acceptable swap.
  (See §11a for why this is not a secret.)
- Routing: the response topic is a concrete topic (no wildcards), so the
  existing trie routes it like any subscription. The caller consumes the
  crate-internal raw layer
  (`subscription_manager_handler.create_subscription` yielding
  `Subscriber<Bytes>`, the same thing `MqttSubscriber` wraps) rather than a
  typed subscriber, because the registry is type-erased (see below) and
  because the typed path's empty-payload skip must not apply here.

Invariant (no first-call race): the first `call` cannot race the
response-topic subscription, because `client.rpc()` awaits
`create_subscription`, which awaits enqueue of the SUBSCRIBE into the rumqttc
request channel before returning; a later `call`'s PUBLISH enters the same
channel, so on the shared connection the broker processes the SUBSCRIBE
before the request. Flagged as fragile: any future change that acks
`create_subscription` early, or moves the caller off the shared connection,
reintroduces the race (cf. the sleep workaround in
`examples/001_ping_pong.rs`).

Failure surface: a broker that rejects the response-topic SUBSCRIBE (ACL)
surfaces only as the uncorrelatable connection-level `SubAckObserved` `warn!`
(`async_client.rs`), so every call then times out with no direct diagnostic.
A rejected response-topic subscription manifests as universal `Timeout`;
check the warn log. Until Track B correlation exists there is no better
surface.

### Token and registry

- Token: per-caller `AtomicU64` counter; on the wire, `correlation_data` =
  8 big-endian bytes. Uniqueness across callers is already guaranteed by the
  unique response topic, so the token only needs uniqueness within one caller;
  a monotone counter gives that plus never-reused tokens for the lifetime of
  the caller (no ABA with late replies). No randomness needed at call time.
- Registry: `Arc<Mutex<HashMap<u64, oneshot::Sender<Arc<Bytes>>>>>`
  (`caller.rs:51`; `std::sync::Mutex`, every critical section is an
  insert/remove, never held across `.await`). The sender carries only the raw
  payload `Bytes` (as `Arc<Bytes>`) — no `MessageMeta` is forwarded to the
  caller. Deserialization happens on the awaiting caller side, where the
  concrete response type is known. This keeps the registry fully type-erased:
  one registry serves every RPC endpoint type on the client, and different
  endpoints with different response types coexist.
- Dispatch task (spawned by `client.rpc()`): loop over the raw subscriber;
  for each message, read `meta.v5.correlation_data`, parse the 8 bytes,
  `remove()` the sender, `send()` the payload. Replies with a missing,
  malformed, or unknown token are dropped with a `debug!` (unknown token ==
  late reply after timeout, the expected benign case).

### Call flow (generated `call_with` body, sketch)

```rust
let pending = rpc.register();                 // token + oneshot Receiver, RAII guard
let opts = options.into_publish_options()     // qos/user props pass-through
	.response_topic(rpc.response_topic())
	.correlation_data(pending.token_bytes());
// Reuses the existing generated publisher path verbatim:
Self::get_publisher(rpc.client(), device_id)?
	.publish_with(data, opts)
	.await?;
let payload = pending.await_reply(options.timeout_or(rpc.default_timeout())).await?;
// Decode with the TOPIC's serializer: the concrete `S` for `serializer = S`
// topics, the caller's `F` otherwise -- the same choice the publish side
// already makes via `clone_with_serializer::<S>()`. The generated `call`
// body names the right serializer; the type-erased registry only ever
// carries raw `Bytes`.
topic_serializer.deserialize(&payload).map_err(RequestError::Decode)
```

`register()` returns a `PendingReply` guard whose `Drop` removes its entry
from the map. That single mechanism covers all three exits:

- completed: dispatch already removed the entry; guard drop is a no-op;
- timed out: `tokio::time::timeout` returns, guard drops, entry removed,
  `RequestError::Timeout` returned;
- cancelled (caller future dropped): guard drops, entry removed.

The map therefore cannot leak: every entry's lifetime is bounded by its
guard.

Teardown ownership: the dispatch task OWNS the `Subscriber<Bytes>` (it loops
on it), so dropping `MqttRpcCaller` clones alone drops nothing. The caller's
inner therefore holds the dispatch `JoinHandle` and `abort()`s it on `Drop`
(or sends a close signal); only then does the task's `Subscriber` drop, whose
own `Drop` best-effort `try_send`s the UNSUBSCRIBE
(`core/src/routing/subscriber.rs:197-206`; `try_send` can fail on a full
channel, so teardown is best-effort). Each `PendingReply` guard holds an
`Arc` of the inner (to remove its map entry on drop), so while any call is
pending the inner stays alive: "last clone dropped" cannot race pending
calls. `RequestError::CallerClosed` is reached NOT via registry drop but via
the dispatch loop observing stream closure (`None`) on connection shutdown
and draining the registry, waking each pending oneshot with `CallerClosed`.

## 4. Timeout and cancellation

- **Where it lives:** caller-level default in `RpcOptions` (proposed default:
  30 s), overridable per call via `CallOptions::timeout(..)`. Not on the
  endpoint attribute: a timeout is a deployment/runtime concern, not a topic
  shape concern (and an attribute default would be invisible at call sites).
- **Error:** `RequestError::Timeout { elapsed: Duration }`. The request
  message itself is NOT retracted (MQTT has no unsend); the doc comment must
  say the responder may still execute the handler.
- **Late reply:** by the time it arrives the token is gone from the map;
  dispatch drops it with a `debug!`. It can never mis-deliver: tokens are
  monotone and never reused within a caller, and other callers have different
  response topics.

## 5. v5-only (RESOLVED)

**Decision: RPC is v5-only in the first release.**

- The two wire primitives are v5 PUBLISH properties. That is the entire
  mechanism; on v4 there is nothing to degrade *to* without inventing a
  payload envelope.
- Fail-fast surface, matching the existing precedent exactly: `client.rpc()`
  and `Foo::responder()` return
  `CapabilityError::RequiresV5 { feature: "typed RPC (request/response)" }`
  on a v4 connection, the same typed error `publish_with` already produces
  for v5 props on v4 (`BackendClient::publish_raw` in
  `core/src/backend/rumqttc/protocol.rs`) and `SessionPolicy::ResumeFor` produces at
  config time. Checking at `rpc()` / `responder()` construction needs a
  trivial internal `BackendClient::is_v5()` (match on the existing V4/V5
  enum variants). Erroring at setup rather than first call is strictly
  better diagnostics.
- **What a future v4 mode would cost** (recorded, deferred): a payload
  envelope (`{ reply_to, correlation, body }`) wrapping every request, which
  breaks payload-level interop with plain-topic subscribers and with v5 RPC
  peers; a reply-topic naming convention; and a per-connection mode switch in
  the generated `call`/`respond` bodies. It is additive if ever wanted
  (`RpcOptions::v4_envelope(true)`), so deciding v5-only now costs nothing
  later. Also strategically consistent: the launch headline is "MQTT 5, fully
  typed, with RPC"; a degraded v4 mode dilutes it.

## 6. Error model

```rust
/// Requester-side failure of one call.
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum RequestError<DE> {
	/// No reply within the deadline. The responder may still have executed.
	#[error("RPC timed out after {elapsed:?}")]
	Timeout { elapsed: Duration },
	/// Publish/subscribe/transport failure (includes `RequiresV5` via
	/// `MqttClientError::Capability`).
	#[error("RPC transport error: {0}")]
	Client(#[from] MqttClientError),
	/// The reply arrived but its payload failed to deserialize as the
	/// declared response type.
	#[error("failed to decode RPC reply: {0:?}")]
	Decode(DE),
	/// The `MqttRpcCaller` (or the connection) shut down while waiting.
	#[error("RPC caller closed while awaiting reply")]
	CallerClosed,
}
```

`DE` is the serializer's `DeserializeError` for the response type, same
pattern as `SubscriberEvent`'s `DecodeFailure<E>`.

**Remote (application) errors: no built-in error frame.** A responder that
can fail declares it in the response type:

```rust
#[mqtt_topic("devices/{device_id}/rpc/get_temp", response = Result<TempReply, TempError>)]
struct GetTemp { device_id: String, payload: TempQuery }

// caller:
let reply: Result<TempReply, TempError> = GetTemp::call(&rpc, "dev42", &q).await?;
```

This is free: serializers already handle any encodable type, `Result` needs no
special wire support, the error type is fully typed and user-defined, and it
keeps `RequestError` cleanly "the RPC machinery failed" vs the payload being
"the remote said no". (This form parses inline after the §2 parser rewrite,
which reads the `response =` value as a full `syn::Type`; the same rewrite
upgrades `serializer =` from path-only to a full type.) A reserved
alternative, status codes in reply `user_properties`, is deferred (§8). The
cross-language cost of `Result<T, E>` is discussed in §10.

Responder-side events reuse the shipped `ReceiveEvent` vocabulary:

```rust
pub type RpcEvent<T, PayloadT, ReplyT, F> = ReceiveEvent<
	RpcRequest<T, ReplyT, F>,                                    // Message ->
	MessageConversionError<<F as MessageSerializer<PayloadT>>::DeserializeError>,
>;
```

so `DecodeFailed` and `Lagged` flow through unchanged.

`MqttRpcResponder` sits on the raw `Subscriber<Bytes>` layer (reachable via
`subscription_manager`'s `pub(crate)` `create_subscription`), NOT on
`MqttSubscriber`, for two reasons. First, it applies its own skip: a publish
to the request topic that lacks `response_topic`/`correlation_data` (a
non-RPC publisher wandered in) is skipped with a `warn!`, a policy that
cannot be expressed above `MqttSubscriber`. Second,
`MqttSubscriber::receive` skips empty payloads
(`core/src/client/subscriber.rs:137`), and a fieldless/unit request type
encodes to zero bytes (e.g. `struct Reboot { id: String }` with no
`payload`), so requests would be silently dropped before the RPC layer sees
them and every such call would time out forever. Note the skip also drops
one class of valid foreign caller: a non-Rust peer using a unique
per-request response topic with NO `correlation_data`, which the spec
permits (see §10).

`RpcRequest<T, ReplyT, F>` derefs to the decoded topic struct `T` and holds
the reply address privately:

```rust
impl<T, ReplyT, F> RpcRequest<T, ReplyT, F> {
	pub async fn respond(self, reply: &ReplyT) -> Result<PublishReceipt, MqttClientError>;
	pub async fn respond_with(self, reply: &ReplyT, options: PublishOptions) -> ...;
}
```

`respond` takes `self`: one reply per request, enforced by move. A hostile or
malformed peer-supplied `response_topic` is caught at a single validation
point: `respond` publishes via
`client.get_publisher::<Reply>(&response_topic)`, which already applies
wildcard/empty topic validation (`async_client.rs`), so a bad `response_topic`
fails cleanly rather than mis-routing.

## 7. Concurrency

- **Many in-flight requests:** each `call` is an independent future awaiting
  its own oneshot; the shared state is only the token counter (atomic) and
  the map (mutex around O(1) ops). Thousands of concurrent calls on one
  caller are fine.
- **No head-of-line blocking:** the dispatch task does `remove + send` per
  reply and never deserializes (that happens on each caller's own task) and
  never awaits a caller. A slow caller cannot stall other replies. The
  response-topic subscription uses the existing per-subscription channel
  (capacity configurable via `RpcOptions`, reusing `SubscriptionConfig`
  semantics); a `Lagged` on the response channel means dropped replies, which
  surface as timeouts on their callers.
- **Thread safety:** `MqttRpcCaller<F>: Clone + Send + Sync` (an `Arc` over
  the inner state), same ergonomics as `MqttClient<F>` itself.
- **Responder concurrency:** the receive loop is sequential by default (the
  library's normal subscriber model); a user opts into parallelism by
  `tokio::spawn`-ing per request, which works because `RpcRequest` is owned
  and `Send`. The `serve` / `serve_with` helper (§8) packages exactly that,
  with bounded concurrency via a `Semaphore` + `JoinSet`
  (`responder.rs:251-369`).

## 8. Open questions / deferred

*(Several items below shipped after the first draft; they are marked
**IMPLEMENTED** and kept here so the deferral rationale and the eventual
resolution stay together.)*

- **`serve(handler)` convenience** (auto-spawn per request): **IMPLEMENTED**
  (`responder.rs:251` `serve`, `:261` `serve_with`). The receive loop remains
  the primitive; `serve` layers a `Semaphore`-bounded `JoinSet` (default
  concurrency 32) with per-request panic containment on top.
- **Pattern-override entry points:** plain topics have `get_publisher_to` /
  `with_pattern`; the RPC surface has no `call_to` / responder-with-pattern
  analogue. Intentionally omitted in v1.
- **Streaming / multi-response RPC:** deferred; needs a different correlation
  lifecycle (entry not removed on first reply) and a stream-typed return.
- **Server-side execution timeout:** **IMPLEMENTED** as
  `ServeOptions::handler_timeout` (`options.rs:218,298`), enforced via
  `tokio::time::timeout` inside `serve_with` (`responder.rs:274,309-330`). The
  broker-side variant — `message_expiry` on the request so stale requests die
  at the broker before a handler ever runs — is still deferred and needs its
  own note.
- **Reply status codes via `user_properties`:** deferred; `response =
  Result<T, E>` covers typed remote errors without wire conventions.
- **QoS defaults:** the *request* defaults to QoS 1 (`CallOptions` default
  `QoS::AtLeastOnce`, `options.rs:124`; at-least-once fits "I expect an answer",
  QoS 0 requests silently vanish, QoS 2 buys little since callers must tolerate
  timeout-retry anyway), and the caller's response-topic subscription defaults
  to QoS 1 too (`RpcOptions::response_qos`, `options.rs:48`). The *reply
  publish* is NOT pinned to QoS 1: `respond` publishes with a default
  `PublishOptions` whose `qos` is `None` (`publish_options.rs:26`), so it
  inherits the publisher's default QoS unless the responder sets it explicitly
  via `respond_with`. Request QoS is overridable per call (`CallOptions::qos`).
  Flagged since it is a judgment call.
- **Load-balanced responder groups:** **IMPLEMENTED** on top of shared
  subscriptions (`$share`): a responder group subscribes to
  `$share/workers/devices/+/rpc/get_temp`. This did require new API, contrary to
  the original "no change needed" guess — a `*_shared` method family was added:
  `MqttRpcResponder::new_shared` (`responder.rs:92`), `ShareGroup`, and the
  generated `responder_shared` / `serve_shared` / `serve_shared_with`
  (`codegen.rs:602-668`, facade `codegen_typed_client.rs:226-258`). See
  `examples/015_rpc_serve_shared.rs`.

## 9. Implementation map (for the eventual plan, not part of this design's scope)

- Prerequisite (lands before RPC codegen): the custom-serializer facade lift
  (§2), so RPC targets the unified `XClient<F>` facade shape.
- `core/src/client/rpc/{caller,responder,options,error}.rs` + exports. Needs
  new `pub(crate)` accessors on `MqttClient` for the `BackendClient`
  (`is_v5()`) and for `subscription_manager_handler.create_subscription`,
  both private fields scoped to `async_client.rs` today.
- `BackendClient::is_v5()` (internal, one match).
- `macros/src/lib.rs`: one-time arg-parser rewrite (§2) -- replace the
  `Punctuated<syn::Expr, Comma>` grammar with a custom `syn::parse::Parse`
  impl (`LitStr` pattern, then flag idents or `ident = <value>`; `response =`
  and `serializer =` values parsed as full `syn::Type`); `analysis.rs`
  untouched; `codegen.rs`: generate the static
  `call`/`call_with`/`responder` — and the `responder_shared` / `serve` /
  `serve_with` / `serve_shared` / `serve_shared_with` methods that shipped
  alongside (`codegen.rs:585-668`) — (reusing `get_publisher_method_params` /
  `get_topic_format_and_args`) and suppress the plain publish/subscribe surface
  when `response =` is present unless re-enabled by the flags (§2);
  `codegen_typed_client.rs`: the facade -- `responder()` (and `serve*`) on
  `GetTempClient<F>` plus a `GetTempRpcExt` ext trait for `MqttRpcCaller<F>`
  yielding `GetTempCaller<F>` (mirrors the existing `GetTempExt` /
  `client.get_temp()`).
- Examples: `examples/011_rpc_request_response.rs` (requester + responder in one
  binary, the ping-pong shape of `001`) and `examples/015_rpc_serve_shared.rs`
  (shared-subscription worker group).

## 10. Interop and serializer neutrality

RPC over MQTT 5 is language-neutral by construction; the only Rust tie is the
payload serializer, which is a per-topic choice, not an RPC property.

**The correlation layer is already neutral.**

- `response_topic` is a standard MQTT 5 PUBLISH property; any MQTT 5 client
  (paho, MQTT.js, a broker-side responder) reads it.
- `correlation_data` is **opaque bytes to the peer**: a responder echoes it
  back verbatim and never parses it. Our token is 8 big-endian bytes purely
  as an internal convention (§3); a Python or JS responder needs zero knowledge
  of that layout. It just copies the field from request to reply.

So a non-Rust responder can answer a Rust caller with no special support:
subscribe to the request topic, read `response_topic` + `correlation_data`,
publish the reply back echoing the latter. The reverse (a Rust responder
serving foreign callers) holds for correlation-data-bearing callers only: a
foreign caller using a unique per-request response topic with no
`correlation_data` (valid per spec) is skipped by the §6 policy.
Echo-absent-correlation (reply to the given `response_topic` with no
`correlation_data`) is a possible future enhancement.

Sequential tokens starting at 0 are guessable; combined with an enumerable
`rpc/reply/{instance_id}` topic under lax ACLs, a forged reply that decodes
as the response type would be accepted. RPC trusts broker ACLs for
reply-topic integrity.

**The payload layer is the only thing that must agree.** Both ends must share
a serialization the other can decode:

- **Cross-language:** use a neutral serializer, `json` (readable, universal) or
  `messagepack`/`cbor` (compact, still language-neutral), with a matching
  schema. Topic parameters (`{device_id}`) are plain string segments, already
  neutral.
- **Rust-to-Rust hot paths:** a binary serializer (`bincode` — the current
  default; `postcard` for `no_std`/compactness) via the per-topic `serializer =
  ...` override. Ergonomics are unchanged: the serializer is one type parameter, the
  `#[mqtt_topic]` surface is identical, and the typed facade works for
  `serializer = ...` topics too, since the facade-lift prerequisite (§2, §9)
  lands before RPC.

**Remote errors and interop (the one wrinkle).** `response = Result<T, E>`
(§6) is the most Rust-flavored choice: `Result`'s encoding is a
serializer/serde convention (a discriminant in binary, `{"Ok":..}`/`{"Err":..}`
in serde-JSON), so a non-Rust responder must reproduce that exact shape. For a
cross-language endpoint, prefer either a flat response type or a documented,
language-neutral error envelope declared as an ordinary struct. `Result<T, E>`
stays the ergonomic choice for Rust-to-Rust. This is the interop cost referenced
in §6.

**Serializer strategy** (a possible bincode deprecation note and a "choosing a
serializer" guide) is a library-wide decision deferred to the very end and
tracked in `ROADMAP_v5.md` §4b, not an RPC concern; RPC just inherits whatever
serializer the topic uses. (An earlier draft named `wincode` as a successor
default; that was rejected — stay on bincode.)

## 11. Security and reliability model (as shipped)

Consolidates the trust and failure-behavior notes previously scattered across
§3 and §10 into one authoritative statement, verified against the shipped code
(`core/src/client/rpc/caller.rs`, `async_client.rs`,
`routing/subscription_manager.rs`).

### 11a. Reply-topic integrity: trust the broker's ACLs

**The correlation layer provides addressing, NOT authentication.** Neither of
the two v5 primitives is a capability token:

- The **response topic** is `rpc/reply/{instance_id}`. `instance_id` carries
  64-bit entropy (`RandomState` + PID + process counter, hex-encoded,
  `caller.rs:308-317`), so it is not trivially enumerable *blind* — but it is
  emphatically NOT a secret. It travels in plaintext in every request's
  `response_topic` property, and leaks through broker logs, packet capture, and
  shared-subscription diagnostics.
- The **correlation token** is a monotone `AtomicU64` starting at 0
  (`caller.rs:150-163`), serialized as 8 big-endian bytes. It is trivially
  guessable by design — uniqueness within a caller is all it needs, because the
  unique response topic already separates callers (§3, §4).

**Consequence — the spoofed-reply vector.** Any principal that can (a) learn a
caller's response topic and (b) obtain publish rights on it can inject a forged
reply with a guessed token; if that payload happens to decode as the declared
response type, the caller accepts it as genuine. There is no signature, nonce,
or sender check on the reply path. **Reply-topic integrity therefore rests
entirely on broker ACLs:** deployments that care must restrict publish rights on
the `rpc/reply/*` namespace (or a custom `response_topic_prefix`) to trusted
principals. This is a deliberate consequence of the "no `rand`/`uuid`
dependency" decision (§3); swapping the token for an unguessable random value
(uuid v4 / a CSPRNG) would harden (b) against blind guessing but not (a) topic
disclosure, and is an acceptable future swap if a threat model demands it.

**What the design DOES defend against**, independent of ACLs:

- **Hostile/malformed peer `response_topic` (responder side).** `respond`
  publishes via `client.get_publisher::<Reply>(&response_topic)`
  (`responder.rs:463-476`), which applies the standard wildcard/empty-topic
  validation, so a crafted reply topic fails cleanly at one validation point
  rather than mis-routing.
- **Non-RPC traffic on the request topic.** A publish lacking
  `response_topic`/`correlation_data` is skipped with a `warn!`
  (`responder.rs:150-159`), so a stray publisher cannot drive a phantom handler
  invocation.
- **Registry poisoning by malformed tokens.** Replies with a missing,
  malformed (≠ 8 bytes), or unknown token are dropped with a `debug!`
  (`caller.rs:242-302`); an unknown token is the expected benign late-reply
  case and cannot mis-deliver, since tokens are monotone and never reused
  within a caller.

Interop note: the token layout is a *private* convention — a foreign responder
echoes `correlation_data` verbatim and never parses it (§10), so none of the
above weakens or depends on cross-language behavior.

### 11b. Behavior across reconnects

RPC state spans two independent layers, and only the wire layer is disturbed by
a reconnect:

- **Wire layer (SUBSCRIBE packets).** rumqttc does NOT re-subscribe on its own.
  Our event loop does: on `CONNACK` with `session_present=false` it calls
  `subscription_manager.resubscribe_all()` (`async_client.rs:229-246`), which
  replays every active pattern — including the response topic — via
  `handle_resubscribe_all` (`subscription_manager.rs:642-690`). With
  `session_present=true` it replays nothing and relies on the broker. The
  default `SessionPolicy::CleanPerConnection` yields `session_present=false`, so
  by default our manual re-SUBSCRIBE is the path that runs;
  `SessionPolicy::Resume`/`ResumeFor` (v5) hand the job to the broker instead.
- **In-memory layer (`TopicRouter` + the caller's `Subscriber` channel + the
  dispatch task).** Survives reconnects untouched.

**Therefore a transient disconnect does NOT tear down a caller.** The dispatch
loop's `Subscriber::recv()` returns `None` — the only path that drains the
registry and wakes every pending call with `CallerClosed`
(`caller.rs:283-292`) — solely on *full* connection teardown: a broker
DISCONNECT, an explicit `shutdown()`, or `MaxErrorsExceeded` (10 consecutive
poll errors, `async_client.rs:316-344`). A transient drop-and-reconnect leaves
the channel alive and `recv()` simply parked. The observable effects:

- **In-flight calls during the gap** fail on their own `Timeout`
  (`caller.rs:210-227`), NOT `CallerClosed`. The request message is not
  retracted (MQTT has no unsend), so the responder may still execute — same
  caveat as any timeout (§4).
- **Calls issued after the reconnect** work normally once `resubscribe_all` has
  re-established the response-topic SUBSCRIBE; the caller handle, registry, and
  dispatch task are the same instances as before the drop.
- **A `Lagged` on the response channel** (backpressure, not disconnect) drops
  those replies (`caller.rs:268-272`); their callers surface it as `Timeout`.

Failure surface worth flagging (unchanged from §3): if the broker *rejects* the
response-topic SUBSCRIBE on (re)connect — e.g. an ACL that forbids
`rpc/reply/*` — there is no direct diagnostic on the caller; every call simply
times out, and the only signal is the connection-level `SubAckObserved`
`warn!`. Until Track B correlation lands there is no better surface.
