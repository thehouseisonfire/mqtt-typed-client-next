# PLAN: extract the backend trait (§5 step 1)

> **ARCHIVED — §5 step 1 COMPLETE (2026-07-26), commits A through I.** The text
> below still narrates commit G as open; read it as a historical record, not as
> current state. **The durable record of what the two-backend extraction proved
> is `DESIGN_BACKEND_ABSTRACTION.md` §11, not this file** — read that before
> opening §5 step 2. What survives here and nowhere else is the per-commit
> reasoning: §3-E (the CI feature sets, cited from `.github/workflows/ci.yml`),
> §3-F (why `backend-rumqttc` stays in `default`), §3-G (why the fork pin is
> `0.33.3` rather than `0.34.0-alpha`, cited from `Cargo.toml`).

Working plan for `DESIGN_BACKEND_ABSTRACTION.md` §5 step 1: extract
`MqttBackend` / `MqttEventSource` / `MqttBackendFactory` with **two** impls from
the start (`backend-rumqttc` upstream, `backend-rumqttc-next` fork), plus the
tier-1/tier-2 capability machinery of §4b.

Status: **revision 3** — folded two adversarial critique rounds (2026-07-25).

**Current position (2026-07-26): commit G is OPEN.** A-F are landed and reviewed;
see §3-G for what G is doing and the two divergences it opens with (the fork
version is `0.33.3`, not `0.34.0-alpha`; and G is preceded by a pure refactor,
G1, that turns the backend conversions into free functions).

**Implementation progress (2026-07-26): commits A through F are landed**
(`7708841`, `242e48f`, `a6a25e2`, `f57c43d`, `1c24ace`, `d1348e0`, `e67bb4b`,
`2d9a3c5`, `52a1269`, `0fd4ff3`, `7aa06e8`, `fb3545e`). A-F were reviewed and
every review folded. **Next is commit G**; the default-backend question it would
have raised is settled at the end of §3-F. Three things the A-D′ review changed
that later commits depend on:

- The `Into<MqttClientError>` bound is now honoured at the call sites, so a
  backend with its own error type compiles. It did not before.
- The persistence predicate excludes `ResumeFor(Duration::ZERO)`.
- `publish` returns `()`, not `PublishHandle`, and `BackendEvent::Message`
  carries no ack token — so **commit G cannot exercise the two ack axes**
  without reopening the trait. Recorded as accepted debt in DESIGN §2; do not
  plan G around them.

One local-environment fact that bore on §5's gates: `cargo test --workspace
--all-features` does not link here, because `--all-features` turns on the
engine's `paho` feature and `paho-mqtt3a-static.lib` is unavailable. **Closed by
commit E** — the gate is now the named feature sets (`FULL_FEATURES` /
`CORE_FEATURES` in `ci.yml`, reproducible locally per `CONTRIBUTING.md`), which
never name a paho feature, so the local and CI gates finally agree.
Every finding was re-verified against the tree before being adopted; §0.5 and
§0.6 record the ones that changed the plan's shape, and the checks that came
back negative are recorded too, so they are not re-litigated.

---

## 0. Findings that change the design doc

Verified against the tree at `9309098`.

### 0.1 §5 step 0 is ALREADY DONE — the doc is stale

§1 lines 62-65 list the internal wire types as the "worst" rumqttc leak:

> **Worst:** `publish_options.rs:16` `PublishPropsWire.v5 = rumqttc::v5::…PublishProperties`.
> `subscribe_options.rs:36` `build_v5_filter -> rumqttc::v5::…Filter`; `RetainHandling::to_rumqttc`.

Neither holds today. `publish_options.rs` and `subscribe_options.rs` contain
**zero** `rumqttc` references. The neutral types (`PublishPropsNeutral`,
`SubscribeOptions`, `RetainHandling`, `RawMeta`, `Mqtt5Meta`, `BackendEvent`)
are all rumqttc-free, and both wire builders (`build_v5_filter` at
`protocol.rs:447`, `build_publish_properties` at `:471`) live **inside**
`protocol.rs` — already on the backend side of the facade.

**One exception, stated precisely:** `BackendPollError` (`protocol.rs:112-115`)
*does* carry rumqttc types and *does* cross the module boundary —
`async_client.rs` receives it from `poll`. This is deliberate (see §2.4); the
strong claim "no rumqttc type crosses the facade" is false, the useful claim
"no rumqttc type crosses the facade *in a neutral position*" is true.

**Consequence:** step 0 is not a prerequisite to schedule; it is a doc
correction to fold.

### 0.2 The exhaustive leak surface (measured)

`grep -rc rumqttc core/src` — every file, with what it becomes:

| File | refs | Nature | Destination |
|---|---|---|---|
| `client/protocol.rs` | 38 | the facade itself (incl. ~290 lines of tests, `:484-775`) | → `backend/rumqttc/` impl |
| `client/connection_options.rs` | 41 | `to_backend_v4/v5`, rustls type, tweak hook, escape hatch | → split; **the hardest file**, see §2.6 |
| `client/error.rs` | 17 | `from_v4`/`from_v5`/`from_backend*` | → `From` impls in the backend module |
| `routing/grant.rs` | 6 | `SubReasonCode::from_v4/from_v5` | → backend module |
| `routing/subscription_manager.rs` | 6 | **tests only**; **5** `BackendClient` construction sites (`:955,:984,:1021,:1055,:1612`) — three v4, two v5 — plus a helper whose *signature* is `rumqttc::v5::EventLoop` (`:1015`) | → test helper behind the active backend |
| `client/async_client.rs` | 4 | construction choke point `:101-114` | → `MqttBackendFactory::connect` |
| `connection_state.rs` | 3 | `DisconnectReasonCode::from_v5` | → backend module |
| `message_meta.rs` | 2 | `Mqtt5Meta::from_v5_properties` | → backend module |
| `lib.rs` | 2 | `pub use rumqttc::tokio_rustls::rustls` **(PUBLIC)** | → see 0.3 |
| `client.rs` | 1 | doc comment | trivial |

Plus `mqtt-topic-engine/src/qos.rs` behind the engine's own `rumqttc` feature —
a **separately published crate** (0.2.0 on crates.io). See §2.5.

### 0.3 The public rustls leak is NOT out of scope (corrected)

Revision 1 called this a *path* problem and deferred it. That was wrong on the
scheduling, and possibly wrong on the diagnosis:

- `lib.rs:204` `pub use rumqttc::tokio_rustls::rustls;`
- `connection_options.rs:105` `pub(crate) config: Arc<rumqttc::…rustls::ClientConfig>`
  — a **field**, constructed through public `From` impls (`:120-140`).
- `connection_options.rs:635` `fn rustls_configuration(..) -> rumqttc::TlsConfiguration`.
- **`tls-rustls` is in the root crate's `default`** (`Cargo.toml:62`), and
  `examples/004_hello_world_tls.rs` has `required-features = ["tls-rustls"]`
  (`Cargo.toml:109`).

Since the fork backend must pass the full suite and the examples, the rustls
path has to become backend-conditional as part of this work. It cannot be
deferred to a later release.

**RESOLVED 2026-07-25 (was the plan's largest open risk).** Both families pin
`tokio-rustls ^0.26.0` — upstream `rumqttc` 0.25.1 and both fork crates
(crates.io dependency metadata). tokio-rustls 0.26 re-exports rustls 0.23, so
`rustls::ClientConfig` is the **same type** in either build. The public
`From<rustls::ClientConfig>` impls (`:120-140`) do **not** diverge, and the
public API does not become backend-specific. This is a refactor, not a release
decision.

(They differ on `rustls-webpki` 0.102 vs 0.103 and `rustls-pemfile` vs
`rustls-pki-types`, but those are internal to rumqttc and cross no boundary of
ours.)

What still must become backend-conditional is the *plumbing*, not the type:
`rumqttc::TlsConfiguration` and `rumqttc::Transport` (`:539`, `:635`) are
per-crate types with no shared definition, and the fork has a separate
`Transport` per protocol crate (§2.1). So §0.3's scheduling conclusion stands
even though its type-identity fear did not materialize.

`connection_options.rs:650-663` `pub mod backend { pub use rumqttc; … }` stays
semver-exempt — but it must become cfg-branched, and `BackendOptions<'_>` becomes
a per-backend type. That is real work, not a free pass.

### 0.4 `is_v5`: two definitions, four call sites

Definitions: `protocol.rs:149`, `async_client.rs:584` (a forwarder).
Calls: `async_client.rs:416` (SubscribeOptions gate), `async_client.rs:585`
(the forwarder's body), `rpc/caller.rs:101`, `rpc/responder.rs:110`.

They do **not** gate the same thing: the two RPC sites gate v5 *publish
properties* (response topic / correlation data), `:416` gates
`SubscribeOptions` including `$share`. §2.2 splits accordingly.

### 0.5 What the critique changed (adopted after verification)

Five blockers, all re-verified before adoption:

1. **CI uses `--all-features` in 8 places** (`ci.yml:49,52,62,63,117,137,201,202`),
   and the MSRV job (`:23`, Rust 1.85.1) builds `--all-features`. Two
   mutually-exclusive backend features break every one of them. → new commit
   **before** the feature switch (§3 commit E).
2. **The engine dependency is unconditional** — `core/Cargo.toml:63`
   `mqtt-topic-engine = { …, features = ["rumqttc"] }`. Upstream rumqttc enters
   the graph even in a fork-only build, so mutual exclusion would exist in code
   but not in the dependency graph. → the feature must move to the backend
   feature (§2.5).
3. **`rumqttc/feat` without `?` implicitly activates an optional dep.**
   `core/Cargo.toml:22-26` (`websocket = ["rumqttc/websocket"]`, etc.) — once
   `rumqttc` becomes optional, `--features backend-rumqttc-next,tls-rustls`
   silently enables *both* backends and trips the `compile_error!`. → transport
   features need `rumqttc?/…` plus parallel fork entries.
4. **TLS is not deferrable** — §0.3 above.
5. **The root facade crate cannot select a backend at all.** `Cargo.toml:57`
   depends on core with default features and no backend passthrough, so
   `backend-rumqttc-next` would be unreachable from the published crate.

Numeric corrections to revision 1, all confirmed against source: `is_v5` is 2
definitions + 4 calls (not "four call sites"); the docs.rs block is
`core/Cargo.toml:15-16` (not `:18`). Revision 1 said six `AsyncClient::new` in
`subscription_manager` (that was the *mention* count); revision 2 said three;
**both were wrong** — there are five `BackendClient` construction sites, and the
three-count came from grepping `AsyncClient::new`, which misses the v5 path.

**The load-bearing conclusion: the trait extraction is the easy half. The
feature/dependency/TLS layer is the hard half, and revision 1 had it as a
footnote.**

### 0.6 What the second critique round added

Three findings the first round missed, all re-verified:

1. **The `macros` → `core` dependency edge defeats backend selection.** See
   §2.9 — the sharpest self-contradiction in revision 2, since commits E and F
   prescribed mechanisms that do not compose.
2. **CI's `--all-features` applies to the root package only.** `cargo metadata`
   reports `workspace_default_members = [mqtt-typed-client 0.3.0]` — the root
   manifest carries both `[workspace]` and `[package]`. So `ci.yml:49`'s
   `clippy -D warnings` never lints `core`/`macros`/`engine`, and core's own
   unit tests (including the ~290 lines commit C relocates) run **only** at
   `ci.yml:58` `cargo test --workspace --lib`, with default features. Our local
   gate says `--workspace --all-features`; CI does not. Commit E must reconcile
   them, or they diverge from the first commit onward.
3. **`--all-targets` silently skips `required-features` targets.** See §3 E.

And one pleasant surprise. `.cargo/audit.toml` ignores four RUSTSEC advisories,
**all** in `rustls-webpki` 0.102.8 reached via `rumqttc` 0.25.1, with a REVISIT
note to drop them "the moment rumqttc bumps its rustls/rustls-webpki and
rustls-webpki >= 0.103.x becomes reachable". §0.3 established that the fork
pulls **rustls-webpki 0.103.12**. So the fork backend resolves all four. That is
an argument for this work that the plan had not noticed — worth stating in the
CHANGELOG entry (commit I). Note also that the security job (`ci.yml:141-160`)
passes no `--features`, so it audits the default graph only.

Refuted on inspection, recorded so it is not re-litigated: §0.3 (rustls risk
resolved) and §1 item 5 (TLS *plumbing* stays backend-conditional) are **not**
in conflict — the resolution was about type identity, the scope item is about
plumbing, and `rumqttc::TlsConfiguration`/`Transport` remain per-crate types.

---

## 1. Scope

### In scope

1. The three traits, with `BackendEvent` kept as-is (already neutral).
2. `backend-rumqttc` impl — behaviour-identical to today's `protocol.rs`.
3. `backend-rumqttc-next` impl — the fork.
4. **The feature matrix**: mutual exclusion, `?`-guarded transport features,
   conditional engine feature, root-crate passthrough, CI rework, docs.rs lists.
5. **Backend-conditional rustls/TLS plumbing** (§0.3).
6. Tier-1 `static_capabilities()` and tier-2 `narrow_for(&ConnectionOptions)`,
   replacing `is_v5()`.
7. `CapabilityError` extended with the precondition-naming variants (§4b rule 3).
8. `CHANGELOG.md` entry; `unstable-backend-api` cfg-branching.

### Explicitly out of scope

- **Deferred ack / outbound-ack correlation consumer halves.** The capability
  machinery is built; no ack API is exposed.
- **Tier 3 (CONNACK-negotiated narrowing).** §4b defers it deliberately.
- **An `mqtt-topic-engine` release.** See §2.5 — avoidable.
- **mqtt5 backend.** That is §5 step 2-3.
- **Reconnect-as-backend-policy.** The §5 standing condition says do not
  *freeze* the seam around this pair; it does not say build the policy now. We
  satisfy it by keeping `MqttEventSource` minimal (§2.3).

---

## 2. Design decisions

### 2.1 Two sibling backend modules, allowed to duplicate

Upstream ships v4 and v5 in one crate; the fork splits them into
`rumqttc-v4-next` / `rumqttc-v5-next` with a `rumqttc-next` facade that is
`pub use rumqttc_v5::*`. So the fork backend depends on **two** fork crates and
cannot be a crate-alias of the upstream impl.

**Decision:** `backend/rumqttc/` and `backend/rumqttc_next/` as siblings, free
to duplicate. Do NOT unify behind a macro or a shared generic in this step —
the premise of the exercise is that the backends differ, and unifying now would
bake in the assumption we are testing. Extract commonality later, with evidence.

**Duplication cost, measured** (`git diff --stat main eval/rumqttc-next-0.34-alpha`),
correcting revision 1's "~600 lines of normalizer code":

| File | Δ lines | Why it diverges |
|---|---|---|
| `connection_options.rs` | **118** | `MqttOptions::new(id, (host, port))`; `set_keep_alive` takes `u16` seconds, not `Duration`; `set_credentials` takes owned; **a separate `Transport` type per protocol crate**, which forced an intermediate `TransportPlan` with `into_v4`/`into_v5` |
| `protocol.rs` | 107 | the normalizers |
| `subscription_manager.rs` | 38 | tests |
| `error.rs` | 35 | error mapping |
| `qos.rs` (engine) | 27 | see §2.5 |

So the duplication is normalizers **plus** options lowering **plus** validation
(which exists specifically to pre-empt rumqttc's assert-panics — the fork's
asserts differ) **plus** transport lowering **plus** error mapping. The largest
divergence is in the file revision 1 barely mentioned.

**These Δ figures are a LOWER bound.** The eval branch renamed the fork *onto*
the `rumqttc` name (`rumqttc = { package = "rumqttc-v4-next", … }`,
`rumqttc_v5 = { package = "rumqttc-v5-next", … }`), so every existing path kept
resolving and the diff shows only semantic drift. With two coexisting backends
both families need distinct dep names, so the fork module needs a full path
rewrite **on top of** the measured Δ. Cherry-picking the eval diff will not work.

Good news from the same manifest: the fork's transport feature names are
**identical** to upstream (`use-rustls`, `use-rustls-no-provider`,
`use-native-tls`, `websocket`, `proxy`), so the "parallel fork entries" of §0.5
finding 3 are mechanical.

Mitigation: duplicate the normalizer tests too (`protocol.rs:600-733`, as of
`9309098`), so a divergence is caught rather than assumed absent.

### 2.2 `Capabilities` shape

§4b rule 2 forbids a flat per-backend bool. Revision 1's `mqtt5_properties`
axis violated the same rule by collapsing three distinct gates back into one
(§0.4). Corrected:

```rust
pub(crate) struct Capabilities {
    publish_properties: Support,     // rpc/caller.rs:101, rpc/responder.rs:110
    subscribe_options: Support,      // async_client.rs:416
    shared_subscriptions: Support,
    outbound_ack_correlation: Support,
    deferred_inbound_ack: Support,
}

enum Support {
    Unsupported { reason: UnsupportedReason },
    Supported,
    /// Present, weaker guarantee — e.g. deferred ack on v4: the mechanism works
    /// but there is no bounded inbound window (§4 footnote ‡).
    Degraded { limitation: Limitation },
}

enum Limitation { UnboundedInboundWindow, ReasonCodeUnavailable }
```

`Degraded` carries an **enum, not a `&'static str`** — revision 1 introduced a
stringly-typed field two paragraphs after committing to name preconditions as
data (§4b rule 3). Machine-readable from the start; otherwise swapping the
string for an enum later is its own refactor.

**Dispatch rule for the `:416` gate — required, because one `Support` verdict
loses information.** `async_client.rs:416-419` passes
`config.subscribe_options.requires_v5_feature()` into `CapabilityError::RequiresV5
{ feature }`, and `subscribe_options.rs:74-80` distinguishes
`"MQTT 5 shared subscriptions ($share)"` from `"MQTT 5 subscribe options"`. So
the two axes are consulted together:

```text
if share_group.is_some() -> shared_subscriptions
else                     -> subscribe_options
```

This is what gives `shared_subscriptions` a consumer in this step; without the
rule the axis is declared and never read, and the error message regresses to a
single undifferentiated label.

**The backstop inside the backend stays.** `protocol.rs:168-174` (publish) and
`:217-222` (subscribe) hold a second, backend-internal copy of the same gate,
also producing `CapabilityError::RequiresV5`. Commit D replaces the *facade*
gate; the backstop remains inside the impl by design (`protocol.rs:204-208`
calls it "the unbypassable backstop"). Stated here so D does not read as a
half-finished migration.

**Scope check:** `publish_properties`, `subscribe_options` and
`shared_subscriptions` have consumers in this step (the `is_v5` replacements,
per the dispatch rule above). The two ack axes are carried as
declared-but-unconsumed data — justified because they are the reason the lattice
exists and the fork/upstream difference in them is what commit G is meant to
exercise.

Confirmed non-issue: `CapabilityError` is already `#[non_exhaustive]`
(`error.rs:125`), so the new variants are additive.

**Open, deliberately unresolved:** whether `Degraded` should be a hard tier-2
error. §5a correction #2 says the local backstop cap is *mandatory* on v4, which
argues for erroring. But this step exposes no ack API, so nothing consumes it
and freezing the policy now is speculative. Decide when the consumer half is
built.

### 2.3 `MqttEventSource` stays minimal

The §5 standing condition. Concretely: `poll(&mut self) -> Result<BackendEvent,
Self::Error>` and nothing else. No `reconnect()`, `backoff()`, `is_connected()`
— each would encode "the library drives the loop", which mqtt5 will contradict.

Reconnect stays in `async_client.rs::run`, untouched.

### 2.4 Error types: two targets, not one

Revision 1 proposed a single `Into<MqttClientError>` bound and called the design
doc inconsistent. It is not inconsistent — the code has two genuinely different
paths:

- `MqttBackend::Error` → `MqttClientError` (`error.rs:365,370`).
- `MqttEventSource::Error` → `ConnectionEstablishmentError` (`protocol.rs:120-131`).

**And `BackendPollError` preserves the protocol-typed error on purpose**
(`protocol.rs:109-111`): `establish_connection` recovers the broker reason code
out of `ConnectionRefused` instead of flattening it (PLAN_0.4 B2). A naive
"convert at the facade edge" loses that.

**Decision:** keep the two associated types with their two bounds, exactly as
the design doc §2 has them.

**The regression net does not exist — build it first.** Verified: `into_establishment_error`
appears only at its definition (`protocol.rs:120`) and its single call
(`async_client.rs:193`); there is **zero** test coverage in `core/src` or
`tests/`. And the call sits behind `establish_connection`, which needs a
rejecting broker.

So write a **unit** test that constructs `BackendPollError::{V4,V5}` from a
synthesized `ConnectionError` carrying a `ConnectionRefused` code and asserts
the reason code survives into `ConnectionEstablishmentError`. Not an integration
test — only the unit form survives commit C's refactor as a regression net, and
only it runs without a broker. This is a precondition of C, not a nicety.

### 2.5 QoS conversion and the engine dependency

`QoS::to_rumqttc()` / `to_rumqttc_v5()` live in the published
`mqtt-topic-engine` behind its `rumqttc` feature. The fork **unifies** its two
`QoS` types (one type from `mqttbytes-core`), which the eval branch confirms:
`impl From<v5 QoS>` collides with `impl From<v4 QoS>` and had to be deleted
(`qos.rs`, 27 lines changed).

Two consequences revision 1 missed:

1. Core **cannot** write `impl From<fork QoS> for mqtt_topic_engine::QoS` —
   both types are foreign, so this is an orphan violation. Free functions in
   `backend/rumqttc_next/qos.rs` are the only option, not a style preference.
2. `protocol.rs:326,382` currently do `qos: p.qos.into()` via the engine's
   `From`. On the fork path those call sites change — this is per-inbound-message
   code, not a peripheral detail.

**And the engine feature must become conditional** (blocker 2). Today
`core/Cargo.toml:63` pins `features = ["rumqttc"]` unconditionally. Change to:

```toml
mqtt-topic-engine = { path = "../mqtt-topic-engine", version = "0.2.0" }
# and, in [features]:
backend-rumqttc = ["dep:rumqttc", "mqtt-topic-engine/rumqttc"]
```

This still needs **no engine release** — we are changing *our* dependency
declaration, not the engine. Revision 1's conclusion survives; its justification
did not.

### 2.6 `connection_options.rs` is the hard file, and commit B is not a pure move

Revision 1 promised commit B as "pure relocation, the diff reads as a move".
Verified false on the first file:

- `backend_tweaks: Vec<Arc<BackendTweakFn>>` is **private** (`:203`, no
  `pub(crate)`), and the tweak-application loops are inside `to_backend_v4/v5`
  (`:440`, `:501`). Moving the conversions requires widening visibility.
- `type BackendTweakFn = dyn Fn(&mut backend::BackendOptions<'_>)` (`:207`) and
  `pub mod backend` (`:650-663`) are a rumqttc-typed field and module living
  *inside* the neutral options type. "Neutral options stay, conversion moves"
  does not describe them.

Orphan rule is *not* a problem — every error type is crate-local and
`pub(crate)` fields are visible crate-wide.

**Decision:** commit B is honestly labelled a refactor, not a move, and it
carries the visibility widening explicitly in its message.

### 2.7 Trait bounds must include `Debug`

`protocol.rs:29-32` states it: "`Clone` + `Debug` are load-bearing: `MqttClient`
derives both". `BackendClient` is held as a field in four types —
`publisher.rs:17`, `core/src/connection.rs:16`,
`subscription_manager.rs:196`, `async_client.rs:32` — of which three derive
`Debug`/`Clone` (`MqttConnection` does not). The
design doc §2 bound is `Clone + Send + Sync + 'static` — **missing `Debug`**.
Add it, or a second backend without `Debug` breaks four `derive`s.

### 2.8 The fork raises MSRV from 1.85.1 to 1.89 — the fork feature cannot be MSRV-tested

Verified 2026-07-25 via crates.io metadata:

| Crate | MSRV | Edition |
|---|---|---|
| `rumqttc` 0.25.1 (upstream) | 1.64.0 | 2021 |
| `rumqttc-v4-next` 0.34.0-alpha | **1.89** | 2024 |
| `rumqttc-v5-next` 0.34.0-alpha | **1.89** | 2024 |

Our declared `rust-version` is `1.85.1` (root and `core/Cargo.toml:5`), and the
CI matrix pins it (`ci.yml:23`). Cargo has **no per-feature MSRV** — a single
value per crate — so we cannot declare "1.85.1, except 1.89 with the fork".

**Decision:** keep `rust-version = "1.85.1"`, and the MSRV job builds the
**default backend only**. `backend-rumqttc-next` is documented as requiring
1.89+. Acceptable because the fork backend is non-default and experimental; it
would be unacceptable if it ever became default, which is a separate, later
decision.

This is a hard constraint on commit E: the feature matrix must be structured so
the MSRV job selects a subset, not "everything".

### 2.9 `macros` must stop depending on `core` — otherwise E and F contradict each other

`macros/Cargo.toml:21` holds `mqtt-typed-client-core` in `[dependencies]` (not
only in `[dev-dependencies]:25`), and `macros` is `proc-macro = true` (`:14-15`).

Commit E gives the *root* crate `default-features = false` plus a backend
passthrough. Commit F requires `backend-rumqttc` to stay in core's `default`
because otherwise `macros` fails to build. **These do not compose:** turning
defaults off on the root→core edge does nothing to the macros→core edge. Either
features unify across the workspace and a fork-selecting build gets *both*
backend features (→ `compile_error!`, fork unbuildable in-workspace), or the
proc-macro host graph is resolved separately and `core` is compiled twice — in
which case a "fork-only" build still pulls upstream rumqttc, which is exactly
the dependency-graph property §0.5 finding 2 exists to obtain.

**The dependency is nearly vestigial.** Verified: every compile-time reference
`macros` makes into core is an engine re-export —
`analysis.rs:7` `topic::topic_pattern_path::TopicPatternPath`, plus
`CacheStrategy`, both re-exported at `core/src/topic.rs:11-13` from
`mqtt-topic-engine`. Everything else (`codegen.rs:152-266` —
`MqttClient`, `MessageMeta`, `SubscriptionBuilder`, `MessageSerializer`, …) is
**tokens inside `quote!`**, resolved in the *user's* crate at expansion time, not
a build dependency of `macros`.

**Decision: `macros` depends on `mqtt-topic-engine` directly and drops
`mqtt-typed-client-core` from `[dependencies]`.** This removes the invariant
that commit F needed, keeps upstream rumqttc out of the proc-macro host graph,
and is a small, independently verifiable change. Do it **before** E, as its own
commit.

Residual: core stays in `macros`'s `[dev-dependencies]` for its `#[cfg(test)]`
modules, so `cargo test --workspace` still pulls it. That is acceptable — dev-deps
do not affect the published dependency graph — but it means the workspace test
command needs a backend selected, which the E matrix handles.

---

## 3. Commit sequence

Each is independently green. **The gate changes at E** — from E onward
`--all-features` is no longer meaningful, so the gate becomes an explicit
feature matrix (see §5).

**A. `docs(backend): correct §1/§5 — step 0 already complete`**
Fold §0.1 and the measured table §0.2 into the design doc. No code.

**A′. ~~Verify the rustls/tokio-rustls version question~~ — DONE 2026-07-25,
cleared.** Same `tokio-rustls ^0.26.0` on both sides; see §0.3. The same check
surfaced the MSRV problem in §2.8, which is a real constraint on E.

**B. `refactor(core): move rumqttc conversions behind a backend module`**
Create `core/src/backend/mod.rs` + `core/src/backend/rumqttc/`. Move the
conversions out of `error.rs`, `grant.rs`, `connection_state.rs`,
`message_meta.rs`, `connection_options.rs`. Carries the `backend_tweaks`
visibility widening (§2.6). Labelled a refactor, not a move.

**C. `feat(core): introduce MqttBackend/MqttEventSource/MqttBackendFactory`**
Define the traits (with `Debug`, §2.7; two error targets, §2.4). Implement for
the relocated rumqttc code. `async_client.rs:101-114` becomes
`MqttBackendFactory::connect`. `protocol.rs`'s ~290 lines of tests move with
the impl. Single backend; no features yet. Precondition: the reason-code
recovery test from §2.4 exists.

**D. `feat(core): Capabilities lattice replacing is_v5`**
Tier 1 + tier 2, the four call sites, the extended `CapabilityError`. Tests:
each tier-2 rejection names its precondition.

**D′. `refactor(macros): depend on mqtt-topic-engine instead of core`**
§2.9. Small, independently verifiable, and it removes the invariant that would
otherwise make E and F contradict each other. Must precede E.

**E. `build: explicit feature matrix replacing --all-features`** — **DONE.**
**Must precede any mutual exclusion.** docs.rs lists replace
`all-features = true` (`core/Cargo.toml:15-16`, root `Cargo.toml:53`); CI's 8
`--all-features` sites (`ci.yml:49,52,62,63,117,137,201,202`) become an explicit
matrix. **No backend feature exists yet** — this commit is green under today's
single backend, which is what keeps bisect intact.

**Correction made while implementing:** revision 3 also assigned E the feature
*plumbing* — "transport features become `rumqttc?/…`; the engine feature moves
onto `backend-rumqttc`; root crate gains `default-features = false` + backend
passthrough". That contradicts E's own "no backend feature exists yet", and not
only on paper: `rumqttc?/websocket` is a **hard manifest error** while `rumqttc`
is a non-optional dependency, and `rumqttc` only becomes optional together with
`backend-rumqttc`. **All of it moved to F**, which is where those names first
exist. E is CI, docs.rs metadata, and the invariant guard — nothing else.

**As landed:**
- `scripts/check-feature-coverage.py` enforces constraint 1 against
  `cargo metadata`, plus MSRV ⊆ full and CI-list = docs.rs-list. Verified by
  deleting a serializer from the list and watching it name the two targets that
  would have been silently skipped.
- `FULL_FEATURES` / `MSRV_FEATURES` / `CORE_FEATURES` in `ci.yml`. The MSRV pair
  is two variables with identical contents *today*; that is the shape constraint
  3 asks for, and F narrows `MSRV_FEATURES` rather than restructuring the job.
- Constraint 2 resolved as **both**: `clippy --workspace --all-targets` at
  default features (this is what lints core/macros/engine — a root-package
  invocation never does), plus `-p mqtt-typed-client` at the full set.
- **New coverage, previously absent:** core's own feature-gated unit tests and
  per-crate `cargo doc`. Neither had ever run — root-level `--all-features`
  selects the root package alone. The doc build immediately failed on 16 broken
  intra-doc links in core, fixed in `2d9a3c5`.
- Constraint 4 honoured: `ci.yml`'s engine line is untouched.

**What the review of E corrected** (one code-review pass + one adversarial pass;
they disagreed on the first item, and the adversary was right):

- **`cargo clippy -p <root>` DOES lint every workspace member.** It works
  through `RUSTC_WORKSPACE_WRAPPER`, and `-- -D warnings` reaches all of them,
  so the original justification for the two clippy passes was false — nothing
  was ever "unlinted". What `-p` actually controls is *target* selection, and
  the real hole was core's own `#[cfg(test)]` code at non-default features,
  which no invocation selected. Closed by a third clippy pass on core.
- **The silent-skip hazard is narrower than claimed.** It applies to implicit
  selection (`--all-targets`) only; `cargo test --test foo` with unmet
  `required-features` hard-errors. So the exposure was exactly the clippy steps
  — which are also the only thing that compiles the examples at all.
- **The guard's perimeter had holes:** the engine's docs.rs list was unchecked
  (it is the one crate published standalone, so its drift is user-visible), and
  nothing related `FULL_FEATURES` to `CORE_FEATURES` even though the whole point
  of the passthrough features is that the two stay equivalent. Both now checked
  (`--forwards-to`).
- **The MSRV job skipped core's tests**, so an edition-2024-ism inside a
  feature-gated core test module would have broken MSRV users while CI stayed
  green. Now runs everywhere.
- **Published docs still told users `--all-features`** (`src/lib.rs`,
  `examples/README.md`) — which breaks at F. Replaced with explicit lists.

**Carried into F as constraints:**

- `scripts/check-feature-coverage.py` now models `--no-default-features`, which
  F needs the moment the fork is built as `--no-default-features --features
  backend-rumqttc-next,…`. But note the second-order problem: **the coverage
  assertion will demand that `MSRV_FEATURES` contains any fork-gated target's
  `required-features`**, which directly contradicts §2.8. F must add an
  exemption, not widen the MSRV set.
- `cargo clippy --workspace --all-targets` and `cargo test --workspace --lib`
  are defaults-only invocations, and after F `--workspace` unifies core's and
  root's defaults — the fork cannot be selected through either. F needs its own
  steps for the second backend; it is not purely "narrow `MSRV_FEATURES`".
- `CORE_FEATURES` must split into a full/MSRV pair at F, like the root pair.
- **`resolver = "2"` is load-bearing and accidental.** It is set explicitly
  despite `edition = "2024"`, which turns MSRV-aware version selection OFF.
  `Cargo.lock` is gitignored, so the 1.85.1 job resolves fresh every run;
  bumping to `resolver = "3"` would expose that. Do not bump it during F/G.

Four constraints on the matrix, each of which silently breaks something if
missed:

1. **Every feature-set must be a superset of the union of all
   `required-features` sets.** `--all-targets` *silently skips* a target whose
   `required-features` are unmet and exits 0. Root declares them on
   `004_hello_world_tls` (`tls-rustls`), `016_custom_payload_formats`
   (`macros`), `100_all_serializers_demo` (**all 8 serializers**),
   `serializers_integration` (all 8), `serializer_macro_integration`
   (`macros,bincode,json`). Drop one serializer from a hand-written list and two
   targets stop building with no signal. Either assert the invariant in CI or
   generate the matrix from the manifest. **This, not combinatorial explosion,
   is the real risk of E.**
2. **Reconcile `--workspace` with root-only** (§0.6 finding 2). Decide
   deliberately whether clippy/test cover the workspace or just the root; today
   CI does the latter while our stated gate claims the former.
3. **The MSRV job selects a subset** (§2.8) — default backend only, never the
   fork. E must land it in that shape, or F breaks it.
4. **Leave `ci.yml:70` alone** — `cargo test -p mqtt-topic-engine --features
   rumqttc,ntex-mqtt --lib` legitimately keeps the engine's `rumqttc` feature
   bound to the upstream workspace dep.

**F. `feat(core): backend feature selection + compile_error mutual exclusion`**
— **DONE** (`7aa06e8`). Carries the plumbing E could not: `rumqttc` becomes an optional dependency, the
transport features become `rumqttc?/…`, the engine's `rumqttc` feature moves onto
`backend-rumqttc`, and the root crate gains `default-features = false` plus a
backend passthrough. Then `backend-rumqttc` in `default` at **both** levels
(core and root),
`type ActiveBackend`, both `compile_error!`s. Verify: no-backend and
both-backends builds produce the guiding error, not a wall of type errors.

**User-visible behaviour change to record in the CHANGELOG:** today
`cargo build -p mqtt-typed-client-core --no-default-features` and root
`--no-default-features --features json` both build. After F they hit the
no-backend `compile_error!`. That is a real break for anyone building the
published crate with defaults off. **Recorded** in the CHANGELOG's Unreleased
`Changed (BREAKING)`.

**As landed, with two divergences (and see the review fold below):**

- **Only the no-backend `compile_error!` exists.** The both-backends case is not
  expressible yet: `#[cfg(feature = "backend-rumqttc-next")]` on a feature no
  manifest declares fires `unexpected_cfgs`, which `-D warnings` turns fatal.
  It lands with the feature, in G.
- The no-backend error is genuinely the *only* error, and that is not luck:
  `compile_error!` is reported during macro expansion and rustc aborts after
  that phase, so name resolution never runs and no `ActiveBackend` type error
  can leak. CI asserts both halves, because that property is what the guiding
  error depends on.
- **A latent bug surfaced**, unrelated to backends but only reachable once the
  root took core with `default-features = false`: `prelude::BincodeSerializer`
  was re-exported unconditionally while core gates it behind
  `bincode-serializer`, so `--no-default-features --features
  backend-rumqttc,json` did not build. Now gated on the root's `bincode`.

**What the review of F corrected** (`fb3545e`):

- **`macros`'s dev-dep on `core` force-selected the backend at workspace
  scope.** It carried core's default features, which now include
  `backend-rumqttc`, and Cargo unifies that into the same core lib unit — so
  `cargo check --workspace --all-targets --no-default-features` never reached
  the guard. `default-features = false` on the root->core edge cannot undo it;
  different edge. **§2.9's residual note has the direction backwards**: the
  dev-dep does not merely "need a backend selected", it force-selects one and no
  CLI flag removes it. At G this would have unified both backends and made the
  fork untestable in-workspace. The dep is gone entirely — macros' tests only
  ever wanted engine re-exports.
- **Two mechanism claims in F were wrong**, both now corrected at the source:
  rustc does NOT skip name resolution (the `unused_imports` warnings prove it
  runs) — it suppresses resolution-error *reporting* once an error exists, an
  implementation detail; and the `?` in `rumqttc?/…` does not prevent implicit
  backend selection (that keys on `feature = "backend-rumqttc"`, and `dep:`
  syntax means no implicit `rumqttc` feature exists) — it keeps the dependency
  graph lean, which is still worth having.
- **A glob out of a `cfg`'d-out module IS reported** even after the
  `compile_error!` fires. `backend::unstable` was `pub use …::*` and leaked
  E0433. Named module re-export instead; exactly 2 error lines now hold across
  every no-backend feature combination.
- **The CI guard grepped for `ActiveBackend`** — an identifier whose shape
  changes at G. Asserts the error count instead, and covers the root crate too.
- **`MSRV_CORE_FEATURES` added.** The backend features live on core, so without a
  core MSRV twin the MSRV job had no way to decline the 1.89 fork.

**Decided 2026-07-26 (Artem): `backend-rumqttc` stays in `default`.** The
consequence is real — once the fork exists, selecting it needs
`default-features = false` plus a restatement of the whole default set — but the
cost lands on whoever deliberately opts into an experimental backend, and they
are reading the docs anyway. A backend-free `default` would move that cost onto
*every* user and turn the no-backend `compile_error!` into the routine first
experience, for symmetry nobody asked for. The `backend-default` indirection is
not an option at all: Cargo features are additive, so a user cannot switch off
`backend-default` without switching off `default`, and naming a second backend
would enable both and trip the mutual-exclusion error. Do not revisit inside G;
document the fork's invocation instead.

**G. `feat(core): backend-rumqttc-next impl`** — DONE (2026-07-26), reviewed and
folded

The fork behind its own feature: options lowering with `TransportPlan` +
`BrokerPlan`, QoS free functions, cfg-branched `unstable-backend-api`,
duplicated normalizer tests, its own `Capabilities`.

**Verification status.** Green under the fork feature: clippy `-D warnings` with
`--all-targets`, 112 core unit tests, the root lib and doc tests, a dedicated
`cargo doc` build, the guard on the fork feature sets, and both negative cases at
2 error lines.

**The live-broker half is now done too**, after review pointed out it was the
plan's own criterion and was unmet. Against the dev broker on the fork backend:
**all nine suites in `tests/`, 38 tests, pass** — every RPC suite (caller,
responder, serve, macro), `$share`, subscribe options, both serializer suites —
and `cargo run --example 004_hello_world_tls` completes end to end over TLS on
8883.

**And CI now enforces it rather than trusting this transcript.** The
`integration-test` job used to run TWO of the nine suites (§4 flagged it); it now
runs `--tests`, once per backend. That closes the gap the WebSocket bug came
through: no unit test opens a socket, so no unit test could have caught a broker
built with the wrong constructor. The examples job still cannot run the TLS
example — `dev/` (certs included) is gitignored and excluded from the package —
so that one stays a local gate, stated rather than assumed.

**Divergence 1 — the version is `0.33.3`, not `0.34.0-alpha`.** Decided
2026-07-26 (Artem), after checking the registry: the fork maintainer cut BOTH
`0.34.0-alpha` (2026-07-20T01:42Z) and a stable `0.33.3` (2026-07-20T04:16Z, two
and a half hours later) in response to our issue #10. §2.1/§2.8 name the alpha
because that is what existed when they were written and what the eval branch was
ported onto. `0.33.3` is the better target:

- Artem's own public position in `thehouseisonfire/rumqtt#10` is that depending
  on an alpha from a published crate "would pull that alpha into everyone
  downstream of us". Cargo resolves optional dependencies into `Cargo.lock` even
  when their feature is off, so that applies here despite the fork being
  non-default.
- `0.33.3` already carries every *structural* divergence from upstream that G
  exists to exercise, verified against the fetched sources: split v4/v5 crates,
  builder-only `AsyncClient`, `MqttOptions::new(id, impl Into<Broker>)`,
  `set_keep_alive(u16)` whole seconds, `set_credentials(_, impl Into<Bytes>)`
  with no `credentials()` getter, `QoS` unified in `mqttbytes-core`,
  `Publish.topic: Bytes` **on v4 too**, a per-crate `Transport` (hence
  `TransportPlan`), a per-crate `Outgoing`.
- **Both ack axes are present in `0.33.3`**: `outbound_ack_correlation` via the
  `*_tracked` methods + `PublishNotice`/`SubscribeNotice`, and
  `deferred_inbound_ack` via `MqttOptions::set_manual_acks(bool)` +
  `ManualAck`/`ack()`/`prepare_ack()`. `0.34` only re-spells the latter as a
  typed `AckMode { Automatic, Manual }`. So the fork's reason for existing
  survives the version choice — which matters because §5 step 2 is the consumer.

What `0.34.0-alpha` adds that `0.33.3` lacks, none of it on the current path:
session persistence (`SessionStore`, `SessionStoreKey` + 17 `Persisted*` types),
event-loop diagnostics (`EventLoopDiagnostics`, `QueueDiagnostics`,
`RuntimeConfigDiagnostics`, `SessionDiagnostics`, `OutboundDiagnostics`,
`ProtocolViolation`), the restructured publish/subscribe surface
(`PublishOptions`, `SubscribeFilterInput`, `TopicFilter`, `IntoPublishPayload`,
`unsubscribe_many*`), `ClientError` renamed + `#[non_exhaustive]`,
`ClientBuildError`/`try_build()`, and the `stream`/`tracing` features.

Cost of switching to `0.34` later, all of it inside `backend/rumqttc_next/`:
`publish_bytes_with_properties(..)` → `publish(topic, payload, PublishOptions)`;
`Filter` → `SubscribeFilter`/`SubscribeFilterInput`; the `ClientError` match arms
plus a wildcard for `#[non_exhaustive]`; the version in
`[workspace.dependencies]`. Roughly 50-80 lines, no trait change. **If that
switch ever needs a RUST edit outside `backend/rumqttc_next/`, that is a finding
about the trait, and it gets recorded here rather than quietly patched.** Carve-out,
added after review pointed out the rule would fire spuriously: the version pin in
`[workspace.dependencies]` and the prose that quotes it are part of every bump by
construction and are not findings. The line-count estimate is unverifiable until
the port is done; treat it as an order of magnitude.

**~~Pre-empted behavioural drift: `TopicAliasPolicy` defaults to `Monotonic`
(automatic client-side topic aliasing ON) in `0.33.3` … the lowering sets the
policy EXPLICITLY.~~ WRONG on both halves — see the topic-alias bullet at the end
of this section.** The live switch is `auto_topic_aliases`, already `false` in
`0.33.3`, and the lowering deliberately does NOT pin the policy. Kept struck
rather than deleted because it is the kind of claim that gets re-derived.

**Divergence 2 — G is preceded by a pure refactor (commit G1).** `backend/rumqttc/`
writes its conversions as **inherent methods on neutral facade types**:
`ConnectionOptions::to_backend_v4/v5` (+ four private helpers),
`BackendEvent::from_v4/from_v5`, `ConnectReasonCode::from_v4/from_v5`,
`ClientOperationError::from_backend{,_v5}`,
`ConnectionEstablishmentError::from_backend{,_v5}`,
`MqttClientError::from_backend{,_v5}_client_error`,
`DisconnectReasonCode::from_v5`, `SubReasonCode::from_v4/from_v5`,
`Mqtt5Meta::from_v5_properties`. A sibling backend defining the same set is
**E0592, duplicate definitions** — the types are crate-local, so the two impls
collide even though the modules are `cfg`'d apart. In the both-backends
configuration that would bury F's guiding `compile_error!` under a cascade of
E0592s, which is exactly what F exists to prevent.

Rejected alternative: gating the fork module on `all(feature =
"backend-rumqttc-next", not(feature = "backend-rumqttc"))` so only one module
ever compiles. It works and is one line, but it encodes a silent priority order
between backends and scales as `not(...)` for every earlier backend.

**Decision: the conversions become module-scoped free functions** in each backend
module. Every call site is already inside `backend/rumqttc/` — verified by grep —
with one exception: `client/connection_options.rs:458`
(`from_url_protocol_param`) asserts `opts.to_backend_v5().is_ok()` from the
neutral module. It is re-pointed at `ActiveBackend::connect(&opts, 10)`, which
keeps the coverage ("a URL with `protocol=5` produces options the backend
accepts") and makes it backend-parametric — commit H's theme, arriving early
because G forces it.

This also removes a layering smell commit B introduced: a backend module should
not be hanging inherent methods off the neutral facade types.

**What implementing G actually turned up**, recorded as it happened:

- **Both fork crates declare `[lib] name = "rumqttc"`.** Cargo derives the extern
  name from the dependency's lib name unless the manifest renames it, so keying
  them on their package names gives TWO dependencies the single extern name
  `rumqttc` — which upstream's optional dependency already occupies. The eval
  branch hid this by renaming the fork *onto* the `rumqttc` name. Both are now
  renamed in `[workspace.dependencies]` (`rumqttc_v4_next = { package =
  "rumqttc-v4-next", … }`), which is also the only way all three backend crates
  can coexist in one manifest. Any consumer of both fork crates hits this.
- **Commit H is absorbed into G, not deferred.** The five `BackendClient`
  construction sites in `subscription_manager.rs` name `rumqttc` directly, so
  core's *test* build does not compile under the fork at all — the fork backend
  cannot be tested until they are parametric. They now go through a single
  `backend_pair(ProtocolVersion) -> (ActiveClient, ActiveEvents)` helper built on
  `ActiveBackend::connect`, and the two helpers whose RETURN TYPE was
  `rumqttc::EventLoop` / `rumqttc::v5::EventLoop` return `ActiveEvents`. That was
  the signature-level leak the §5 gate is about, and it is now closed. H is
  therefore done; commit I inherits its "what the extraction proved" note.
- **`TlsConfiguration::default()` does not exist in the configuration our full
  feature set builds.** The fork gates one `Default` impl on `all(rustls,
  not(native))` and the other on `all(native, not(rustls))`, deliberately
  refusing to pick a stack when both are on. Upstream gates its single impl on
  rustls alone, so the upstream sibling has no equivalent hazard and its
  `default()` call is correct. The fork calls `default_rustls()` explicitly,
  which is also what this crate documents (`Transport::Tls` maps to rustls only;
  native TLS is reachable through `backend_tweak`).
- **`ClientError::Request(_)` is lossy — but NOT as a fork divergence.** An
  invalid topic and "the event loop is gone" arrive as the same variant, and
  `ClientOperationError` has only `RequestChannelClosed` / `RequestChannelFull`
  to say, so an invalid topic is reported as a closed channel. The first version
  of this bullet blamed the fork; **review refuted it** — upstream rumqttc 0.25.1
  does exactly the same (`client.rs:84-86`, `:154-156`). So this is a facade-wide
  gap, live on the DEFAULT backend today, and the fix belongs to the facade
  rather than to the fork module. NOT fixed in G: a new variant is public API and
  both backends must agree on its meaning. Carried to commit I. (`0.34` splits it
  out as `InvalidRequest`, so the later bump makes the fork half easy.)
- **~~The fork dropped `MqttOptions::credentials()`, so the "did the mapping
  apply" assertion has no equivalent.~~ REFUTED by review.** The getter is gone,
  but both fork crates expose `auth() -> &ConnectAuth` (v4 `lib.rs:791`, v5
  `lib.rs:1080`), so the assertion is writable and is now written — swapping
  username and password in the lowering fails a test. The missing coverage was
  mine, not the fork's. What was correctly raised in
  `thehouseisonfire/rumqtt#10` is the ergonomics of losing the getter; that is a
  wish, not a blocker.
- **`UnsupportedReason` gained `NotExposedByFacade`.** Reporting the fork's ack
  axes as `NotImplementedByBackend` would have been false — the fork implements
  both — and would have erased the one difference the two-backend step was built
  to surface. Both variants map onto the same public `CapabilityError`; the
  distinction is for this crate's own reasoning. Consequence: every build leaves
  one variant unconstructed, hence `#[allow(dead_code)]` on the enum.
- **Backend selection is ONE binding, and the tie-break sits at the MODULE
  declaration.** Both factories are named `protocol::Factory` and
  `backend/mod.rs` resolves `use self::<backend> as active;` once, so the three
  type aliases and the two re-exports carry no `cfg` at all.

  The first version gated only the `use`, on the E0252 argument. Review found
  that insufficient: with both backends on, `ConnectionOptions`' tweak callback
  is typed against `crate::backend::unstable::BackendOptions` — i.e. against
  whichever backend `active` won — so the OTHER backend's options lowering fails
  with **E0308**, giving 4 error lines instead of 2. Verified: the both-backends
  build with `unstable-backend-api` printed the guiding error plus two E0308s.
  CI missed it because that step did not enable `unstable-backend-api`, which is
  in `FULL_FEATURES`. Now the `not(feature = "backend-rumqttc")` gates the MODULE
  itself, so in the already-rejected configuration only one backend compiles and
  no cross-backend collision can arise at all; the CI step enables
  `unstable-backend-api` so the assertion has teeth.

  It is a tie-break, not a priority order — it is unreachable in any valid build.

- **The trait SIGNATURES did not move; their vocabulary gained a variant.** The
  stronger phrasing "the seam did not move" is not quite honest, as review
  pointed out: `api.rs` and `event.rs` are byte-identical across G, but
  `static_capabilities() -> Capabilities` means `UnsupportedReason` is part of
  the seam's return vocabulary, and it gained `NotExposedByFacade` because of the
  fork. Additive, and the right call — but a change.
- **The topic-alias worry was mis-stated in this section's first draft.** The
  knob that matters is `auto_topic_aliases`, which is already `false` by default
  in `0.33.3`; `TopicAliasPolicy` is inert while it is off, so its `0.34` default
  change is not a behaviour drift. The lowering therefore sets
  `set_auto_topic_aliases(false)` explicitly and deliberately does NOT pin the
  policy — pinning it is what would break on the version bump. Upstream has no
  automatic topic aliasing at all, so leaving it on would have made the two
  backends rewrite topics differently behind one facade.
- **THE FUNCTIONAL BUG THIS STEP EXISTED TO FIND: WebSocket lives in the
  BROKER on the fork, not in the transport.** Upstream keeps one `broker_addr`
  string and reads the ws URL straight out of it
  (`rumqttc-0.25.1/src/eventloop.rs:387-392`), so the neutral triple
  `host` + `port` + `transport` is faithful to it. The fork moved the target:
  `network_connect` resolves ws/wss through `options.broker().websocket_url()`
  and returns `ConnectionError::BrokerTransportMismatch` when that is `None`,
  while `From<(S, u16)> for Broker` always yields `Broker::tcp`. G's first
  version built the broker from `(host, port)` unconditionally, so a
  `Transport::Ws` connection did not fail at construction — it failed on EVERY
  `poll()`, forever, flattened into a generic `Network` error, with the client
  reconnect-looping. Found by code review, not by any test, because **no unit
  test opens a socket**.

  Fixed by deciding both halves together: `BrokerPlan` alongside `TransportPlan`,
  lowered per protocol. Also normalizes `wss://` to `ws://`, because
  `Broker::websocket` rejects a `wss://` URL outright
  (`OptionError::WssRequiresExplicitTransport` — it wants the scheme to say `ws`
  and the TLS to be stated by `Transport::Wss`) whereas upstream `split_url`s
  either. Without that normalization one `host` string could not serve both
  backends. Three unit tests now assert the broker kind, which is the only
  defence available below the integration line.

  **This is a trait-level finding, not just a bug:** the neutral
  `(host, port, transport)` shape does not survive this backend. It is the first
  concrete evidence that `ConnectionOptions`' connection target wants to be one
  value rather than three fields — worth carrying into §5 step 2 rather than
  patching and forgetting.

- **Pre-existing and NOT introduced here:** `ConnectionOptions::from_url` stores
  `url.host_str()`, stripping the scheme, so `from_url("ws://h:8000?client_id=c")`
  cannot produce a working WebSocket configuration on EITHER backend. Its own
  issue; named here so it is not rediscovered as fork fallout.

- **`--workspace` CAN reach the fork, contrary to the comment G first shipped
  in `ci.yml`.** `cargo check --workspace --no-default-features --features
  backend-rumqttc-next` builds, with no upstream `rumqttc` in the tree —
  refuted by review, confirmed by me. `--no-default-features` applies to the
  whole selection and `--features` binds to the workspace ROOT package, which
  forwards to core. The per-package fork steps stay, for a different and real
  reason: `--workspace` drags the engine and macros into a build that has nothing
  to do with the backend, and per-package is what lets the 1.85.1 leg skip the
  fork cleanly. **Third time in this track I asserted a plausible mechanism
  without running the command. Run the command.**

- **The guard grew `--exclusive` and `--skip-docs-rs`.** `--exclusive` asserts a
  mutually exclusive feature stays out of the set under test, out of its MSRV
  subset, and (only on the run that owns the documented configuration) out of the
  docs.rs list. Cargo features are additive, so "not this one" cannot be said in
  a manifest; the only defence is that no list we hand to cargo or to docs.rs
  ever names it. `--skip-docs-rs` lets the fork set keep checks 1, 2 and 6 while
  dropping the comparison against a configuration it deliberately is not.
- **The known root-examples `required-features` gap did not bite.** It is real,
  but the fork set includes `macros`/`bincode`/`json`, so
  `cargo clippy -p mqtt-typed-client --all-targets --no-default-features
  --features "$FORK_FEATURES"` is clean. Still worth its own commit; still not
  G's.
- **`cargo audit` was left alone.** The four ignored RUSTSEC advisories concern
  rustls-webpki 0.102.8, pulled via upstream rumqttc, which is what the audit job
  builds (defaults). The fork resolves them but is not in that graph, so the
  ignore list needs no backend conditioning yet.

**H. `test(core): backend-parametric test helpers`** — DONE INSIDE G.
The five `BackendClient` construction sites in `subscription_manager.rs` route
through the active backend, **including the two helpers whose return type was
`rumqttc::EventLoop` / `rumqttc::v5::EventLoop`**, which is the signature-level
leak the §5 gate is about. Not deferrable: core's test build does not compile
under the fork until they are parametric, so the fork could not be tested at all.
See §3-G.

**I. `docs: CHANGELOG + record what the two-backend extraction proved`** — DONE
2026-07-26, and it closes §5 step 1.
CHANGELOG gains the `backend-rumqttc-next` entry (experimental, opt-in, MSRV
1.89, no new capability today); README gains an "MQTT backend" table, since the
feature is user-facing and README had no backend section at all. The findings
land in the design doc as **§11**, not here, because they outlive this plan:
the connection target wants to be one value rather than `host`+`port`+`transport`
(the WebSocket/`Broker` break); the lattice gained `NotExposedByFacade` and that
is what makes the gap legible; both ack axes and event-loop ownership stay
unexercised BY CONSTRUCTION — our own `publish_raw -> ()` and ack-tokenless
`BackendEvent::Message` block the first, and two poll-loop backends cannot test
the second; `ClientError::Request` conflation is facade-wide and live on the
DEFAULT backend; and a backend can be wrong below the integration line in a way
no unit test sees. §10's pre-release caveat is marked resolved by the 0.33.3
pin.

---

## 4. What would make this plan wrong

- ~~The rustls major diverges~~ — checked, it does not (§0.3).
- ~~The fork's MSRV exceeds 1.85.1~~ — checked, it does (1.89), and §2.8 states
  how we live with it rather than treating it as a blocker.
- ~~Commit E's matrix explodes.~~ Overstated. "2 backends × 8 serializers × 5
  transports" is the size of the full product, not of the matrix we need: the
  set that reproduces today's coverage is "everything except the other backend"
  — two invocations plus the MSRV subset. Enabling all transports at once is
  what `--all-features` already does. The revision-2 fallback suggestion of a
  `cfg` env var instead of features is **withdrawn**: it cannot be expressed in
  a published crate's dependency graph and would make `dep:rumqttc-v5-next`
  unselectable. The real risk of E is constraint 1 in §3 (silently skipped
  `required-features` targets).
- **`cargo audit` interaction, and it cuts the other way.** `.cargo/audit.toml`
  ignores four advisories that exist *because of* upstream rumqttc's
  rustls-webpki 0.102.8; the fork pulls 0.103.12 and resolves them (§0.6). The
  live question is not "does an alpha dep trip audit" — audit does not check for
  pre-release suffixes — but whether the ignore list needs to become
  backend-conditional. `deny.toml:149` has `multiple-versions = "warn"`, so
  duplicate rumqttc families are not fatal.
- **Integration coverage is thinner than "the full suite" implies.** Of the nine
  files in `tests/`, CI runs **two** (`ci.yml:117-118`); the other seven —
  including all the RPC, `$share` and subscribe-options suites — compile but
  never execute there. So the §5 "full suite under each backend" gate is a
  **local** gate with no CI equivalent. Worth saying out loud rather than
  discovering after G.

## 5. Verification gates

- **Through D′:** check / test / clippy `--workspace --all-targets
  --all-features -D warnings` / `+nightly fmt --check`.
- **From E:** the same, but over the explicit feature matrix instead of
  `--all-features`, plus the §3-E constraint-1 assertion that every set covers
  all `required-features` targets. There is still only one backend at E, so the
  negative cases do not yet exist.
- **From F:** add one build per backend, plus the no-backend and both-backend
  negative cases — these first become expressible at F, when the features and
  the `compile_error!`s exist.
- **After G:** full suite against the local dev broker under **each** backend
  separately, plus `cargo run --example 004_hello_world_tls` under each.
- **After H (folded into G):** no test OUTSIDE a backend module constructs a
  backend-crate type — every such test goes through `ActiveBackend`. (Revision 1
  said "no rumqttc type", which is unachievable: each backend module's own tests
  must construct that backend's types.) Verified: `core/src/routing/` and
  `core/src/client/` name no backend crate.
