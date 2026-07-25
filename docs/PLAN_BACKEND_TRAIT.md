# PLAN: extract the backend trait (§5 step 1)

Working plan for `DESIGN_BACKEND_ABSTRACTION.md` §5 step 1: extract
`MqttBackend` / `MqttEventSource` / `MqttBackendFactory` with **two** impls from
the start (`backend-rumqttc` upstream, `backend-rumqttc-next` fork), plus the
tier-1/tier-2 capability machinery of §4b.

Status: **revision 2** — folded an adversarial critique (2026-07-25). Every
finding below was re-verified against the tree before being adopted; §0.5
records the ones that changed the plan's shape.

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
| `routing/subscription_manager.rs` | 6 | **tests only**; 3 `AsyncClient::new` (`:954,:983,:1054`) | → test helper behind the active backend |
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

Numeric corrections to revision 1, all confirmed against source: three
`AsyncClient::new` in `subscription_manager` (not six — six was the *mention*
count); `is_v5` is 2 definitions + 4 calls (not "four call sites"); the docs.rs
block is `core/Cargo.toml:15-16` (not `:18`).

**The load-bearing conclusion: the trait extraction is the easy half. The
feature/dependency/TLS layer is the hard half, and revision 1 had it as a
footnote.**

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

Mitigation: duplicate the normalizer tests too (`protocol.rs:600-733`), so a
divergence is caught rather than assumed absent.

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

**Scope check:** only `publish_properties`, `subscribe_options` and
`shared_subscriptions` have consumers in this step (the `is_v5` replacements).
The two ack axes are carried as declared-but-unconsumed data — justified
because they are the reason the lattice exists and the fork/upstream difference
in them is what commit F is meant to exercise.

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
the design doc §2 has them. Before commit C, confirm there is a test pinning
reason-code recovery through `into_establishment_error`; if there is not, write
one first — it is the regression this commit is most likely to cause.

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
derives both". `BackendClient` is held as a field in `publisher.rs:17`,
`connection.rs:16`, `subscription_manager.rs:196`, `async_client.rs:32`. The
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

**E. `build: explicit feature matrix replacing --all-features`**
**Must precede any mutual exclusion.** Transport features become `rumqttc?/…`;
the engine feature moves onto `backend-rumqttc`; root crate gains
`default-features = false` + backend passthrough; docs.rs lists replace
`all-features = true` (`core/Cargo.toml:15-16`, root `Cargo.toml:53`); CI's 8
`--all-features` sites (`ci.yml:49,52,62,63,117,137,201,202`) become an explicit
matrix. **No backend feature exists yet** — this commit is green under today's
single backend, which is what keeps bisect intact.

**F. `feat(core): backend feature selection + compile_error mutual exclusion`**
`backend-rumqttc` in default (**invariant:** it must be, or `macros/` fails to
build — `macros/Cargo.toml:21` takes core with default features),
`type ActiveBackend`, both `compile_error!`s. Verify: no-backend and
both-backends builds produce the guiding error, not a wall of type errors.

**G. `feat(core): backend-rumqttc-next impl`**
The fork behind its own feature: options lowering with `TransportPlan`, QoS free
functions, cfg-branched `unstable-backend-api`, duplicated normalizer tests, its
own `Capabilities`. Verify: full suite green under the fork feature against the
dev broker, TLS example included.

**H. `test(core): backend-parametric test helpers`**
The three `AsyncClient::new` sites in `subscription_manager.rs` route through
the active backend.

**I. `docs: CHANGELOG + record what the two-backend extraction proved`**
What the lattice caught; what stayed unexercised (event-loop ownership — the
accepted debt).

---

## 4. What would make this plan wrong

- ~~The rustls major diverges~~ — checked, it does not (§0.3).
- ~~The fork's MSRV exceeds 1.85.1~~ — checked, it does (1.89), and §2.8 states
  how we live with it rather than treating it as a blocker.
- **Commit E's matrix explodes.** Replacing `--all-features` with an explicit
  matrix across 2 backends × 8 serializers × 5 transports is combinatorially
  hostile; if the matrix cannot be kept small the CI cost may force a different
  selection mechanism (e.g. a `cfg` env var rather than features).
- **`cargo audit` on a pre-release dependency** (`ci.yml:156-160`). `deny.toml:149`
  has `multiple-versions = "warn"`, so duplicate rumqttc families are not fatal,
  but an alpha dep may trip audit.

## 5. Verification gates

- **Through D:** check / test / clippy `--workspace --all-targets --all-features
  -D warnings` / `+nightly fmt --check`.
- **From E:** the same, but over the explicit feature matrix instead of
  `--all-features` — including one build per backend and the no-backend and
  both-backend negative cases.
- **After G:** full suite against the local dev broker under **each** backend
  separately, plus `cargo run --example 004_hello_world_tls` under each.
- **After H:** no test constructs a backend-crate type directly — every test
  goes through the active backend. (Revision 1 said "no rumqttc type", which is
  unachievable once fork tests construct fork types.)
