# PLAN: extract the backend trait (§5 step 1)

Working plan for `DESIGN_BACKEND_ABSTRACTION.md` §5 step 1: extract
`MqttBackend` / `MqttEventSource` / `MqttBackendFactory` with **two** impls from
the start (`backend-rumqttc` upstream, `backend-rumqttc-next` fork), plus the
tier-1/tier-2 capability machinery of §4b.

Status: DRAFT — not yet critiqued.

---

## 0. Findings that change the design doc

Verified against the tree at `f75d79a` before writing this plan.

### 0.1 §5 step 0 is ALREADY DONE — the doc is stale

§1 lines 62-65 list the internal wire types as the "worst" rumqttc leak:

> **Worst:** `publish_options.rs:16` `PublishPropsWire.v5 = rumqttc::v5::…PublishProperties`.
> `subscribe_options.rs:36` `build_v5_filter -> rumqttc::v5::…Filter`; `RetainHandling::to_rumqttc`.

Neither holds today. `publish_options.rs` and `subscribe_options.rs` contain
**zero** `rumqttc` references. The neutral types (`PublishPropsNeutral`,
`SubscribeOptions`, `RetainHandling`) are already rumqttc-free, and both wire
builders (`build_v5_filter`, `build_publish_properties`) live **inside**
`protocol.rs` — i.e. already on the backend side of the facade.

**Consequence:** step 0 is not a prerequisite to schedule; it is a doc
correction to fold. The extraction starts from a cleaner base than §5 assumes.

### 0.2 The exhaustive leak surface (measured, not estimated)

`grep -rc rumqttc core/src` — every file, with what it becomes:

| File | refs | Nature | Destination |
|---|---|---|---|
| `client/protocol.rs` | 38 | the facade itself | → `backend/rumqttc/` impl |
| `client/connection_options.rs` | 41 | `to_backend_v4/v5`, rustls type, escape hatch | → split: neutral options stay, conversion moves |
| `client/error.rs` | 17 | `from_v4`/`from_v5`/`from_backend*` | → `From` impls in the backend module |
| `routing/grant.rs` | 6 | `SubReasonCode::from_v4/from_v5` | → backend module |
| `routing/subscription_manager.rs` | 6 | **tests only** (lines 942+) | → test helper behind the active backend |
| `client/async_client.rs` | 4 | construction choke point `:101-114` | → `MqttBackendFactory::connect` |
| `connection_state.rs` | 3 | `DisconnectReasonCode::from_v5` | → backend module |
| `message_meta.rs` | 2 | `Mqtt5Meta::from_v5_properties` | → backend module |
| `lib.rs` | 2 | `pub use rumqttc::tokio_rustls::rustls` **(PUBLIC)** | → see 0.3 |
| `client.rs` | 1 | doc comment | trivial |

Plus, outside `core/`: `mqtt-topic-engine/src/qos.rs` — `to_rumqttc`,
`to_rumqttc_v5`, `From<rumqttc::QoS>`, `From<rumqttc::v5::…QoS>` behind the
crate's own `rumqttc` feature. **This is a separately published crate** (0.2.0
on crates.io), so touching it is a separate release cycle.

### 0.3 Two public leaks, and they are asymmetric

- `lib.rs:204` `pub use rumqttc::tokio_rustls::rustls;` — a **re-export of
  `rustls` itself**, not of a rumqttc type. Any backend that uses rustls can
  serve it. Not inherently backend-coupled; the path is.
- `connection_options.rs:105` `RustlsClientConfig(Arc<rumqttc::…rustls::ClientConfig>)`
  — same story: the payload is `rustls::ClientConfig`, reached through rumqttc's
  re-export chain.
- `connection_options.rs:652` `pub use rumqttc;` inside the
  `unstable-backend-api` module — **semver-exempt by declaration**, so it may
  change shape per backend without a break.

So the "public breaking leak" is smaller than §1 implies: it is a *path*
problem (`rumqttc::tokio_rustls::rustls` vs a direct `rustls` dep), not a type
problem. Handling: **out of scope for this step** — see §4.

### 0.4 `is_v5` has exactly four call sites

`protocol.rs:149` (definition), `async_client.rs:584` (forwarder),
`async_client.rs:416` (subscribe-options gate), `rpc/caller.rs:101`,
`rpc/responder.rs:110`. §4b rule 1 requires `Capabilities` to **replace** this,
not sit beside it. Four sites is small enough to do in one commit.

---

## 1. Scope

### In scope

1. The three traits (`MqttBackend`, `MqttEventSource`, `MqttBackendFactory`),
   with `BackendEvent` kept as-is (already neutral).
2. `backend-rumqttc` impl — behaviour-identical to today's `protocol.rs`.
3. `backend-rumqttc-next` impl — the fork.
4. Mutually-exclusive feature selection + `compile_error!` + `type ActiveBackend`.
5. Tier-1 `static_capabilities()` and tier-2 `narrow_for(&ConnectionOptions)`,
   replacing `is_v5()`.
6. `CapabilityError` extended with the precondition-naming variants (§4b rule 3).
7. docs.rs feature lists fixed (`all-features` breaks under mutual exclusion).

### Explicitly out of scope

- **Deferred ack / outbound-ack correlation consumer halves.** The capability
  machinery is built; no ack API is exposed. §4/§5a stay unimplemented.
- **The public `rustls` re-export path** (0.3). Changing it is breaking and
  belongs to a release-gated decision, not to a no-behaviour-change extraction.
- **Tier 3 (CONNACK-negotiated narrowing).** §4b defers it deliberately.
- **`mqtt-topic-engine` release.** See §3.4 for how the fork gets its QoS
  conversion without touching the published crate.
- **mqtt5 backend.** That is §5 step 2-3.
- **Reconnect-as-backend-policy.** The §5 standing condition says do not
  *freeze* the seam around this pair; it does not say build the policy now. We
  satisfy it by keeping `MqttEventSource` minimal (see §2.3), not by
  implementing a policy with no second consumer to validate it.

---

## 2. Design decisions to settle before coding

These are the load-bearing ones. Each has a recommendation; the critic should
attack them.

### 2.1 The fork is a *different crate shape* from upstream

Upstream `rumqttc` ships v4 and v5 in one crate (`rumqttc::AsyncClient` and
`rumqttc::v5::AsyncClient`). The fork splits them: `rumqttc-v4-next`,
`rumqttc-v5-next`, and a `rumqttc-next` facade that is `pub use rumqttc_v5::*`.

So the fork backend cannot be a one-line crate-alias of the upstream impl: to
keep the v4/v5 runtime enum it must depend on **two** fork crates.

**Recommendation:** two sibling modules, `backend/rumqttc/` and
`backend/rumqttc_next/`, that are *allowed* to duplicate. Do NOT try to unify
them behind a macro or a shared generic in this step. The premise of the whole
exercise is that the two backends differ; unifying them now would bake in an
assumption we are trying to test. If, after both compile, the duplication turns
out to be near-total, extract the commonality **then**, with evidence.

Risk accepted: ~600 lines of near-duplicate normalizer code. Mitigation: the
`BackendEvent` normalizers are already unit-tested (`protocol.rs:600-733`);
duplicate the tests too, so a divergence is caught rather than assumed absent.

### 2.2 `Capabilities` shape

§4b fixes the entry points but not the payload. Per rule 2, a flat
`supports_deferred_ack: bool` cannot express "bounded on v5, unbounded on v4".

**Recommendation:**

```rust
pub(crate) struct Capabilities {
    outbound_ack_correlation: Support,
    deferred_inbound_ack: Support,
    mqtt5_properties: Support,      // subsumes today's is_v5()
    shared_subscriptions: Support,
}

enum Support {
    Unsupported { reason: UnsupportedReason },
    Supported,
    /// Present but with a weaker guarantee — e.g. deferred ack on v4, which
    /// works but has no bounded inbound window (§4 footnote ‡).
    Degraded { caveat: &'static str },
}
```

`Degraded` is the axis §4b rule 2 demands and a bool cannot carry. Consumers
that need the strong guarantee treat it as unsupported; consumers that only
need the mechanism accept it and log the caveat.

**Open:** whether `Degraded` should be a hard error at tier 2 rather than a
value. Argument for erroring: §5a correction #2 says the local backstop cap is
*mandatory* on v4, so an unbounded-window deferred ack is not a thing we ever
want to hand out. Argument against: this step exposes no ack API, so nothing
consumes it yet, and freezing the policy now is speculative. **Leaning:** keep
it a value now, decide the policy when the consumer half is built. Flagging for
the critic.

### 2.3 `MqttEventSource` must stay minimal

The §5 standing condition. Concretely: `poll(&mut self) -> Result<BackendEvent,
Self::Error>` and nothing else. No `reconnect()`, no `backoff()`, no
`is_connected()` — every one of those would encode "the library drives the
loop", which is exactly what mqtt5 will contradict.

Reconnect logic stays where it is today (`async_client.rs::run`), untouched.
When mqtt5 arrives it will need a second shape; that is step 2's problem and
step 2 is where the evidence will exist.

### 2.4 Error type strategy

Today: `MqttClientError::from_backend_client_error` / `_v5_client_error` and
`ConnectionEstablishmentError::from_backend` / `_v5` — four constructors keyed
on concrete rumqttc types (`error.rs:177,184,280,295,365,370`).

The trait declares `type Error`. Two options:

- **(a)** Each backend converts to the existing neutral errors internally; the
  trait's `Error` is `MqttClientError`. Simplest; no generic error threading.
- **(b)** Associated error type with `Into<MqttClientError>` bounds threaded
  through every call site.

**Recommendation: (a).** The whole client already funnels into
`MqttClientError`; (b) buys nothing while touching every caller. Keep the
associated type in the *trait signature* (§2 of the design doc has it) but bound
it `Into<MqttClientError>` and convert at the facade edge, so a future backend
with a richer error is not locked out.

**Note:** this contradicts the design doc's §2 sketch, which has
`MqttBackendFactory::connect` returning `MqttClientError` directly while the
other methods return `Self::Error`. That inconsistency needs resolving one way
or the other.

### 2.5 QoS conversion for the fork

`QoS::to_rumqttc()` / `to_rumqttc_v5()` live in the **published**
`mqtt-topic-engine` behind its `rumqttc` feature. The fork reportedly unified
its two `QoS` enums (open question on `thehouseisonfire/rumqtt#10`).

**Recommendation:** do NOT add a `rumqttc-next` feature to the engine in this
step. Put the fork's QoS mapping in `core/src/backend/rumqttc_next/qos.rs` as
plain free functions over the engine's neutral `QoS`. Zero engine release, zero
coupling of a standalone crate to an experimental fork. If the fork backend ever
graduates to default, revisit.

---

## 3. Commit sequence

Each is independently green (`cargo check --workspace` + `clippy --workspace
--all-targets --all-features -D warnings` + `+nightly fmt --check` + `cargo
test`), and each is a separate commit.

**A. `docs(backend): correct §1/§5 — step 0 already complete`**
Fold finding 0.1 and the measured table 0.2 into the design doc. No code.

**B. `refactor(core): move rumqttc conversions behind a backend module`**
Create `core/src/backend/mod.rs` + `core/src/backend/rumqttc/`. Move
`from_v4`/`from_v5`/`from_backend*` (error.rs), `SubReasonCode::from_*`
(grant.rs), `DisconnectReasonCode::from_v5` (connection_state.rs),
`Mqtt5Meta::from_v5_properties` (message_meta.rs), `to_backend_v4/v5`
(connection_options.rs) into it. **No trait yet** — pure relocation, so the
diff is reviewable as a move. Neutral types keep living in their current
modules.

**C. `feat(core): introduce MqttBackend/MqttEventSource/MqttBackendFactory`**
Define the traits. Implement them for the relocated rumqttc code. `protocol.rs`
becomes a thin re-export or disappears. `async_client.rs:101-114` becomes a
`MqttBackendFactory::connect` call. Single backend still; no features yet.
Behaviour identical — the existing suite is the regression gate.

**D. `feat(core): Capabilities lattice replacing is_v5`**
Tier 1 + tier 2, the four `is_v5` sites, the extended `CapabilityError`. Tests:
each tier-2 rejection produces the *named* precondition error.

**E. `feat(core): backend feature selection + compile_error mutual exclusion`**
`backend-rumqttc` in default, `type ActiveBackend`, both `compile_error!`s,
docs.rs feature lists in `core/Cargo.toml:18` and root `Cargo.toml:53`.
Verify: build with no backend feature → the guiding error, not 200 type errors.

**F. `feat(core): backend-rumqttc-next impl`**
The fork behind its own feature. Includes the duplicated normalizer tests
(§2.1) and the fork's own `Capabilities` (which differ — this is the point).
Verify: `cargo check --no-default-features --features backend-rumqttc-next,...`
green, and the full suite green under it against the dev broker.

**G. `test(core): backend-parametric test helpers`**
`subscription_manager.rs:942+` constructs `rumqttc::AsyncClient` directly in six
places. Route them through the active backend so the suite runs under both.

**H. `docs(backend): record what the two-backend extraction proved`**
What the capability lattice actually caught; what stayed unexercised
(event-loop ownership — the accepted debt).

---

## 4. What would make this plan wrong

Stated up front so the critic has targets:

- **If B is not cleanly separable** — if moving the conversions requires
  changing them, the "pure relocation" commit is a lie and B/C should merge.
- **If the fork does not actually build in this workspace** under a feature
  rather than the `eval/` branch's wholesale swap. The port was proven by
  *replacing* rumqttc, not by *coexisting* with it. Two rumqttc-family crates in
  one build may collide on re-exported types (rustls! `lib.rs:204`) — and note
  they cannot collide via `ActiveBackend` because the features are mutually
  exclusive, but `cargo check --all-features` in CI would enable both. **This is
  the single largest unvalidated assumption in the plan.**
- **If `Degraded` turns out to need a policy now** rather than later (§2.2).
- **If `Into<MqttClientError>` on the associated error type is too weak** for a
  backend whose connect errors carry data ours cannot represent.

## 5. Verification gates

- Every commit: check / test / clippy `--workspace --all-targets
  --all-features -D warnings` / `+nightly fmt --check`.
- After E: explicit no-feature and both-features builds produce the intended
  `compile_error!`, verified by running them.
- After F: the full suite against the local dev broker under **each** backend
  feature separately.
- After G: no test constructs a rumqttc type directly.
