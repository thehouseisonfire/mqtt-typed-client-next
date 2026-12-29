# Plan — the connection target becomes one value (0.5.0)

> The client now uses rumqttc-next exclusively. Only the rumqttc-next
> implementation and tests in this plan still apply.

Status: **v3, two critique rounds folded in.** Opened 2026-07-27, straight after
`TlsConfig::Pem` landed (`b0d28a4`). v1 was reviewed before any code; the
objections that changed the design are recorded inline, because two of them
invert decisions v1 stated confidently.

Durable rationale is `DESIGN_BACKEND_ABSTRACTION.md` §11 point 1. This file is
the execution plan and moves to `docs/archive/` when the work lands.

## Why now

`host` + `port` + `transport` as three independent public fields did not survive
the second backend, and the third made it worse:

| backend | wants |
|---|---|
| `rumqttc` (upstream) | `MqttOptions::new(id, host, port)` + a separate `Transport` — a faithful match for today's triple |
| `rumqttc-*-next` (fork) | ONE `Broker` value; the WebSocket URL lives **in the broker**, not the transport, and the lowering decides both halves together |
| `mqtt5` | one `String`, `format!("{host}:{port}")` (`backend/mqtt5/options.rs:112`) |

Two of three want a single value. The triple also permits a state no backend can
honour — `Transport::Ws` with a bare host — which on the fork is
`BrokerTransportMismatch` on **every** `poll()`, forever, as a generic network
error.

And it closes a shipped defect rather than only tidying types: issue #12,
`from_url` cannot configure WebSocket. ROADMAP already commits to fixing it here
and says a point patch would harden the shape that is due to change.

## Shape

One opaque type absorbing all three fields:

```rust
pub struct ConnectionTarget { /* private */ }

impl ConnectionTarget {
    pub fn tcp(host: impl Into<String>, port: u16) -> Self;
    pub fn tls(host: impl Into<String>, port: u16, tls: TlsConfig) -> Self;
    pub fn websocket(host: impl Into<String>, port: u16, path: impl Into<String>) -> Self;
    pub fn websocket_tls(host: impl Into<String>, port: u16, path: impl Into<String>, tls: TlsConfig) -> Self;

    pub fn host(&self) -> Option<&str>;
    pub fn port(&self) -> Option<u16>;
}
```

The accessors return `Option` — corrected in round two. This plan already names
Unix sockets as the thing the type will grow (`Broker::unix`,
`rumqttc::Transport::Unix`), and a Unix target has neither host nor port.
Infallible `&str`/`u16` would force either a lie (`""` / `0`) or a breaking
signature change, in a type introduced precisely to avoid those — the same
lesson as `#[non_exhaustive]`-does-not-guard-fields, applied to return types.
For a WebSocket target they return the ws host and ws port, which is what a log
line or a health endpoint wants.

### The target stores PARTS; each backend renders its own scheme — REVERSED from v2

v2 said the constructor assembles `ws://host:port/path` once and `Transport::Wss`
states the TLS. **That would silently disable TLS on the default backend.**
Verified through the whole call chain:

- **Fork:** does TLS itself — `tls::tls_connect(&domain, port, &tls_config,
  tcp_stream)`, then plain `client_async` with the already-encrypted stream
  (`rumqttc-v5-next-0.33.3/src/eventloop.rs:1158-1161`). The scheme is
  irrelevant to TLS, which is exactly why `Broker::websocket` **rejects
  `wss://`**. It requires `ws://`.
- **Upstream:** delegates to `client_async_tls_with_connector(request,
  tcp_stream, Some(connector))` (`rumqttc-0.25.1/src/eventloop.rs:464-469`).
  That calls `uri_mode(request.uri())`
  (`async-tungstenite-0.29.1/src/tokio/rustls.rs:103`), which maps `ws` →
  `Mode::Plain` and `wss` → `Mode::Tls`
  (`tungstenite-0.26.2/src/client.rs:144-150`); `wrap_stream` on `Mode::Plain`
  returns `StreamSwitcher::Plain(..)` and **throws the connector away**
  (`rustls.rs:34-36`). It requires `wss://`.

The two backends want opposite schemes for the same request. So
`ConnectionTarget` stores `host`, `port`, `path` and `tls: Option<TlsConfig>`,
and **each lowering renders its own URL**. The normalization at
`rumqttc_next/options.rs:126-129` does not disappear — it inverts into a
per-backend render. The comment above it (`:123-125`, "Upstream `split_url`s
whatever it is given, so it accepts both") is true of host/port selection and
false of TLS; it gets corrected in the same commit.

### A shipped defect this uncovered — decide separately from the reshape

`connection_options.rs:300-313` tells users, in published 0.4 rustdoc, to "use
the `ws://` scheme even for `Wss` — the TLS is stated by the variant, not by the
scheme". On the **default** backend that yields an unencrypted WebSocket where
TLS was requested — no error, no warning. Status quo, verified:

| `host` contents, with `Transport::Wss` | fork | upstream (default) |
|---|---|---|
| `wss://…` | normalized to `ws://`, TLS applied by the fork | `uri_mode`→`Tls`, TLS applied |
| `ws://…` — **what our docs advise** | TLS applied by the fork | `Mode::Plain`, connector discarded, **cleartext** |

So the one spelling that works on both backends is the one the documentation
argues against. This is not created by the reshape and is not fixed by it: it is
wrong in a released version, and the reshape makes it unrepresentable only from
0.5 onward. **Open question for the maintainer — a 0.4.x doc patch, or wait for
0.5?** Recorded in ROADMAP under Known Defects either way.

### The WebSocket constructors take `(host, port, path_and_query)`, not a URL — REVERSED from v1

v1 proposed `websocket(url) -> Result<Self, UrlParseError>`, justified as making
the invalid state unconstructible. **It would not have.** Verified in the
backends' own source:

- The fork's `Broker::websocket` parses with `http::Uri` and **rejects `wss://`
  outright** (`WssRequiresExplicitTransport`,
  `rumqttc-v5-next-0.33.3/src/lib.rs:348-367`).
- Upstream never validates at all: `broker_addr` goes straight into `split_url`
  (`rumqttc-0.25.1/src/eventloop.rs:386-392`).

Taking the parts instead is infallible, uniform with `tcp`/`tls`, and kills
three problems at once:

1. **No scheme ambiguity for the caller.** The caller states host, port, path
   and whether it is TLS; which scheme goes on the wire is a per-backend
   rendering detail, and the section above shows why it has to be.
2. **No default-port trap** (see below).
3. **No credential or parameter leak** (see below).

> Cut from v2: the argument that our own parse "would have been a third
> validator agreeing with neither". A fallible constructor mirroring the
> strictest backend would have agreed with the fork exactly. The reversal stands
> on the reasons above, not on that one, and it should not be cited later as a
> precedent.

### Normalizations the constructor MUST perform

Infallible assembly is only safe with these, and v2 specified none:

- **Bracket an IPv6 host** that contains `:` and is not already bracketed.
  Without it `ws://::1:8083/mqtt` fails `http::Uri` parsing on both backends.
  **But say plainly that this does not make IPv6-over-WebSocket work:** both
  backends strip the brackets in `domain()` and then `format!("{domain}:{port}")`,
  producing `::1:8083`, which `to_socket_addrs` rejects. Bracketing buys a
  parseable URI, not a working connection. Upstream defect; candidate for
  `docs/EXTERNAL_ISSUES.md`.
- **Prepend `/`** to a path that lacks one, or `ws://h:8083mqtt` parses the port
  as `8083mqtt`.
- **Do NOT strip a query.** The whole string reaches the wire, and some brokers
  authenticate WebSocket connections with a query token — hence the parameter is
  `path_and_query`. Strip only a `#fragment`.

Inputs that stay garbage-in (documented, not defended against): a `host` that
already carries a scheme or port, an empty host, an unencoded path.

### The port trap this uncovers

Verified: for `Transport::Ws`/`Wss`, **`options.port` is never read**. The port
comes from the URL via `split_url`, which defaults to **80 for `ws://` and 443
for `wss://`** (`rumqttc-0.25.1/src/websockets.rs:67-73`, identical in the
fork). So `from_url`'s "rumqttc-compat" `port = 8000` for ws
(`connection_options.rs:463`) is **inert today** — a number nobody reads — and
becomes **load-bearing** the moment we assemble the URL ourselves.

Decision, **REVERSED from v2 after the second round**: `from_url` **derives 80
for `ws` and 443 for `wss`**, and the 8000 quirk is dropped.

v2 said an explicit port should be mandatory because "inventing 80 or 8000 would
match neither the dev broker nor anything else". That reason is checkable and
false: all three backends already derive exactly 80/443
(`rumqttc-0.25.1/src/websockets.rs:67-73`, the fork identically, and
`mqtt5-0.38.0/src/client/inner.rs:95,113`). Requiring a port would make our URL
grammar the only one of the four that rejects `wss://broker.example/mqtt` — the
common managed-broker shape. Deriving matches the backends, the URL convention
and user expectation; the docs still recommend an explicit port.

The 8000 default goes because it matched nothing and was never read. The test
asserting it (`connection_options.rs:652`) changes meaning and says why.

### The credential leak this avoids

Verified: the handshake sends the **whole** `broker_addr` string as the request
URI — `options.broker_addr.as_str().into_client_request()`
(`rumqttc-0.25.1/src/eventloop.rs:434`, `:455`); the fork passes `url.as_str()`
whole. Our URL grammar puts `client_id`, `keep_alive_secs`, `clean_session` and
`protocol` in the query, and credentials in the userinfo. A `from_url` that fed
its own URL through would put **the password in the broker's access log**.
Assembling from parts makes that structurally impossible: only host, port and
path ever reach the wire.

Open, decided at S4: what a missing path becomes. `url.path()` yields `"/"`,
which is not EMQX's `/mqtt`. Lean: pass through whatever is there, document that
most brokers want an explicit path, and do **not** invent `/mqtt`.

### Other shape decisions

1. **Opaque struct with constructors, NOT a public enum with struct variants.**
   Direct application of yesterday's lesson: `#[non_exhaustive]` guards variants
   and does nothing for their fields (`E0063` / `E0639`, both verified). This
   type will grow — SNI override, resolved `SocketAddr`, per-target timeout —
   and those arrive as `#[must_use] with_*`, mirroring `PemTls`, not as new
   constructors.
2. **TLS moves inside the target.** The fork proves transport and destination
   are one decision; keeping `TlsConfig` beside a target that already knows
   whether it is TLS is how the illegal combination returns.
3. **Accessors ship with the removal**, not after it. Without `host()`/`port()`
   the target is write-only and every downstream log line and health endpoint
   loses information it has today — that is a capability deletion, not a
   migration. It is also what makes S2 compile: private fields written by
   constructors and read by nothing trip `dead_code` under `-D warnings`.
4. **`ConnectionOptions::new` takes the target**, with a `::tcp(client_id, host,
   port)` alias for the common case. v1 kept `new(client_id, host, port)` and
   thereby had the primary constructor contradict the type's whole thesis while
   never saying how one reaches a non-TCP target. 36 in-tree call sites, all
   mechanical.

### Scope honesty

The type kills exactly one illegal state: Ws-paired-with-a-bare-host. It does
**not** make `tls(..)` unconstructible without a `tls-rustls*` feature, nor
`websocket(..)` without the `websocket` feature, nor either of them on the mqtt5
backend, which still rejects them at lowering. Those stay runtime configuration
errors, as designed by the capability lattice (§4b). Claiming more would invite
validation nobody wants.

## Remove vs deprecate — resolved, and neither of v1's two options won

v1 framed this as remove-the-fields vs deprecate-them and leaned remove. The
critique produced a third option that dominates both: **remove
`host`/`port`/`transport` in 0.5.0 and ship `host()` / `port()` / `target()`
accessors in the same change, undeprecated.**

- A deprecated `pub host: String` keeps the illegal state constructible for
  another release, which *is* the defect. v1's argument against deprecation was
  aimed at a field and is simply wrong about a method — `fn host()` duplicates
  no state.
- `transport` gets no accessor: its type is being deleted, and `Transport::Ws`
  has no meaning once the target owns the URL.
- Worth noting for the CHANGELOG: `ConnectionOptions` already has a private
  field (`last_will`), so no downstream code can write a struct literal today —
  which is also why adding the target field is not itself the breaking part.

## Progress

- **S1 LANDED** — this file, memory, TODO.
- **S2 LANDED** `3029a13` — `ConnectionTarget` with its four constructors,
  `Option` accessors and a query-redacting `Debug`. Nothing constructs one yet.
- **S3a LANDED** `b9f731e` — all three lowerings read the target through
  `ConnectionTargetView`. Gate green on all three backend configurations.
- **Next: S3b.**

Two things happened alongside, neither planned:

1. **The R1 report was adversarially checked and R2 was refuted** (`1cb7443`).
   `::1:8083` resolves fine — std splits at the last colon — so the
   IPv6-over-WebSocket claim was wrong, and it had already reached shipped
   rustdoc. Corrected. The lesson is worth carrying into S7: a chain of correct
   source reads is not a defect until the last link is *executed*.
2. **CI was red on `main` and it was not the released commit's fault**
   (`039c2cf`). `bde34ce` reworded the both-backends `compile_error!` when the
   third backend landed; the CI step still grepped the old opening words, and
   nothing had been pushed in between. Both negative-case steps now assert on
   the clause that carries the fix. **This is the second time this exact trap
   has cost a cycle** — see the 0.4.0 post-mortem. The local gate does not
   reproduce these two steps; S7 should run them by hand before the push.

## Stages (one commit each)

- **S1 — open the step.** This file + memory + TODO. Includes the two decisions
  promoted out of S4 because they are design forks, not implementation detail:
  the ws port rule and the path rule.
- **S2 — `ConnectionTarget`, its constructors and accessors.** `Clone`, a
  redacting `Debug`, and an extension of the existing secrecy test
  (`connection_options.rs:599-631`) so that `PemTls` does not slip behind a type
  the test never touches.
- **S3a — plumbing only, and the plan no longer claims more.** Add a
  `pub(crate)` **enum** view derived from the existing triple, keeping the
  WebSocket arm as a **string**, and route all three lowerings through it.
  Round two was right that v2 wanted three incompatible things at once: a
  parts-shaped view derived from the triple would have to *parse* `o.host`,
  which is fallible, and `Transport::Ws` + a bare host is representable today
  and currently fails late — so erroring in S3a would be a behaviour change in a
  stage advertised as having none. A parts view is also lossy: today
  `host = "ws://h:8083/mqtt?token=x"` reaches the wire verbatim, and no existing
  test would notice re-rendering, because both WebSocket tests use canonical
  URLs. So S3a is faithful plumbing; the parts conversion lands in S3b with the
  public change it belongs to.
  It must be an **enum**, not a struct with `Option` fields: the mqtt5 lowering
  relies on an exhaustive match to refuse unsupported transports, and its
  comment says why a silent downgrade to plaintext would be the worst possible
  answer.
- **S3b — the flip.** The field *becomes* the target; the triple and `Transport`
  go away; `new`/`from_url` construct targets; **every call site moves in this
  same commit** (see below) because clippy runs `--all-targets` and the tree is
  otherwise red. v1 split this into S3 and S5 and claimed both were green; they
  are not independently committable.
- **S4 — `from_url` produces WebSocket targets.** Implements the port and path
  rules from S1. Closes #12 pending S7.
- **S5 — `MqttClientConfig`, merged into S3b rather than following it.** It
  mirrors nothing (verified: it holds `pub connection: ConnectionOptions` and
  forwards), but after the flip its constructors offer no way to reach a TLS or
  WS target, because the `config.connection.transport = …` path is gone. Between
  a standalone S3b and S5 the tree would compile while the TLS example is
  unwritable — so they land together. Mirror the pair exactly:
  `MqttClientConfig::new(client_id, target)` + `::tcp(client_id, host, port)`,
  with `localhost` becoming `Self::tcp(client_id, "localhost", 1883)`. Two
  constructors named `new` one layer apart with opposite conventions is the
  incoherence to avoid.
- **S6 — docs.** CHANGELOG with a migration table that **supersedes a row 0.3
  already published** (`config.connection.transport = Transport::Tls(..)`),
  DESIGN §11.1 marked resolved, and every place documenting the WebSocket hazard
  removed — more than the four v2 listed: `Transport`'s type-level note, the
  `from_url` paragraph, the `host` field doc, the ROADMAP entry, **the two
  backend doc strings telling users to keep `Transport::Tcp` and go through
  `backend_tweak`** (`rumqttc/options.rs:241`, `rumqttc_next/options.rs:428`),
  and **three CHANGELOG rows, not one** (`:305`, `:310`, `:406`).
- **S7 — gate + review + fold + close**, then tick #12.

### Call sites that move in S3b

Verified, and wider than v1's list — it omitted the facade crate and the
prelude:

- `core/src/client.rs:37`, `core/src/lib.rs:155`, `core/src/lib.rs:249`
  (prelude), and **`src/lib.rs:41`** — the facade re-export
- `core/src/client/connection_options.rs:308-313` — a `no_run` doctest, which
  still compiles
- unit tests in `connection_options.rs` and in all three backend `options.rs`
  that read or write the fields
- **`core/src/backend/capabilities.rs:257`** and
  **`core/src/routing/subscription_manager.rs:976`** — both call
  `ConnectionOptions::new` and are in neither of the groups above; missed by
  both earlier drafts of this list
- `examples/004_hello_world_tls.rs:63-70` — **not mechanical.** It is the only
  in-tree demonstration of a non-TCP target and therefore the acceptance test
  for the merged S3b/S5
- `ConnectionOptions`' own `Debug` (`connection_options.rs:383-399`) prints all
  three fields

## Risks

- **CI does not build the mqtt5 backend at all.** Verified: `backend-mqtt5`
  appears in none of `FULL_FEATURES` / `MSRV_FEATURES` / `CORE_FEATURES` /
  `FORK_FEATURES` / `FORK_CORE_FEATURES`, and nowhere in CONTRIBUTING's
  reproduce-the-gate block. S3b edits the very file whose
  `format!("{host}:{port}")` motivates this plan, and nothing in the documented
  gate compiles it. **S1 adds a local mqtt5 leg to the checklist**; whether CI
  grows a third leg is a separate decision, taken at S7 rather than assumed
  here. v1's "all three backend configurations" was true of my local runs and
  false of CI.
- **The escape hatch can still recreate the bug — on the rumqttc backends only.**
  There the tweak receives `&mut MqttOptions` after the broker is baked in, so
  `set_transport(Transport::Ws)` over a TCP broker still mismatches at poll time.
  That is what `unstable-backend-api` exempts — noted, not fixed. On mqtt5 the
  target is not in the options at all (`lower()` returns
  `Lowered { address, options }`), so a tweak there cannot see or alter it, and
  never could.
- **Live WebSocket has never been exercised here** — the defect means nobody
  could have. S7's run is a first, not a regression check.
- **One-way door worth naming:** on the fork, `MqttOptions::broker()` is a
  read-only getter with no setter, so whatever `ConnectionTarget` cannot express
  is unreachable there by any route, escape hatch included. Unix sockets are the
  current example (`rumqttc::Transport::Unix`, `Broker::unix`); not a regression
  since the facade never exposed them, and the opaque struct keeps `unix(path)`
  addable as a minor.

## Not adopted from the critique

- **`UrlParseError` on constructors is a type smell** — moot: the constructors
  are now infallible. And with ws ports derived rather than mandatory, no
  `MissingPort` variant is needed either.
- **"`.host`/`.port` are read in four files, not three"** — the plan said "three
  files, all under `core/src/backend/`", which is exact. The fourth is
  `connection_options.rs` reading its own fields. Kept as written.
