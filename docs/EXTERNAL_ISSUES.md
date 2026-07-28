# External issues — register

Issues and PRs we have filed, or intend to file, in **other people's**
repositories. One place to answer three questions at a glance: what is
outstanding, when does it get sent, and what of ours it blocks.

Internal-only (excluded from the published crate). Our own bugs belong in the
GitHub tracker, not here.

## Rules

1. **Verify before filing.** Every claim carries a `file:line@version` read from
   the actual published source, not from docs.rs prose or a report. A wrong
   claim in someone else's tracker costs credibility we spend only once.
2. **Adversarial re-check on the draft, not the summary.** The text that ships
   is the text that gets refuted. Precedent: the pre-filing check on #121 killed
   two of our own severity claims and turned up a second defect with the same
   root cause.
3. **Waves, not dumps.** `mqtt5` is bus factor 1. Two issues at a time, defects
   before requests; a batch of six is a batch that gets ignored.
4. **Defects before asks.** "Your public API promises something the code does
   not do" lands; "please add this for us" competes with everyone else's ask.
5. **No speculation.** A gap we have not exercised is not an issue yet. It
   becomes one when we have a reproduction.
6. **Filing is an outward action** — never done without explicit approval.

## Status legend

`OPEN` filed, awaiting reply · `LANDED` resolved upstream · `DRAFT` written, not
sent · `PLANNED` agreed, not written · `PARKED` deliberately withheld, with a
trigger · `DROPPED` decided against.

---

## LabOverWire/mqtt-lib (crate `mqtt5`)

Prospective backend, see `DESIGN_BACKEND_ABSTRACTION.md` §9. Author is fast and
delivers (#110: filed → designed → verified → shipped in 13 days). Everything
below is against **`mqtt5` 0.38.0 / `mqtt5-protocol` 0.14.x**.

### Filed

| # | Subject | Status | Outcome |
|---|---------|--------|---------|
| #100 | Gate the broker behind a cargo feature (client-only builds) | LANDED | PR #101, merged same day |
| #108 | Make `subscribe_with_options_raw` public | LANDED (not planned) | Refused. `Message` stays the only public delivery type → **on mqtt5, zero-copy is reachable only through the deferred-ack path**; our two ack axes, orthogonal by design, are coupled on this backend |
| #109 | Low-level inbound-PUBLISH stream bypassing `CallbackManager` | LANDED (not planned) | Refused as a second delivery path. **Reopenable with measured numbers** — and one of his stated reasons has since become half-false, see PARKED-1 |
| #110 | Opt-in manual inbound acks | LANDED | Shipped in 0.38.0 as deferred ack: `with_deferred_ack(true)`, `subscribe_with_ack`, move-only `AckToken`, ack-on-drop. TLA+ model at `specs/tla/deferred-ack/` |
| #121 | `deferred_ack` accepts `ProtocolVersion::V311`, where its Receive Maximum precondition can't be signalled | OPEN, PR #126 | **Author invited a PR from us on 2026-07-27**: make it a v5-only gate in `validate_deferred_ack` plus a test asserting V311 + `deferred_ack` is rejected. He notes the malformed-PUBACK path (`ack_common.rs` not being version-parameterized) closes for free that way. **Accepted 2026-07-27 — PR is ours to write.** Consequence we accept: deferred ack on v4 + mqtt5 becomes formally closed upstream, not merely unreachable, which matches our own tier-2 policy |
| #123 | The client never reports that a connection was lost, or why | OPEN | Filed 2026-07-27 (was W1-A) |
| #124 | A panicking subscription callback permanently and silently stops message delivery | OPEN | Filed 2026-07-27 (was W1-B) |
| #125 | `MqttClient::on_error` registers callbacks that are never invoked | OPEN | Filed 2026-07-27 (was W1-C) |
| #126 | PR: gate `deferred_ack` to MQTT 5.0 | PR OPEN | Opened 2026-07-27, closes #121. v5 check first in `validate_deferred_ack` + two unit tests. CHANGELOG deliberately untouched (their release process owns it) |

### Wave 1 — FILED 2026-07-27 as #123, #124, #125

Re-cut from two drafts to three after the check. Verified against 0.38.0 and
against `main` at `5d7b154`, which touches none of these files. No duplicates in
the tracker.

**W1-A → #123. The client never reports that a connection was lost, or why.**
Four findings, one root: the public `ConnectionEvent` contract is unfulfilled.
- `Disconnected` fires only from `disconnect()` (`src/client/mod.rs:341`) and
  from a custom-TLS connect failure (`src/client/inner.rs:681`). Not on a
  dropped connection, not on a broker DISCONNECT, not on keepalive timeout. The
  reader task knows and only stores an `AtomicBool`
  (`src/client/direct/keepalive.rs:60-68`).
- **Reconnection can give up permanently and silently** —
  `monitor_connection` breaks out of its loop when `max_attempts` is exceeded
  (`state.rs:174-177`, `:226-235`) and nothing respawns it. Scoped honestly:
  `max_attempts` defaults to `None`, so this bites only applications that set a
  limit.
- `Connecting` and `ReconnectFailed` are never emitted, yet **both are matched
  in the crate's own doc example** (`src/client/mod.rs:172,184`) and in
  `examples/simple_client.rs:72,89`.
- Broker DISCONNECT logs `reason_code` and discards it
  (`src/client/direct/handlers.rs:66-71`, and `:337` for QUIC); the error built
  from it never leaves the crate (`reader.rs:174-180`).

*Blocks us:* directly. Our `BackendEvent::Disconnected` has nothing to be
synthesized from except a 1 Hz `is_connected()` poll (`state.rs:140-144`). This
is the single hardest thing in the mqtt5 adapter and the one the PoC exists to
measure.

**W1-B → #124. A panicking subscription callback silently kills delivery, forever.**
A FIFO worker task serves the plain-subscribe callbacks (`src/callback.rs:60-69`)
and **a second, structurally identical one serves `subscribe_with_ack`**
(`src/client/direct/ack.rs:299-309`). A panic in a user callback unwinds the
worker; the `OnceLock` keeps a `Sender` to a dead receiver and every later send
discards its error (`callback.rs:234`). The client stays "connected" and
delivers nothing. Survives reconnects — the manager is built once
(`direct/mod.rs:160`) and cloned into each new reader context (`:1266`).
Reproducible with no broker: `callback` is a public module.

*Blocks us:* a backend that can silently stop delivering is not shippable behind
a typed API that promises delivery. We can catch unwind at our own callback
boundary, but only for callbacks we own.

**W1-C → #125. `on_error` registers callbacks that are never invoked.**
Four references to `error_callbacks` in the whole crate, none of them a read
(`builders.rs:58`, `mod.rs:114`, `:214`, `:826`). The test that should have
caught it (`tests/error_recovery.rs:184`) asserts nothing. Three lines to
verify, and the cheapest item we have.

*Blocks us:* no, but it is the second-best candidate signal for a
`BackendEvent::Disconnected`, so its fate interacts with W1-A.

### Wave 2 — PLANNED

Sent after wave 1 gets a reply, or after the PoC, whichever gives better
evidence. Ordered by value — except that **W2-E now outranks everything above
it** and should lead the wave if it survives a reproduction: it is the only
fail-open item in the register.

**W2-A. Custom TLS silently disables automatic reconnect.**
On the custom-TLS path the monitor task is never spawned; the only trace is a
`tracing::warn!` at `src/client/inner.rs:686`. Not in the docs, not in the
types, not in the return value. Minimum ask: document it. *Blocks us:* it is
what decides reconnect ownership for the whole backend — delegating reconnect
to mqtt5 would give one backend two different reconnect semantics depending on
transport. See `DESIGN_BACKEND_ABSTRACTION.md` §6 #1.

**W2-B. Three hardcoded, unconfigurable 10s ack timeouts.**
`src/client/direct/mod.rs:656` (PUBACK/PUBCOMP), `:1002` (SUBACK), `:1151`
(UNSUBACK). Ask: a field on `ConnectOptions`. *Blocks us:* not a blocker, a
liability — unusable on slow links, and not something we can work around from
outside.

**W2-C. Cheapen the `Message` payload copy.**
`payload.to_vec()` at `mqtt5-protocol .../src/types/message.rs:183`, one copy
per delivered message. **He explicitly invited this narrow follow-up** when
closing #108. Note the numbers we owe are for reopening #109 (double routing),
*not* for this. *Blocks us:* no — a performance cost we accept in v0.

**W2-E. `set_tls_config` fails OPEN on a malformed certificate.**
Found 2026-07-27 while designing `TlsConfig::Pem`; not exercised yet, so it
needs a reproduction before it goes out (rule 5). `set_tls_config` returns `()`
and, on a PEM it cannot parse, logs and `return`s — *before*
`*config_lock = Some(config)` (`src/client/builders.rs:145-152`, `:157-161`,
store at `:169`). `connect_tls` then takes the no-config branch
(`src/client/inner.rs:276-279`) and builds `TlsConfig::new(addr, host)`, whose
`use_system_roots` defaults to `true` (`src/transport/tls.rs:73`).

Net effect: a typo in the CA file downgrades a private-CA pin to the bundled
Mozilla root set, **and the connection then succeeds** against any broker with a
publicly-trusted certificate. The same typo is a hard connect error on rumqttc
(`Error::NoValidCertInChain`). This is not error ergonomics — it is whether a
misconfiguration fails closed or fails open, and the correct-path behaviour
right next to it is deliberate (`builders.rs:162` sets
`use_system_roots = false` when a CA *does* load), which is what makes the
failure path look like an oversight rather than a policy.

*Blocks us:* the mqtt5 TLS lowering. It also decides which entry point that
lowering may use — see W2-F. **Highest-value item in wave 2**; defect, not an
ask, and the fix is to return a `Result`.

**W2-F. ALPN is unreachable through the documented TLS entry point.**
`set_tls_config(cert_pem, key_pem, ca_cert_pem)` (`src/client/builders.rs:124`)
has no ALPN parameter and never touches `TlsConfig::alpn_protocols`
(`src/transport/tls.rs:40`). The only path that carries it is
`connect_with_tls_and_options` (`src/client/mod.rs:313`), whose config struct
leads with `addr: SocketAddr` (`transport/tls.rs:24`) — so a caller who wants
ALPN must resolve DNS itself and hand over a pinned IP, where every other entry
point takes a host string. Worse, the reconnect path overwrites
`addr`/`hostname`/`verify_server_cert` from its own state
(`src/client/inner.rs:271-275`), so the two disagree about who owns the address.

Not an obscure knob: it is what AWS IoT requires on :443, and the crate ships
`with_aws_iot_alpn` (`transport/tls.rs:169`) for a config the convenient API
cannot deliver. Ask: an ALPN parameter on the `set_tls_config` path.

*Blocks us:* the mqtt5 TLS lowering, for `PemTls::with_alpn`. Send with or after
W2-E — same subsystem, and W2-E is the defect that earns the reading.

**W2-D. No `Bytes` entry point on publish.**
`publish_with_options` takes `impl Into<Vec<u8>>`, so the outbound path copies
too. Sibling of W2-C; separate issue, since the fix is a different signature.

### PARKED

**PARKED-1. Reopen #109 (low-level inbound stream).**
*Trigger:* a double-routing benchmark with numbers, which we promised before
reopening. **New leverage found 2026-07-26:** his stated reason for refusing —
a single reader task both delivering PUBLISH and fulfilling control-plane acks,
so a consumer-drained channel would starve keepalive — is now **half false**.
`CallbackManager::dispatch` is a non-blocking enqueue onto a separate worker
(`src/callback.rs:60-69,234`); the reader still handles SUBACK/PUBACK/PINGRESP
inline (`src/client/direct/reader.rs`), but user code no longer runs on it. Do
not raise this without the numbers — but raise it *with* them.

**PARKED-3. `is_connected()` appears stale by seconds after a broker kick.**
Measured 2026-07-27 against the dev EMQX with `emqx ctl clients kick`:
mqtt5's reader logged the DISCONNECT **6.63 s** after the kick, and
`is_connected()` returned `true` across ~27 consecutive 250 ms samples in
between; rumqttc, same broker, same command, surfaced a typed disconnect in
**1.99 s** *with* the reason code. So the adapter contributes ~100 ms and the
seconds are upstream of it.

*Not filable as it stands, and the reason is the whole point of the trigger:*
both numbers contain an unknown broker-side delay. If EMQX sent DISCONNECT
promptly, rumqttc would have seen it in milliseconds, not two seconds — so
`kick` itself is evidently not instant, and that latency sits inside both
measurements. Only the 4.6 s *difference* is defensible today, and a difference
is a suspicion, not a defect.

*Trigger:* `tcpdump` on 1883 during a kick, to timestamp the DISCONNECT on the
wire. That splits the two candidate bugs — waiting for the packet (not their
bug at all) versus processing it late (a serious reader-task defect). **Where it
goes then:** a comment on #123 if it is observability (same root, he already has
the context); a new issue only if the reader turns out to block on something
specific, which is a different failure.

**PARKED-2. Pitch `mqtt-topic-engine` as an opt-in `fast-routing` feature.**
*Trigger:* goodwill, not a backend gate; best sent when we are already a
contributor. The former blocker (his matcher enforced the `$`-prefix
root-wildcard exclusion and ours did not) cleared in engine 0.2.0. Disclose the
`CallbackId`↔`SubscriptionId` remap caveat up front.

### DROPPED

**"v3.1.1 has zero integration tests."** True (no `V311` hits across 84 test
files) but unfileable as-is: it is an observation, not a defect report. It
becomes a real bug report the moment our own integration suite runs v4 against
mqtt5 and something breaks — with a reproduction, which is worth an order of
magnitude more. Our v4 policy is *allow, with `DeferredAck` withheld*, so we
will generate that evidence in the normal course of work.

---

## bytebeamio/rumqtt (crate `rumqttc`)

Our **default** backend, `backend-rumqttc`, against **`rumqttc` 0.25.1**. A new
addressee: everything below was found on 2026-07-27 while designing
`ConnectionTarget`, and nothing has been sent yet.

| # | Subject | Status | Outcome |
|---|---------|--------|---------|
| #1065 | `Transport::Wss` with a `ws://` broker address connects in cleartext, silently | OPEN | Filed 2026-07-27 (was R1). **First reply 2026-07-27 is from the FORK author, not a bytebeamio maintainer**: "a real issue, one of the first I fixed back in March", and his fix is precisely option 1 (wrap the TCP stream in TLS before the WebSocket handshake). Independent confirmation, and it arrived without us naming the fork — which retrospectively justifies cutting that paragraph: he turned up and said it himself, at no credibility cost to us. Still awaiting an upstream maintainer. **He has NOT offered the fix upstream** — his only contributions to bytebeamio are a typo PR (#1028) and the fork announcement (#1029) — so on 2026-07-28 we asked whether he wants to upstream it himself, and offered to port it with attribution otherwise. Note his fix keeps the fork requiring `ws://` while upstream would require `wss://`, which independently confirms that `ConnectionTarget` must render the scheme per backend. |

**R1 → #1065. WebSocket-over-TLS fails OPEN: a `ws://` address discards the TLS
connector and connects in cleartext.** Adversarially checked twice; the
mechanism survived both, several wordings did not.

**Reproduced live before filing**, against the dev EMQX (plaintext ws on 8083,
TLS ws on 8084), v4 and v5:

| # | transport | address | listener | result |
|---|---|---|---|---|
| A | `Wss(tls)` | `ws://…:8083/mqtt` | plaintext | **CONNECTED** |
| B | `Ws` | `ws://…:8083/mqtt` | plaintext | CONNECTED (control) |
| C | `Wss(tls)` | `wss://…:8084/mqtt` | TLS | CONNECTED (control) |
| D | `Wss(tls)` | `ws://…:8084/mqtt` | TLS | `invalid HTTP version` |
| E | `Wss(tls)` v5 | `ws://…:8083/mqtt` | plaintext | **CONNECTED** |

**A alone proves nothing** — that was the second check's sharpest point. C rules
out a bad `TlsConfiguration`, and D shows the same configuration writing plain
HTTP into a TLS port. Only A+C+D together establish that no TLS is applied.
Generalise it: a positive result needs the controls that kill the alternative
readings, or it is an anecdote.

Three over-claims the check removed, all of which had survived the first pass:
"no log line" (the repro installs no logger, so we never observed that);
`websocket` described as implied by the defaults (it is opt-in; only
`use-rustls-no-provider` is implied); and the reason `parse_url` cannot reach
the state (it is not guarded — it stores `host_str()` with no scheme, which
`split_url` then rejects, i.e. #808). Also cut: the section on the fork, since
#1029 is the fork author posting in *their* tracker, so praising it there reads
as a dig, and we are not a neutral party.

`Transport::Wss(tls_config)` paired with a `broker_addr` whose scheme is `ws://`
connects **in cleartext** wherever a plaintext WebSocket listener answers that
host:port — i.e. the ordinary 8083/8084 broker layout. No error, no warning, no
log line anywhere on the path; the caller believes it has TLS. Requires features
`websocket` + `use-rustls-no-provider` (implied by the default `use-rustls`);
under `use-native-tls` alone the `Wss` variant does not exist at all
(`src/lib.rs:236-241`). **Both `rumqttc::v4` and `rumqttc::v5` are affected, by
byte-identical code.**

- `src/eventloop.rs:453-471` (v4) and `src/v5/eventloop.rs:369-390` (v5) — the
  `Wss` arm builds a rustls connector and calls
  `client_async_tls_with_connector(request, tcp_stream, Some(connector))`.
- `async-tungstenite-0.29.1/src/tokio.rs:257-268` →
  `src/tokio/rustls.rs:87-105` — the connector is forwarded, but `:103` derives
  the mode with `uri_mode(request.uri())`, i.e. **from the URL scheme**, not
  from the presence of a connector.
- `tungstenite-0.26.2/src/client.rs:144-150` — `uri_mode` maps `ws` →
  `Mode::Plain`, `wss` → `Mode::Tls`.
- `async-tungstenite-0.29.1/src/tokio/rustls.rs:25-36` — `wrap_stream` on
  `Mode::Plain` returns `StreamSwitcher::Plain(..)`, **dropping the connector**.
- Secondary effect of the same scheme read: with no explicit port,
  `src/websockets.rs:67-71` defaults `ws` → 80 rather than 443.
- Nothing on this path logs: there is no `warn!`/`error!` in `eventloop.rs`,
  `v5/eventloop.rs`, `websockets.rs` or `tls.rs` — every one in the crate is in
  `state.rs`.

Verified unchanged on `main` at `e886a78` before filing, so it cannot be closed
as fixed-in-a-later-release. So the transport variant states TLS and the scheme
silently overrules it. The mismatch is unreachable through `parse_url`, but NOT
because that path is guarded: it stores `url.host_str()` with no scheme at all
(`lib.rs:797-811`), which `split_url` then rejects at connect time — #808. It
takes `MqttOptions::new(id, "ws://…", port)` plus an explicit
`set_transport(Transport::wss(..))`, which is exactly what our own 0.4.0 rustdoc
advised.

*Ask, in preference order:* derive the mode from the transport variant rather
than from the scheme; or error when `Wss` meets a non-`wss` scheme; or, at
minimum, document that the scheme is load-bearing.

*The fork comparison was CUT from the issue, and the reason generalises.* The
fork resolves the same ambiguity the other way — it rejects `wss://` at
construction (`OptionError::WssRequiresExplicitTransport`, v4-next
`src/lib.rs:406`, v5-next `:364`) and does the TLS handshake before the upgrade
(`src/eventloop.rs:1138-1140`). Useful information, but `#1029` in *their*
tracker is the fork author announcing it, and we ship that fork as a backend —
so praising it there is a dig from a party with an interest. **Rule: when the
useful context involves a competing project we depend on, leave it out.**
Likewise our "same class as W2-E" shorthand: register-internal, meaningless to a
rumqtt maintainer.

*Blocks us:* no, and that is deliberate — from 0.5.0 `ConnectionTarget` renders
the scheme per backend, so the state becomes unrepresentable through our API.
But it was **our own shipped defect until 0.4.1**: our rustdoc advised exactly
the spelling that silently disables encryption, which is how this was found.

*Done before sending:* the live reproduction above; a duplicate search across
five phrasings including closed issues and PRs (#808, #982, #881, #789, #742,
#870, #193 are adjacent, none a duplicate); and a note in the body that this
needs a specific address/transport pairing rather than being remotely
triggerable, with an offer of a packet capture and of a PR.

*Repro program:* not kept in-tree (throwaway, needs the dev broker). It is a
four-case matrix over `rumqttc 0.25.1` with `websocket,use-rustls`; rebuild from
the table above if it is ever needed again.

*Owed if he engages:* a PR. We offered one for whichever of the three options he
prefers, and option 1 is a small change at the two `Wss` arms.

**R2. IPv6 hosts cannot work over WebSocket.** ~~PARKED~~ **REFUTED
2026-07-27 — do not file.**

The chain was right up to its last step, and the last step was the claim. The
bracket-stripping is real (`websockets.rs:57-61`) and the address is rebuilt as
`format!("{domain}:{port}")` (`eventloop.rs:399`), yielding `::1:8083` — but
that **resolves correctly**. `std`'s `ToSocketAddrs for str` splits at the
*last* colon and resolves the numeric host; `tokio::net::lookup_host` delegates
to it. Measured here: `::1:8083` → `[::1]:8083`, and likewise for
`2001:db8::1:1883` and `fe80::1:8083`.

Kept as a record rather than deleted, because the refutation is the useful part:
a chain of correct source reads is not a defect until the last link is executed
rather than inferred. If IPv6-over-WebSocket does turn out to be broken, it is
for a reason we have not found.

---

## thehouseisonfire/rumqtt (crates `rumqttc-v4-next` / `rumqttc-v5-next`)

Backend `backend-rumqttc-next`, shipped in 0.4.0 against stable 0.33.3.

| # | Subject | Status | Outcome |
|---|---------|--------|---------|
| #10 | Fork asks (manual ack, API gaps) | **CLOSED 2026-07-28** | He cut `0.33.3` and `0.34.0-alpha` granting every ask; we reported the live-suite result and asked him to close it. **The two trailing asks went unanswered and closed with the thread, and on checking, NEITHER should be re-opened.** The `credentials()` getter is unnecessary: the fork has `auth() -> &ConnectAuth`, and the "did the mapping apply" test it was supposed to enable already exists (`rumqttc_next/options.rs:689`, and it catches a username/password swap) — the ask was wrong when we made it, as the comment there records. The `QoS` unification cannot bite us either: the duplicate-impl risk lived in the engine's `From<rumqttc::QoS>` impls, and `core` deliberately stopped enabling `mqtt-topic-engine/rumqttc` in `07b415a`. **Lesson: verify an ask is still live before re-raising it — both of these outlived their reason by weeks.** |
| #11 | Both crates declare `[lib] name = "rumqttc"` | OPEN, **ANSWERED 2026-07-28** | He leaned towards leaving it and asked for our take. We told him not to change it on our account: we are the awkward case (both crates at once) and the rename cost one line in `Cargo.toml` with no follow-on friction. Asked instead for a line in the README/`MIGRATION.md`, since the compile error is cryptic. Nothing owed. |
| #12 | Migration notes: WebSocket target moved into `Broker`; `TlsConfiguration: Default` disappears with both TLS features | **ANSWERED 2026-07-28** | Both behaviours intended. He added a `MIGRATION.md`, will link it from the README, and will update his own upstream issue. Thanked and told him to close it (2026-07-28). Cite that file from our own fork-facing docs in S6. |

**Owed to him, not yet sent:** he asked to be pinged with our ack-interface
sketch. Step 2 was to be the moment — but v0 of the mqtt5 adapter is auto-ack,
so there is no sketch yet. Send when the ack axis actually opens.

**Deliberately not asked** (user decision): co-maintainership, and a README
cross-link. Both are later asks.
