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
| #121 | `deferred_ack` accepts `ProtocolVersion::V311`, where its Receive Maximum precondition can't be signalled | OPEN | **Author invited a PR from us on 2026-07-27**: make it a v5-only gate in `validate_deferred_ack` plus a test asserting V311 + `deferred_ack` is rejected. He notes the malformed-PUBACK path (`ack_common.rs` not being version-parameterized) closes for free that way. **Decision owed: do we send it.** |

### Wave 1 — DRAFT

**W1-A. `ConnectionEvent` never fires on an unexpected disconnect.**
Four symptoms, one root: the public event contract is not fulfilled.
- `Disconnected` fires only from `disconnect()` (`src/client/mod.rs:341`) and
  from a custom-TLS connect failure (`src/client/inner.rs:681`). Not on a
  dropped connection, not on a broker DISCONNECT, not on keepalive timeout.
- `Connecting` and `ReconnectFailed` are constructed nowhere — exhaustively,
  there are four `trigger_connection_event(` sites in `src/`.
- Broker DISCONNECT logs `reason_code` and discards it, collapsing every reason
  into `ConnectionError("Server disconnected")`
  (`src/client/direct/handlers.rs:66-70`).
- `on_error` registers callbacks (`src/client/mod.rs:214`) that are cleared
  (`:826`) but **never invoked** — dead public API.

*Blocks us:* directly. Our `BackendEvent::Disconnected` has nothing to be
synthesized from except a 1 Hz `is_connected()` poll
(`src/client/state.rs:143`). This is the single hardest thing in the mqtt5
adapter and the one the PoC exists to measure.

**W1-B. A panicking subscription callback silently kills all delivery, forever.**
One FIFO worker task serves every subscription
(`src/callback.rs:60-69`). A panic in a user callback unwinds that task; the
`OnceLock` keeps a `Sender` to a dead receiver, and every later send discards
its error (`:234`, `let _ = self.dispatch_sender().send(item)`). The client
stays "connected" and delivers nothing, with no error surfaced anywhere.
Adjacent, same file: the dispatch queue is `mpsc::unbounded_channel`
(`:62`) — a slow consumer grows memory without bound.

*Blocks us:* a backend that can silently stop delivering is not shippable
behind a typed API that promises delivery. We can defend ourselves by catching
unwind at our own callback boundary, but only for callbacks we own.

### Wave 2 — PLANNED

Sent after wave 1 gets a reply, or after the PoC, whichever gives better
evidence. Ordered by value.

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

## thehouseisonfire/rumqtt (crates `rumqttc-v4-next` / `rumqttc-v5-next`)

Backend `backend-rumqttc-next`, shipped in 0.4.0 against stable 0.33.3.

| # | Subject | Status | Outcome |
|---|---------|--------|---------|
| #10 | Fork asks (manual ack, API gaps) | OPEN | He cut `0.33.3` and `0.34.0-alpha` on 2026-07-20 granting every ask. We tested the alpha against a live broker and reported on 2026-07-25. **Two asks still open:** restore the `MqttOptions::credentials()` getter, and confirm the `QoS` unification is deliberate. |

**Owed to him, not yet sent:** he asked to be pinged with our ack-interface
sketch. Step 2 was to be the moment — but v0 of the mqtt5 adapter is auto-ack,
so there is no sketch yet. Send when the ack axis actually opens.

**Deliberately not asked** (user decision): co-maintainership, and a README
cross-link. Both are later asks.
