# Usage-context notes for `serve` / `serve_shared`

**Purpose.** Guidance for the agent implementing `docs/DESIGN_RPC_SERVE.md` +
`docs/archive/PLAN_RPC_SERVE_IMPL.md`. It does **not** change the design mechanics or the
step sequence — Steps 1–5 stand exactly as planned. It shapes only the
**non-mechanical** parts: the examples (Step 6), the `serve`/`serve_shared`
doc-comments, and the CHANGELOG/README wording. Read `DESIGN_RPC_SERVE.md` first;
this is a lens on how to *present* what you build, so the examples and docs match
how MQTT is actually used in the wild.

## Where these facts come from (you don't need the source, just the facts)

They are distilled from a survey of ~60 real open-source projects that use
`rumqttc` (the MQTT client this library wraps): home-automation bridges, device
integrations (Tasmota, Zigbee2MQTT, Yamaha/whole-home-audio, 3D printers), IoT
gateways, industrial/SCADA and Sparkplug hosts, LoRaWAN servers, stream
processors. The recurring shapes below are what those projects actually do. You
can take the facts as given.

### The one-paragraph picture (relevant to `serve`)

The **modal** real consumer is a *single-process, single-consumer* application: one
home-automation server, one device bridge, one gateway. It hand-writes an
`eventloop.poll()` loop, matches `Packet::Publish`, parses the topic with
`split('/')`, deserializes (usually JSON, sometimes raw bytes or protobuf), and —
for command topics — publishes a response. **Horizontal scaling across N workers is
a niche need**, seen mainly in stream processors and would-be RPC services, not in
the device/home majority. **MQTT 5 adoption is thin** — most projects are still on
3.1.1. And a large fraction of these handlers **drive a single physical resource**
(a serial port, a receiver, a modbus line, one sensor) that cannot be talked to
concurrently.

That picture drives the seven notes below.

---

## 1. Lead with plain `serve`, not `serve_shared`

**Context.** The wide audience is the single-consumer app above. What lands with
*them* is plain `serve(handler)` collapsing the manual `poll()` + `match` +
`respond` loop into one line. `serve_shared` (horizontal scaling via `$share`) is
the narrower story — it only matters to the minority that runs a worker fleet.

**Action.**
- In CHANGELOG/README, give the plain-`serve` before/after **at least equal
  billing** with `serve_shared`. Do not make the scaled case the headline.
- The `examples/011_rpc_request_response.rs::serve` rewrite (Step 6) — the
  hand-rolled `responder()` + `select!` + `match` + `respond` loop collapsing to
  `serve(handler)` — is the single most representative before/after for this whole
  feature. Keep that diff clean and prominent; it is worth screenshotting.
- The design's §6 already goes simple-first (`serve` → `serve_shared`); preserve
  that order everywhere.

## 2. Tell single-hardware handlers to set `concurrency_limit(1)`

**Context.** Bounded-concurrent-by-default (limit 32) is the right default for the
common I/O-bound handler (DB, HTTP, device round-trip). **But** a very common shape
in this audience is a handler that drives one non-shareable resource — a serial
port, an A/V receiver, a modbus line, a single sensor. Dispatching 32 concurrent
calls at one serial device is a bug. The design frames `concurrency_limit(1)` as an
*ordering* knob; in practice the more common reason a user reaches for it is a
**single hardware/stateful resource**, not ordering per se.

**Action.** In the `serve` doc-comment (Step 6), add an explicit line beyond the
generic concurrency note: *"If your handler drives a single non-shareable resource
(a serial port, one device, a modbus line), set `concurrency_limit(1)` — otherwise
concurrent invocations will contend on it."* This is additive to the S2/S5 notes
already planned.

## 3. Keep the shared-state example in an IoT idiom, not web-service

**Context.** The design's §6(iii) shared-state example uses a `pg_pool` (Postgres).
That reads as web-service land (tonic/axum). The real adopters here are
home/device/industrial. The rest of the design already uses `get_temp` /
`read_sensor` — the right idiom.

**Action.** For `examples/015_rpc_serve_shared.rs` (Step 6), keep the shared-state
handler IoT-flavored — e.g. a shared device registry, a simulated sensor pool, a
connection to a device hub — rather than a SQL pool. Same `Arc`-clone dance
(show it verbatim so users copy the working shape and don't fight `E0373`), just in
a form the target adopter recognizes. Minor, but the example is what people copy.

## 4. Document `serve_shared` as "not a job queue"

**Context.** People who reach for horizontal scaling often think in Kafka /
job-queue terms — per-message ack, redelivery on failure, ordering guarantees.
MQTT shared subscriptions (`$share`) provide **none** of those: no redelivery to
another member when a handler fails, no cross-member ordering. An RPC service's
reliability comes from the **caller's timeout + retry**, not from broker
redelivery. The `$share` design (`DESIGN_SHARED_SUBS.md` §2.3) already refused to
dress `$share` in queue vocabulary for exactly this reason.

**Action.** In the `serve_shared` doc-comment (Step 6), carry the same honesty
explicitly: *"This is not a work queue. A failed or panicking handler does not
redeliver to another group member; reliability comes from the caller timing out and
retrying. Cross-member ordering is not provided."* The design notes
redelivery-on-member-death is broker-dependent — surface that here, where the
queue-minded reader will look.

## 5. Frame scaling as "across processes/pods", not in-process

**Context.** The `serve_shared` tests and example use two in-process clients on
separate connections — that is a **test/demo convenience**. Real worker fleets scale
by process/pod (a stream processor scales by adding processes; an RPC service by
adding replicas). Two same-group `serve`s on **one connection** are in fact a
hazard (S3: every request handled twice), which is why the demo uses two
*connections*.

**Action.** In CHANGELOG/README wording, describe scaling as "run N **processes**"
/ "scale across replicas/pods", not in-process threads. The plan's S3 doc note
already says "separate connections/processes"; carry that same language into the
user-facing promo text so no one reads in-process fan-out as the intended shape.

## 6. Keep the MQTT-5 requirement explicit — it is a real gate

**Context.** `serve`/RPC rides MQTT 5's `response_topic` + `correlation_data` and
fail-fasts on a v4 connection. In the surveyed projects, MQTT-5 adoption is thin,
and a good share of the request/response-shaped systems that do exist implement
**correlation over v3.1.1 topics by hand** (a request id baked into the topic or
payload). Those systems **cannot** adopt `serve` without moving to v5 — which is
correct behavior, but it means the feature's addressable use today is the v5
subset, not "everyone doing RPC over MQTT."

**Action.** In CHANGELOG/README, keep the **"requires an MQTT 5 connection"**
statement explicit and up front. Do not imply `serve` retrofits onto existing
v3.1.1 request/response-over-topic systems. (`RequiresV5` fail-fast already enforces
it in code; this is about not over-promising in prose.)

## 7. Preserve the example 011 before/after as first-class promo material

**Context.** The manual RPC responder loop (`while let Some(event) = …` + `match` on
`RpcEvent` + manual `respond` + ignoring errors) is the exact shape this feature
removes, and the "before" is idiomatic of what nearly every consumer hand-writes.
The 12→4-line collapse is the strongest single illustration the RPC surface has.

**Action.** When rewriting `examples/011_rpc_request_response.rs::serve` (Step 6),
keep both the old loop (as a comment or in the CHANGELOG diff) and the new
`serve(handler)` visible so the contrast is legible. Treat that diff as a
deliverable, not incidental cleanup.

---

## What this does and does not touch

- **Does NOT change:** the design decisions, the B1 loop, the S1 serializer
  where-clause, the step order, the core/macro/test mechanics of Steps 1–5, or any
  locked decision in `DESIGN_RPC_SERVE.md` §9.0. Build those exactly as planned.
- **Shapes only:** Step 6 (examples 011 rewrite + 015 new, CHANGELOG, README) and
  the `serve` / `serve_shared` doc-comments — i.e. *how the feature is presented*,
  so it matches how MQTT is actually used.

If any note here appears to conflict with a locked decision or a critic-fold
resolution in `DESIGN_RPC_SERVE.md`, the design wins — raise the conflict rather
than silently diverging.
