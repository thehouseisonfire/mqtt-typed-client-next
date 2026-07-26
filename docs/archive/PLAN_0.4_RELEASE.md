# 0.4.0 Release-Preparation Plan

> **RELEASED 2026-07-26.** `mqtt-topic-engine 0.2.1` → `mqtt-typed-client-core`
> → `-macros` → `mqtt-typed-client`, all `0.4.0`, published in that order with no
> incident. Tags `v0.4.0` (on `088308a`), `mqtt-topic-engine-v0.2.1` (on
> `bb7ecd3`) and the backfilled `mqtt-topic-engine-v0.2.0` (on `07f07d9`) are
> pushed. **docs.rs built all four** (`doc_status: true`) — the verification that
> had been outstanding since 0.3.
>
> **The one thing this plan did not predict: CI had never run the backend track
> at all.** `origin/main` sat at the 0.3.0 release commit, so the first push
> executed 119 commits' worth of workflow for the first time — and both
> negative-case steps failed instantly, for a reason unrelated to what they
> assert. The workflow sets `CARGO_TERM_COLOR: always`, so every cargo diagnostic
> line starts with an ANSI escape and `grep -c "^error"` matched nothing; `grep
> -c` exits 1 on zero matches; the step shell is `bash -e`; so the assignment
> that computes the count killed the step silently, before the diagnostic it was
> built to print. Fixed in `088308a` with `--color never` plus `|| true`, and CI
> went green on all 8 jobs before anything was published. **Lesson for the next
> cycle: a local gate that reproduces CI's assertions with different plumbing
> does not prove CI passes — push first, publish second.**


**Revision 2** — revision 1 went to an adversarial critic; every finding below
was re-verified against the manifests and git before folding. Three of
revision 1's "verified" statements did not survive, and they are marked
**CORRECTED**.

*Companion to `PLAN_0.3_RELEASE.md`, the record of the previous cycle. Its gotcha
list is still load-bearing and is restated here; what is new this cycle is marked
**NEW**.*

**Scope.** Cut `mqtt-typed-client` / `-core` / `-macros` `0.3.0 → 0.4.0`.
`mqtt-topic-engine` is not re-released for code reasons — but see OQ-4, which may
cut a `0.2.1` anyway. Everything through the dry-runs is automatable; the
publishes, tags and push are human-executed (§8).

**The three blocking decisions are TAKEN (2026-07-26, by Artem):**

1. **OQ-1 — remove the deprecated `rumqttc-*` aliases**, as three shipped
   documents promise. 0.4 is a breaking release already, and the promise is
   kept on time.
2. **OQ-3 — embed examples `011`–`016` and `102`** into `src/lib.rs` before
   publish, so docs.rs for 0.4.0 documents 0.4's feature set.
3. **OQ-4 — cut a docs-only `mqtt-topic-engine 0.2.1`** to fix the README that
   tells readers to depend on 0.1.0. Core's and macros' engine floors stay at
   `0.2.0` — 0.2.1 adds nothing they need.

That makes it **four** publishes, not three, and the order becomes
engine → core → macros → root.

**Work order for the pre-release commits** (each independently green, committed
as it lands):

- **R1** remove the aliases + reconcile the three documents that promise it
- **R2** embed the missing examples in the crate docs
- **R3** engine: README version pins + CHANGELOG + bump to `0.2.1`
- **R4** doc reconciliation — README caveats (`:76`, `:169-170`),
  `CONTRIBUTING.md:92-95` vs `ci.yml:56-64`, ROADMAP
- **R5** package hygiene — `exclude` the DESIGN docs, re-point the
  `ROADMAP_v5.md` link at an absolute URL, restore the two dropped assertions
- **R6** version bumps (§2) + CHANGELOG finalization (§3)
- then the gate (§6), packaging and dry-runs (§7), and the manual steps (§8)

---

## 0. Verified repo state (2026-07-26)

- On `main`, tree clean apart from three scratch logs (`u.log`,
  `u-mqtt-typed-client.log`, `u-mqtt-typed-client-core.log`). **They currently
  appear in `cargo package --list`** — delete them before packaging. Do not reach
  for `--allow-dirty`; it is the flag that hides exactly this.
- **`origin/main..HEAD` = 119 commits.** The entire 0.4 line is unpushed. Nothing
  publishes from a tree the world cannot see; push is step 8.1.
- Versions: root / core / macros `0.3.0`, engine `0.2.0`.
- Tags: `v0.1.0`, `v0.2.0`, `v0.3.0`, `mqtt-topic-engine-v0.1.1`,
  `mqtt-topic-engine-v0.1.2`. **`mqtt-topic-engine-v0.2.0` is missing** although
  0.2.0 shipped 2026-07-12.
- **The engine source needs no release** — `mqtt-topic-engine/src` is identical to
  the published 0.2.0, as are its `Cargo.toml`, `README.md` and `CHANGELOG.md`.
  `QoS::to_rumqttc_v5` (`65e5206`) landed before the `e21e446` bump, so the
  published crate has it.
- **CORRECTED — the published engine 0.2.0 tree matches `07f07d9`, not
  `e21e446`.** `git diff e21e446 HEAD -- mqtt-topic-engine/` is two CHANGELOG
  lines; `git diff 07f07d9 HEAD -- mqtt-topic-engine/` is empty. Tag `07f07d9`
  (§8.5). Revision 1 named the wrong commit and would have mislabelled which
  source produced crates.io 0.2.0 — permanently.
- **NEW — the dependency graph changed shape.** `macros` no longer depends on
  `core` (commit D′): its only dependency edge is
  `mqtt-topic-engine = { path, version = "0.2.0" }` (`macros/Cargo.toml:29`), and
  its dev-deps are `tokio` alone. The old "bump macros→core" item does not exist
  this cycle. Verified independently: the generated manifest inside a fresh
  `.crate` has no macros dev-dep at all, so no cycle.
- `core`'s dev-dep on `macros` is still path-only, no version
  (`core/Cargo.toml:130`).
- **NEW — docs.rs metadata is an explicit feature list** in root
  (`Cargo.toml:80-98`) and core (`core/Cargo.toml:16-33`); both are byte-equal to
  `ci.yml`'s `FULL_FEATURES` / `CORE_FEATURES`, and
  `scripts/check-feature-coverage.py` fails the build if they drift.
  `backend-rumqttc-next` is absent from both, from the MSRV set, and from
  `default` — verified.
- **CORRECTED — the `include_str!` inventory.** `src/lib.rs` embeds
  `README.md` (`:3`), `docs/COMPARISON_WITH_RUMQTTC.md` (`:52`),
  `examples/README.md` (`:61`), examples **`000`–`010`** and **`100`** — 13
  targets, not "`000`–`016` + `100`/`102`" as revision 1 claimed. The gap is a
  release problem in its own right: see OQ-3.
- The fork pin is stable `0.33.3` (`Cargo.toml:31-32`), resolved from crates.io,
  MSRV 1.89.
- `Cargo.lock` gitignored → all publish/verify commands take `--locked`, and the
  lockfile must be regenerated after the bumps.

---

## ⚠️ Gotchas (0.2/0.3, all still live)

> - **Dev-dep cycle trap.** `core`'s dev-dep on `macros` MUST stay path-only, no
>   version. Adding one makes an unpublishable cycle; it broke the first 0.2 publish.
> - **`exclude` vs `include_str!`.** The root crate packages from the repo root,
>   so `exclude` is load-bearing (it once leaked `dev/certs/*.pem`). Excluding a
>   directory drops any `include_str!` target under it and the verify build fails.
> - **paho trap.** NEVER `--all-features` anywhere in this workspace. Use the
>   named sets in `CONTRIBUTING.md` → "Feature sets"; engine checks use
>   `--features rumqttc,ntex-mqtt`.
> - **Index propagation.** Wait for each published version to appear in the index
>   before the next `cargo publish`.
> - **Immutability.** A published version can never be replaced.
> - **`--lib` + `--doc` cannot be combined** in one `cargo test`.
> - Pre-commit hook is fail-fast `cargo +nightly fmt --check`; it does not `git add`.

**NEW gotchas for this cycle**

> - **Two mutually exclusive backends mean there is no "build everything"
>   command.** The gate is the named sets plus the two negative cases.
> - **The fork's MSRV is 1.89, above the declared `rust-version = "1.85.1"`.**
>   The MSRV job covers the default backend only, and `backend-rumqttc-next` must
>   never appear in a docs.rs list or in `default`.
> - **Optional deps land in downstream lockfiles regardless of features** — hence
>   the stable pin. Re-verify before publishing that nothing re-pointed it at an
>   alpha.
> - **NEW — `target/package/` holds EXTRACTED TREES FROM PREVIOUS RELEASES.**
>   `cargo package --no-verify` writes only the `.crate` and does not refresh
>   them. The critic read a stale `mqtt-typed-client-core-0.3.0/Cargo.toml` from
>   2026-07-10 and briefly concluded the fork backend had been stripped from the
>   package. At 0.4.0 the stale directories are 0.3.0, so the version number will
>   not warn you. **Verify packaged manifests by extracting the fresh `.crate`,
>   never by reading `target/package/<name>-<ver>/`.**

---

## 1. Pre-flight verification (read-only)

- [ ] Delete the three scratch logs; `git status` clean; on `main`.
- [ ] Versions confirmed by grep (root/core/macros `0.3.0`, engine `0.2.0`).
- [ ] `git log v0.3.0..HEAD --oneline` — 119 commits; skim for anything
      unintended.
- [ ] Engine parity re-check against
      `~/.cargo/registry/src/*/mqtt-topic-engine-0.2.0/`.
- [ ] `[workspace.dependencies]` still pins the fork at `0.33.3`, no `-alpha`.

## 2. Version bumps

*Independent, non-lockstep versioning. Root/core/macros → `0.4.0`; engine stays
`0.2.0` unless OQ-4 says otherwise.*

Complete inventory (`grep -rn '0\.3\.0'` across manifests + README; CHANGELOG and
plan-doc hits are historical and must NOT be rewritten):

- [ ] `Cargo.toml:36` — package version → `"0.4.0"`.
- [ ] `Cargo.toml:104` — `mqtt-typed-client-core` path-dep → `"0.4.0"`.
- [ ] `Cargo.toml:106` — `mqtt-typed-client-macros` path-dep → `"0.4.0"`.
- [ ] `core/Cargo.toml:3` → `"0.4.0"`. Engine dep stays `0.2.0`; macros dev-dep
      stays path-only (explicit no-op checks).
- [ ] `macros/Cargo.toml:3` → `"0.4.0"`. **No core dep to bump this cycle.**
      Engine dep stays `0.2.0` and must stay EQUAL to core's requirement — two
      edges resolving to different engine versions would validate patterns with
      one engine and parse them with another.
- [ ] `README.md:85`, `README.md:273` — `"0.3.0"` → `"0.4.0"`.
- [ ] **NEW — `README.md:417`** already reads `version = "0.4"` (the fork install
      snippet, written ahead of the release). It resolves correctly, but the same
      document would then pin two styles. Normalize to `"0.4.0"`.
- [ ] MSRV badge stays `1.85.1` — the fork's 1.89 is a feature caveat, not the
      crate's MSRV.
- [ ] `cargo update -w` after the bumps, or every later `--locked` fails.

## 3. CHANGELOG finalization

- [ ] Root: `## [Unreleased]` → `## [0.4.0] - <date>`; new empty `[Unreleased]`
      above it. Date per OQ-5.
- [ ] Root link refs: `[Unreleased]` → `compare/v0.4.0...HEAD`; add
      `[0.4.0]: …/compare/v0.3.0...v0.4.0`.
- [ ] `core/CHANGELOG.md` — add `[0.4.0]`. Core carries almost the whole release:
      v5, RPC, `$share`, `serve`, the backend seam + `backend-rumqttc-next`, the
      mandatory backend feature.
- [ ] **CORRECTED — `macros/CHANGELOG.md` DOES have version sections**
      (`[0.3.0]:13`, `[0.2.0]:27`, `[0.1.0]:37`); revision 1 claimed it had none.
      What it lacks is an `[Unreleased]` block and a link-reference footer, so
      nothing has been accumulating there. Write `[0.4.0]` from scratch against
      `git log v0.3.0..HEAD -- macros/`: `response =` RPC endpoints, the
      serializer-override typed facade, the `meta` field, and the D′ change
      (depends on the engine, not on core — invisible in the API, visible in
      `cargo tree`).
- [ ] **Audit the released CHANGELOG for deferred items presented as shipped** —
      the 0.3 plan had this step and revision 1 dropped it. Specifically: the ack
      axes are deferred to 0.5, and the `[Unreleased]` block already names
      `backend-rumqttc-next` with a "no new capability" caveat that must survive
      the rename to `[0.4.0]`.
- [ ] Fork-backend visibility, decided 2026-07-26: named in CHANGELOG and in the
      README feature table; **not** in badges, the README opening, or the
      announcement.

## 4. Documentation reconciliation

- [ ] `README.md:169-170` — delete "Available on `main`, landing in the next
      release. The `\"0.3.0\"` dependency above does not include it yet."
- [ ] **NEW — `README.md:76`** — a second caveat with different wording: "(on
      `main`, landing in the next release; see [MQTT 5](#mqtt-5) below)". Delete.
- [ ] Grep README + rustdoc for "landing in", "on `main`", "not yet", "planned
      for 0.4", "next release" and reconcile every hit.
- [ ] **NEW — `CONTRIBUTING.md:92-95` contradicts `ci.yml:56-64`.** CONTRIBUTING
      still says "`--workspace` invocations cannot reach the fork at all"; CI's
      comment records that review refuted exactly that claim and that
      `--workspace --no-default-features --features backend-rumqttc-next` does
      reach it. **CONTRIBUTING ships in the root package**, so this goes out to
      crates.io. Fix the text (the per-package commands stay, for the reasons CI
      gives: `--workspace` drags in engine+macros, and the MSRV leg must skip the
      fork).
- [ ] `docs/ROADMAP.md` — move what 0.4 delivered out of the open lists; keep the
      new "Known Defects" entry (#12).
- [ ] README "MQTT backend" section and the CHANGELOG entry must keep agreeing on
      the three surfaces that DO differ per backend (DESIGN §11.1a).

## 5. Package hygiene

`cargo package -p mqtt-typed-client --list` currently ships seven internal design
documents plus a second roadmap:

```
docs/DESIGN_BACKEND_ABSTRACTION.md   docs/DESIGN_RPC_SERVE_USAGE_NOTES.md
docs/DESIGN_NONZERO_ERGONOMICS.md    docs/DESIGN_SHARED_SUBS.md
docs/DESIGN_RPC.md                   docs/DESIGN_SUBSCRIBE_OPTIONS.md
docs/DESIGN_RPC_SERVE.md             docs/ROADMAP_v5.md
```

0.3's `exclude` was written when only `PLAN_*.md` and `FUTURE_WORK_RESEARCH.md`
existed; the DESIGN docs are the same category and were never added.

- [ ] Add `docs/DESIGN_*.md` to the root `exclude`.
- [ ] **NEW — `docs/ROADMAP_v5.md` is NOT free to exclude: `README.md:220` links
      to it** ("More v5 is tracked in [docs/ROADMAP_v5.md](docs/ROADMAP_v5.md)"),
      and README is the crate-root doc. Revision 1's blanket "none of them is an
      `include_str!` target, so excluding them is safe" is true for compilation
      and false for links. Pick one: keep shipping it, or rewrite the link as an
      absolute `blob/main` GitHub URL (the convention this crate already uses
      since the `doc-macros` removal in 0.2) and then exclude it. **Recommend the
      absolute URL** — it renders on both GitHub and docs.rs and stops the
      internal roadmap shipping to crates.io.
- [ ] **RESTORED from the 0.3 plan** — cross-check every `include_str!` target in
      `src/` and `mqtt-topic-engine/src/` against `cargo package --list`. This is
      the check that matters most on a release that ADDS exclusions, and it is
      what would have caught the OQ-3 gap.
- [ ] **RESTORED from the 0.3 plan** — assert ABSENT explicitly, not just "no
      `dev/`": `dev/`, `docs/ROADMAP.md`, `docs/PLAN_*.md`,
      `docs/FUTURE_WORK_RESEARCH.md`, `docs/research/`, `scripts/`,
      `examples/internal/`, `.github/`, `.cargo/`, `deny.toml`,
      `rust-toolchain.toml`, `rustfmt.toml`, `check_result.txt`, `CLAUDE.md`,
      `*.log`. (All verified absent today except the logs; the weaker assertion is
      the one that once let a private key through.)
- [ ] Note: `--list` does NOT run the verify build. Only §7's
      `cargo package --locked` catches a broken `include_str!`.

## 6. Build / test gate

**CORRECTED — revision 1 said "run the documented local gate", which is a strict
SUBSET of CI.** `CONTRIBUTING.md`'s "Feature sets" omits several jobs `ci.yml`
runs. The release gate is the union:

- [ ] `scripts/check-feature-coverage.py` on all five configurations
      (`ci.yml:117-149`).
- [ ] clippy `-D warnings --all-targets` on every named set, both backends.
- [ ] **NEW — `cargo clippy --workspace --all-targets -- -D warnings` at DEFAULT
      features** (`ci.yml:158`): the only pass that lints the engine's and macros'
      own targets.
- [ ] `cargo test` per set: core lib, root lib, doc tests (separately).
- [ ] **NEW — `cargo test --workspace --lib` at default features** (`ci.yml:261`).
- [ ] **NEW — the three engine legs** (`ci.yml:279-281`): `--doc`,
      `--features rumqttc,ntex-mqtt --lib`, `--no-default-features --lib`. The
      engine is not being republished, but CI gates the release on it and a
      release commit that reds CI is not a release.
- [ ] Both negative cases print exactly two error lines, including with
      `unstable-backend-api` on.
- [ ] `RUSTDOCFLAGS="-D warnings" cargo doc` for every crate (**including macros
      and engine** — `ci.yml:373-374`; CONTRIBUTING omits both) and both backends.
- [ ] `cargo +nightly fmt --all -- --check`.
- [ ] MSRV 1.85.1 with the MSRV sets (default backend only); **plus the
      beta/nightly matrix legs** (`ci.yml:76-78`).
- [ ] **NEW — `cargo deny check licenses`** (`ci.yml:397`), alongside
      `cargo audit`. Revision 1 listed audit only.
- [ ] **Live-broker gate** — the full integration suite against the dev broker
      under EACH backend, plus `cargo run --example 004_hello_world_tls`. This is
      the gate that caught the WebSocket bug.
- [ ] **NEW — the examples job** (`ci.yml:436-439`): examples `000` and `001`
      against a live broker.

### Gate results, 2026-07-26 — GREEN

Everything in §6 ran and passed: guard on four configurations, five clippy
passes (including `--workspace --all-targets` at default features), nine test
invocations (core/root libs on both backends, root doc tests, `--workspace
--lib`, and the three engine legs), six doc builds under `-D warnings`, the
negative cases (`errors=2 guiding=2` on all eight no-backend configurations and
on both-backends), `cargo +nightly fmt --check`, `cargo deny check licenses`,
and `cargo audit` (7 allowed warnings: the four RUSTSEC entries in
`.cargo/audit.toml` plus unmaintained/unsound/yanked transitives — all known).

**Live-broker gate, both backends: 9 integration suites / 38 tests each, all
passing**, plus `004_hello_world_tls` end to end on 8883 and examples `000`/`001`
against the dev broker.

**Two failures in the first run were defects in the GATE HARNESS, not the repo,
and both are worth remembering:**

- The fork guard invocations omitted `--no-default-features`, so
  `check-feature-coverage.py` resolved the *default* backend into the set under
  test and correctly reported `backend-rumqttc` as present in a set declared
  exclusive of it. The script was right; the caller was wrong. **The fork guard
  is only meaningful with `--no-default-features`.**
- The negative cases counted errors from `cargo check --message-format short`,
  where a diagnostic line starts with the file path, so `grep "^error"` matched
  only the trailing "could not compile" and every case looked like `errors=1`.
  Under the default format the counts are the expected `2`. **Do not use
  `--message-format short` for the compile_error assertions.**

## 7. Package verification and dry-run

Publish order **engine → core → macros → root** (OQ-4 puts the engine back in).
`macros` no longer depends on `core`, so those two are independent; keeping core
first costs nothing and matches previous cycles.

- [ ] `cargo package -p mqtt-typed-client-core --locked`, inspect.
- [ ] `cargo package -p mqtt-typed-client-macros --locked`.
- [ ] `cargo package -p mqtt-typed-client --locked`.
- [ ] `cargo publish -p … --dry-run --locked` in order. A non-leaf dry-run
      failing because its dependency is not yet on crates.io is EXPECTED.
- [ ] Verify the packaged root manifest's docs.rs feature list (no
      `backend-rumqttc-next`, no `all-features`) **by extracting the fresh
      `.crate`** — see the stale-`target/package/` gotcha above.

### Packaging results, 2026-07-26

`cargo package --locked` succeeded and verified for **engine (20 files),
core (58 files) and macros (16 files)**. The **root crate cannot be packaged
until core 0.4.0 is on crates.io** — `failed to select a version for the
requirement mqtt-typed-client-core = "^0.4.0"`, which is the documented non-leaf
behaviour, not a defect. Its contents were checked with `--list` instead (§5).

Packaged manifests verified by extracting the fresh `.crate` files:

- core `0.4.0`, `rust-version = "1.85.1"`, docs.rs list intact and **without**
  `backend-rumqttc-next`; engine floor `0.2.0`; both fork crates present as
  renamed optional deps (`rumqttc_v4_next` / `package = "rumqttc-v4-next"`, and
  the v5 twin); **the macros dev-dep is stripped**, so the publish cycle that
  broke 0.2 cannot recur.
- macros `0.4.0`, single dependency edge `mqtt-topic-engine 0.2.0` — equal to
  core's floor, as §2 requires.
- engine `0.2.1`, and its packaged README contains **zero** `0.1.0` pins, which
  is the entire point of R3.

The only `cargo package` warnings are `spin 0.9.8` being yanked in the lockfile
— a transitive of `heapless`/`flume`, already covered by the audit allowlist.

## 8. 🔴 MANUAL — executed by the human, not by an agent

1. [ ] **`git push origin main`** (119+ commits). Nothing below happens first.
2. [ ] `cargo publish -p mqtt-topic-engine --locked` (docs-only 0.2.1, OQ-4);
       wait for the index.
3. [ ] `cargo publish -p mqtt-typed-client-core --locked`; wait for the index.
4. [ ] `cargo publish -p mqtt-typed-client-macros --locked`; wait for the index.
5. [ ] `cargo publish -p mqtt-typed-client --locked`.
6. [ ] Tags: `v0.4.0` on the release commit, `mqtt-topic-engine-v0.2.1` on R3,
       and **backfill `mqtt-topic-engine-v0.2.0` on `07f07d9`** (NOT `e21e446`
       — §0). Push all three.
7. [ ] Post-release: `https://docs.rs/crate/<name>/0.4.0/status.json` →
       `doc_status: true` for all three, plus engine 0.2.1. Worth repeating from 0.3, and more so
       now that the feature list is hand-written.
8. [ ] Announcement per the promo playbook — material lives in `_private/`, never
       in this repo, and does not lead with the fork backend.

---

## Open questions

**OQ-1 — DECIDED: remove them.** Was: do the deprecated `rumqttc-*` aliases get
removed in 0.4, as three shipped documents promise?
`Cargo.toml:142` says "Deprecated aliases (removed in 0.4)" and then
`Cargo.toml:144-148` defines all five. `README.md:399-400` — which is
`include_str!`'d into the crate docs — says they "will be removed in 0.4". The
frozen `CHANGELOG.md:246` `[0.3.0]` block says the same. They are also in no CI
or docs.rs feature list (`ci.yml:25` says so explicitly), so they ship untested.
Decision: **(a) remove them now**, as promised — a breaking change, which 0.4
already is. Commit R1 also reconciles the three documents (the `Cargo.toml`
comment goes away with the aliases; README and the frozen CHANGELOG line get
past-tense wording, and the removal is announced in `[0.4.0]` under Changed
(BREAKING) with the migration being "use the modern name").

**OQ-2 (CLOSE IT) — does `backend-rumqttc-next` belong in a released crate?**
Revision 1 posed this as open. It is not: the decision is already baked into
`README.md:405-427` (public feature table with an install snippet),
`CONTRIBUTING.md:72-95`, the `[Unreleased]` CHANGELOG entry, five fork-specific
CI legs, and `Cargo.toml:9-32`'s reasoning for pinning stable 0.33.3 *precisely
because* a published crate must not put a pre-release into downstream lockfiles.
Withdrawing it now means reverting five files and a CI job, not "not shipping a
feature". **Proceed: ship it, quietly.**

**OQ-3 — DECIDED: embed them (commit R2).** Was: do examples `011`–`016` and
`102` get `include_str!`'d into `src/lib.rs` before publish?
Today only `000`–`010` and `100` are embedded, so the rendered docs cover eleven
examples and omit the six that ARE the 0.4 story: RPC (`011`), v5 properties
(`012`), subscribe options (`013`), `$share` (`014`), `serve_shared` (`015`),
custom payload formats (`016`), plus the multi-serializer macro (`102`).
Meanwhile `README.md:227-244` and `examples/README.md:29-36` advertise them. So
0.4.0's docs.rs page would document the previous release's feature set.
Embed them, matching the existing pattern in `src/lib.rs:77-283`.

**OQ-4 — DECIDED: cut the docs-only `0.2.1` (commit R3).** Was: is the engine's
stale README on crates.io accepted, or does it justify a `0.2.1`? `mqtt-topic-engine/README.md` pins `mqtt-topic-engine = "0.1.0"` at
thirteen places and is `include_str!`'d into the engine's `lib.rs:3`, so docs.rs
for **0.2.0** currently tells readers to depend on 0.1.0. It is byte-identical to
what was published, so it cannot be fixed without a new version. A publish session
is open anyway, so it is cheap. Consequences, both accepted: a fourth publish,
and the engine goes FIRST in the order. Core's and macros' engine floors stay at
`0.2.0` — they do not need 0.2.1, and bumping a floor for no reason narrows
downstream resolution for nothing.

**OQ-5 — the release date** for the `[0.4.0] - <date>` headers and the tag. The
0.3 plan carried this as an explicit open question rather than a placeholder;
same here.

**OQ-6 — yank policy on a half-failed publish.** Mostly self-answering:
published versions are immutable, so the fix is a new patch version, not a yank.
The only genuinely open part is whether a broken intermediate gets yanked. Decide
in one line before starting §8.

**OQ-7 — 0.4.0 or 1.0?** The API has been through two de-leak cycles and the
backend seam now has a second implementation. Argument for staying at 0.4: the
ack axes are still unconsumable, so a shape change to `publish` is coming in 0.5
(`ROADMAP.md:35-60` keeps the ack track post-0.4 and backend-gated), and 1.0
would promise a stability the roadmap does not intend to keep.
