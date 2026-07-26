# `docs/` — what is here

Repo-only working documents. Everything except
[COMPARISON_WITH_RUMQTTC.md](./COMPARISON_WITH_RUMQTTC.md) is excluded from the
published crate (see `exclude` in the root `Cargo.toml`); that one file is
`include_str!`-embedded as the `comparison` module doc, so it ships.

Contributor-facing instructions are **not** here — they are in
[`CONTRIBUTING.md`](../CONTRIBUTING.md) at the repo root.

## Live

| Document | What it is |
|---|---|
| [ROADMAP.md](./ROADMAP.md) | The long-term vision, grouped by theme rather than by version. |
| [ROADMAP_v5.md](./ROADMAP_v5.md) | The MQTT 5 line: what shipped in 0.4.0, and the remaining v5 backlog. Linked from the public README. |
| [DESIGN_BACKEND_ABSTRACTION.md](./DESIGN_BACKEND_ABSTRACTION.md) | The pluggable-backend track. **§11 is the entry point for the next step** (§5 step 2, the mqtt5 adapter). |
| [FUTURE_WORK_RESEARCH.md](./FUTURE_WORK_RESEARCH.md) | Deep-dive research behind several roadmap items: v5, ack correlation, `no_std`. |
| [COMPARISON_WITH_RUMQTTC.md](./COMPARISON_WITH_RUMQTTC.md) | Published as crate documentation. Edits to it are user-visible. |

**Design records for shipped features.** These describe API shapes that are now
semver-frozen, so their constraints stay binding even though the work is done:
[DESIGN_RPC.md](./DESIGN_RPC.md),
[DESIGN_RPC_SERVE.md](./DESIGN_RPC_SERVE.md),
[DESIGN_RPC_SERVE_USAGE_NOTES.md](./DESIGN_RPC_SERVE_USAGE_NOTES.md),
[DESIGN_SHARED_SUBS.md](./DESIGN_SHARED_SUBS.md),
[DESIGN_SUBSCRIBE_OPTIONS.md](./DESIGN_SUBSCRIBE_OPTIONS.md),
[DESIGN_NONZERO_ERGONOMICS.md](./DESIGN_NONZERO_ERGONOMICS.md).

[research/](./research/) holds dated point-in-time investigations (the client
library landscape, the mqtt5 crate evaluation, the rumqttc-next audit, the
dual-protocol API design). They are snapshots, not maintained documents.

## Archive

[archive/](./archive/) holds the step-by-step plans of finished work — the 0.3
and 0.4 release cycles, RPC, `serve`, shared subscriptions, and the backend-trait
extraction. Each opens with a banner saying what shipped and when.

They are kept because the plan text records *why* a shape was chosen, and several
are cited from live files: `Cargo.toml`, `.github/workflows/ci.yml` and
`scripts/check-feature-coverage.py` all point at `archive/PLAN_BACKEND_TRAIT.md`
for the feature-set and fork-pin rationale.

Do not treat their bodies as current state — **the banner is the only part
guaranteed to be true today.** In particular, several archived plans cite
`ROADMAP_v5.md` section numbers (§3c, §3d, §4b) that the 2026-07-26 rewrite
renumbered, and at least one (`PLAN_0.4_FOUNDATION.md`) shows a type that
changed before release.
