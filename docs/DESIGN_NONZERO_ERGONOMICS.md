# DESIGN: count-knob ergonomics (`usize` + panic-on-0, `NonZeroUsize` stays internal)

Status: APPROVED (maintainer, 2026-07-12). Pre-release on `main` — breaking these
signatures is FREE now, costs a major bump after the v5 launch. **Do before the
release cut.** Fable-designed; this is the executable spec.

## Problem

Builder methods taking a "non-zero count" force runtime ceremony at every literal
call site: `.concurrency_limit(NonZeroUsize::new(2).expect("2 is non-zero"))`.
Stable Rust has no NonZero literal, so the caller pays `.expect()`/`.unwrap()` for
a compile-time-obvious fact. Reads badly, creates friction.

## Decision

**Public builder methods take `usize` and panic on 0 with a named message;
internal fields/struct-literals keep `NonZeroUsize`; add `.sequential()`.**

"Parse, don't validate" — the invariant still lives in the type, just established
one layer earlier (at the API edge), because stable Rust has no dependent-literal
types to push it to the caller's compile time. This is the pragmatic compromise.

```rust
/// # Panics
/// Panics if `limit` is 0.
pub fn concurrency_limit(mut self, limit: usize) -> Self {
    self.opts.concurrency_limit =
        NonZeroUsize::new(limit).expect("concurrency_limit must be > 0");
    self
}

/// Strictly sequential, accept-ordered service (`concurrency_limit(1)`).
pub fn sequential(self) -> Self { self.concurrency_limit(1) }
```

Reads as: `.concurrency_limit(2)`, `.response_channel_capacity(2048)`,
`.with_channel_capacity(1000)`, `.sequential()`.

### Why this wins ergonomics×safety

- **Ergonomics:** bare literals, no `NonZeroUsize` import, no `.expect(..)`.
- **Safety is *better* than today:** 0 fails loudly + deterministically at
  config-construction time. Today 0 gives a silent semaphore **deadlock**
  (concurrency) or a later, worse-worded tokio panic (channel capacity). Nothing
  is silently rewritten (rejected: clamp-0→1, and 0-as-sentinel).
- **Precedent:** `tokio::mpsc::channel` — the sink these feed — panics on 0; the
  ecosystem already holds this contract.
- **Panic, not `Result`:** the crate reserves fallible builder steps for *data*
  errors (`.shared(group)` → `Result`, group names are deployment data). A count
  literal is programmer input; panic is the right register (matches the existing
  `topic_cache_size` usize edge).

### Rejected alternatives (why)

- Named aliases only (`.sequential()`): necessary, not sufficient (no help for N).
- Clamp 0→1 / 0-as-sentinel: silent rewrite of an almost-always-bug; footgun.
- `impl TryInto<NonZeroUsize>`: bare literal `.concurrency_limit(2)` does NOT
  compile — integer fallback picks `i32`, no `TryInto<NonZeroUsize>`. Self-defeating.
- `nz!` macro / `nonzero_lit` dep / const-generic `of::<2>()`: compile-time-perfect
  but export a macro/dep/odd-syntax users must learn for one crate's builders.
- `debug_assert!` on 0: worst — silent 0-permit deadlock in release. Hard reject.

## Concrete changes (the executable checklist)

1. **`usize` + `expect` + `# Panics` docs** on:
   - `ServeOptionsBuilder::concurrency_limit` (`core/src/client/rpc/options.rs:245`)
     + add `ServeOptionsBuilder::sequential()`.
   - `RpcOptionsBuilder::response_channel_capacity` (`options.rs:86`).
   - `SubscriptionBuilder::with_channel_capacity` (`subscription_builder.rs:215`).
2. **Keep `NonZeroUsize`** on `SubscriptionConfig::channel_capacity` public FIELD
   (`subscription_manager.rs:87`) — struct-literal construction should keep the
   typed invariant; the builder is the ergonomic path.
3. **Consistency cleanup:** validate `command_channel_capacity` /
   `unsubscribe_channel_capacity` (`config.rs:121,145`, currently unvalidated
   `usize` → 0 panics deep in tokio at connect) → `ConfigurationValue` error at
   connect, alongside the existing `topic_cache_size` check
   (`async_client.rs:70-76`).
4. **Tests/docs:** drop `NonZeroUsize::new(1).unwrap()` noise —
   `tests/rpc_serve_core.rs:197`, `tests/rpc_serve_integration.rs:269` → `.sequential()`.
   Internal `expect("N is non-zero")` defaults may become `NonZeroUsize::MIN` where
   the value is 1, or stay (const-evaluated anyway).
5. **Do NOT touch `mqtt-topic-engine`** — released standalone (semver not free
   there); `CacheStrategy::Lru(NonZeroUsize)` is a data variant, and
   `CacheStrategy::new(usize)` with `0 = NoCache` is already the ergonomic front door.
6. **`with_max_parked_messages(usize)`** (`subscription_builder.rs:230`) stays as-is
   — 0 is meaningful there ("never park, drop immediately"), already on the
   right convention.

## Survey (0-semantics per site, for reference)

| Site | 0 means |
|---|---|
| `ServeOptionsBuilder::concurrency_limit` | 0-permit `Semaphore` → serve loop **hangs forever silently** (real hazard) |
| `RpcOptionsBuilder::response_channel_capacity` | → `mpsc::channel(0)` → tokio **panics** ("buffer > 0") later, worse message |
| `SubscriptionBuilder::with_channel_capacity` | same tokio-mpsc sink |
| `SubscriptionConfig::channel_capacity` (field) | same |
| `config.rs command_/unsubscribe_channel_capacity` (usize, unvalidated) | 0 panics deep in tokio at connect (latent papercut) |
| `with_max_parked_messages(usize)` | 0 = "drop immediately" — legitimate, keep |
