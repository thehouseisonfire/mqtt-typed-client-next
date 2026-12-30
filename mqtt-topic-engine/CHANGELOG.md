# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

- `check_pattern_compatibility` accepts reordered named wildcards of the
  same kind. `format_topic_for` formats overrides using the original argument
  order. `format_topic` still uses the receiver's own wildcard order.

## [0.3.0-rc.1] - 2026-12-29

- `TopicRouter::unsubscribe` now reports when the last subscriber leaves a
  filter even if other filters remain active.

- **Breaking** — replaced the `rumqttc` feature with `rumqttc-next`.
  Use `.into()` in either direction for the QoS type shared by both protocols.

## [0.2.1] - 2026-07-26

Documentation only; no code change (the 0.2.1 source is identical to 0.2.0).

### Fixed
- The README — which is the crate's rendered front page on docs.rs — told
  readers to depend on `mqtt-topic-engine = "0.1.0"` in thirteen places,
  including in the 0.2.0 release. The snippets now pin `"0.2"`. Copying one of
  them on 0.2.0 got you a version without the MQTT §4.7.2/§4.7.3 conformance
  fixes that release exists for.

## [0.2.0] - 2026-07-12

Breaking release (behavior and API): MQTT §4.7.2/§4.7.3 conformance.

### Fixed
- **`$`-topic matching (MQTT §4.7.2).** A topic filter whose first level is a
  wildcard (`+`/`#`, including named `{id}`/`{id:#}`) no longer matches a topic
  name whose first level begins with `$` (the reserved `$SYS`/`$share` space). A
  literal first level (`$SYS/#`) still matches. This is an observable behavior
  change: a wildcard subscription that previously captured `$SYS/...` telemetry
  no longer does. A leading-wildcard match against a `$`-topic now returns
  `TopicMatchError::DollarTopicExclusion`.

### Added
- **Spec-accurate topic validation (MQTT §4.7.3).** `TopicPath` and
  `TopicPatternPath` now reject an empty topic or one containing the null
  character (U+0000) at construction, while accepting all other UTF-8 (spaces
  and the discouraged-but-legal U+0001..U+001F control range included).
- `QoS::to_rumqttc_v5` — convert to `rumqttc`'s MQTT 5 QoS type (behind the
  `rumqttc` feature).

### Changed (breaking)
- `TopicPath::new` is now fallible: `-> Result<Self, TopicPathError>`. Untrusted
  inbound topics are validated rather than routed blindly. Wrap call sites with
  `?`/`unwrap`.
- Added error variants: `TopicMatchError::{InvalidTopic, DollarTopicExclusion}`
  and `TopicPatternError::NullChar` (`TopicMatchError` / `TopicPatternError` are
  not `#[non_exhaustive]`, so exhaustive `match`es must add arms).

### Removed (breaking)
- Deleted `error::limits` (`MAX_TOPIC_DEPTH`, `MAX_SEGMENT_LENGTH`,
  `MAX_TOPIC_LENGTH`) and `error::validation` (`validate_topic_path`,
  `validate_pattern_for_subscription`). They were unused, and their limits and
  ASCII-only rule contradicted MQTT §4.7.3. If you relied on the constants,
  inline your own; the validators were no-ops on well-formed input.
- Dropped the now-orphaned `TopicMatcherError::{EmptyTopicPath, InvalidUtf8}`
  and `invalid_utf8()`.

## [0.1.2] - 2026-07-10

### Added
- `#[derive(Clone)]` on `TopicMatch` (cheap: one `Arc` bump + two inline-vec
  copies). Enables the by-value `topic`/`meta` codegen in `mqtt-typed-client`.

## [0.1.1] - 2026-07-01

### Documentation
- README now leads with a pointer to [`mqtt-typed-client`](https://crates.io/crates/mqtt-typed-client)
  as the recommended entry point (this crate is its routing core; use it standalone
  only when building your own MQTT layer). Docs-only release — no code changes.

## [0.1.0] - 2026-06-27

First standalone release of `mqtt-topic-engine`, the topic pattern matching and
routing engine extracted from [`mqtt-typed-client`](https://crates.io/crates/mqtt-typed-client).

### Added
- MQTT topic pattern parsing and validation: `TopicPatternPath`, `TopicPatternItem`
  (literals, `+` single-level and `#` multi-level wildcards), with named parameters.
- Topic matching: `TopicPath` / `TopicMatch` with positional and named parameter
  capture (`get_param`, `get_named_param`).
- `CacheStrategy` for tuning pattern-compilation caching, with an optional LRU
  cache behind the `lru-cache` feature.
- Subscription routing behind the `router` feature: `TopicRouter`, `SubscriptionId`,
  and the underlying `TopicMatcherNode` trie, tracking effective broker QoS.
- QoS type with conversions to/from `rumqttc`, `paho-mqtt`, and `ntex-mqtt` QoS
  types behind the respective `rumqttc` / `paho-mqtt` / `ntex-mqtt` features.
- `TopicPatternPath::try_match_str` — convenience wrapper that matches a topic
  given as a string (builds and shares the `TopicPath` for you); `try_match`
  remains for the hot path where one `Arc<TopicPath>` is reused across patterns.

### Documentation
- The crate-level docs now render the README, and the README's Rust examples are
  compiled as doctests (so they cannot silently drift from the API). Added
  worked examples for router QoS aggregation and resubscribe-after-reconnect.

### Features
- `default = ["router", "lru-cache"]`.
- `router` — subscription routing (`TopicRouter` and friends).
- `lru-cache` — LRU-backed pattern cache.
- `rumqttc` / `paho-mqtt` / `ntex-mqtt` — QoS interop with those client crates.
