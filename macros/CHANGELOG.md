# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

This crate provides the procedural macros for
[`mqtt-typed-client`](https://github.com/thehouseisonfire/mqtt-typed-client-next). For the full,
user-facing changelog see the
[workspace CHANGELOG](https://github.com/thehouseisonfire/mqtt-typed-client-next/blob/main/CHANGELOG.md).

## [Unreleased]

- Generated subscribers extract fields by name. Custom publishers and
  Last Wills map arguments from declaration order to the runtime pattern.

## [0.5.0-rc.1] - 2026-12-29

- Generated RPC calls share one deadline across publishing and reply waiting.
- The default binary serializer is now Wincode. Rust 1.89.0 is required.

## [0.4.0] - 2026-07-26

### Added
- **RPC codegen for `response = Type`.** `#[mqtt_topic("...", response = Reply)]`
  generates the typed caller/responder surface — `call` / `call_with`,
  `responder` / `responder_shared`, and the push form `serve` / `serve_with` /
  `serve_shared` — on both the typed-client facade and the static layer.
  `response =` suppresses the plain publish/subscribe surface by default (a
  plain publish would omit correlation); the `publisher` / `subscriber` flags
  re-add each side.
- The typed-client facade is now generated for topics that override the
  serializer (`serializer = S`); previously such topics got only the static
  methods.
- The attribute parser was rewritten to a custom `Parse`, so `serializer =`
  accepts a full type (`Foo<Bar>`), not only a simple path.

### Fixed
- Topic parameters that collide with generated argument names are now rejected
  at expansion instead of producing a confusing error inside generated code.
- The generated `serve` glue names its generics `__H` / `__Fut` so it cannot
  capture a user type of the same name.

### Changed
- **This crate no longer depends on `mqtt-typed-client-core`** — it depends on
  `mqtt-topic-engine` directly. The only compile-time types it needed from core
  were engine re-exports, and the core edge would have dragged a backend into
  the proc-macro host graph, where a mutually exclusive backend feature cannot
  be selected. Invisible in the generated code; visible in `cargo tree`.
- Edition 2024 (MSRV stays 1.85.1).

## [0.3.0] - 2026-07-10

### Added
- `MessageMeta` support in `#[mqtt_topic]`: structs may declare optional `meta`
  and `topic` fields; codegen accepts either the bare type (`MessageMeta` /
  `TopicMatch`, handed to you owned) or the shared `Arc<...>` (zero-copy).

### Changed
- `payload` / `topic` / `meta` are now reserved field names: using one as a
  `{...}` wildcard while also declaring the same-named field is a compile error
  (a `{meta}` wildcard with no `meta` field still compiles as a plain parameter).
  Generated `from_mqtt_message` impls now thread the `meta: Arc<MessageMeta>`
  argument automatically.

## [0.2.0] - 2026-06-27

### Added
- Per-topic serializer override via the `mqtt_topic` attribute:
  `#[mqtt_topic("...", serializer = JsonSerializer)]`. The error message now
  guides generic serializers toward a type alias.

### Changed
- Internal: deduplicated the serializer code generation paths (no public API change).

## [0.1.0] - 2025-07-27

- Initial release (published as part of `mqtt-typed-client` 0.1.0).
