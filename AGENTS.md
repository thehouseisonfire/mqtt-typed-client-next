# Repository Guidelines

## Project Structure

- `src/lib.rs` re-exports the public API. Implement client behavior in
  `core/src/client/`, message routing in `core/src/routing/`, and broker
  adapters in `core/src/backend/`.
- `macros/` defines procedural macros such as `#[mqtt_topic]`.
  `mqtt-topic-engine/` handles topic patterns, matching, and routing.
- `tests/` contains integration suites. Find numbered demos in `examples/`,
  design notes in `docs/`, and the local EMQX broker setup in `dev/`.

## Build and Run Locally

Run commands from the repository root. Use stable Rust for development.

- `cargo build --workspace` builds all crates with default features.
- `bash dev/certs/generate-certs.sh` generates local TLS certificates once
  after cloning. Keep generated certificates and keys out of Git.
- `docker compose -f dev/docker-compose.yml up -d` starts EMQX.
- `cargo run --example 000_hello_world` demonstrates typed messaging.
  Set `MQTT_BROKER` to override the example’s broker URL.

Enable exactly one `backend-*` feature. The default is `backend-rumqttc`.
Use `--no-default-features` when selecting another backend and explicitly
enable any serializers and macros you need. Avoid `--all-features` because
the backends are mutually exclusive.

## Coding Style

Use Rust 2024, hard tabs, and an 80-column width as configured in
`rustfmt.toml`. Use `snake_case` for modules and functions, `UpperCamelCase`
for types, and `SCREAMING_SNAKE_CASE` for constants. Document public APIs.

- `cargo +nightly fmt --all -- --check` matches CI’s formatting check.
- `cargo clippy --workspace --all-targets -- -D warnings` treats warnings as errors.

## Testing

Add unit tests beside the implementation with `#[test]` or `#[tokio::test]`.
Run them with `cargo test --workspace --lib`. Cover complex behavior in
`tests/<feature>_integration.rs` and name tests after the expected behavior.

Once EMQX accepts connections on `localhost:1883`, run the default suites
serially. Requiring the broker prevents silent skips.

```sh
MQTT_REQUIRE_BROKER=1 cargo test --tests -- --test-threads=1
```

Tests read `MQTT_BROKER_URL`. For feature-gated tests, use the explicit
feature sets in `.github/workflows/ci.yml`.

## Commits and Pull Requests

Follow the Git history’s `type(scope): summary` pattern, such as
`fix(tls): handle missing certificates`. Omit the scope for broad changes.
Open a PR from a feature branch. Explain the behavior change, link relevant
issues, and list the tests and backends exercised. Update documentation and
examples for new features and `CHANGELOG.md` for notable changes.
