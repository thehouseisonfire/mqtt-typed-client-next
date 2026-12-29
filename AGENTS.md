# Repository Guidelines

## Project Structure

- `src/lib.rs` re-exports the public API. Implement client behavior in
  `core/src/client/`, message routing in `core/src/routing/`, and broker
  adapters in `core/src/backend/`.
- `macros/` defines procedural macros such as `#[mqtt_topic]`.
  `mqtt-topic-engine/` handles topic patterns, matching, and routing.
- `tests/` contains integration suites. Find numbered demos in `examples/`,
  design notes in `docs/`, and local EMQX and Mosquitto brokers in `dev/`.

## Build and Run Locally

Run commands from the repository root. Use stable Rust for development.
The workspace minimum is Rust 1.89.0.

- `cargo build --workspace` builds all crates with default features.
- `bash dev/certs/generate-certs.sh` generates local TLS certificates once
  after cloning. Keep generated certificates and keys out of Git.
- `docker compose -f dev/docker-compose.yml up -d` starts EMQX.
- `cargo run --example 000_hello_world` demonstrates typed messaging.
  Set `MQTT_BROKER` to override the example’s broker URL.

The client always uses rumqttc-next for MQTT 3.1.1 and MQTT 5.
With `--no-default-features`, enable any serializers, macros and transports
you need. Use CI's explicit feature sets for workspace checks because
the topic engine's optional Paho integration requires a native library.

## Coding Style

Use hard tabs, and an 80-column width as configured in `rustfmt.toml`. Document
public APIs.

- `cargo fmt --all -- --check` matches CI’s formatting check.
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

For Mosquitto, run `docker compose -f dev/docker-compose.yml up -d --wait mosquitto`
and set `MQTT_BROKER_URL=mqtt://127.0.0.1:1884` for the same command.
For feature-gated tests, use the feature sets in `.github/workflows/ci.yml`.

## Commits and Pull Requests

Follow the Git history’s `type(scope): summary` pattern, such as
`fix(tls): handle missing certificates`. Omit the scope for broad changes.
Open a PR from a feature branch. Explain the behavior change, link relevant
issues, and list the tests and brokers exercised. Update documentation and
examples for new features and `CHANGELOG.md` for notable changes.
