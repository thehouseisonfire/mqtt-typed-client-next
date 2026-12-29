# Contributing to mqtt_typed_client

Thank you for your interest in contributing to mqtt_typed_client! We welcome contributions from everyone.

## Code of Conduct

This project adheres to the Rust [Code of Conduct](https://www.rust-lang.org/policies/code-of-conduct). 
By participating, you are expected to uphold this code.

## How to Contribute

### Reporting Bugs

Before creating a bug report, please:
1. Check the existing issues to see if the bug has already been reported
2. Update to the latest version to see if the issue persists

When creating a bug report, please include:
- A clear and descriptive title
- Steps to reproduce the behavior
- Expected behavior vs actual behavior
- Your environment (OS, Rust version, dependency versions)
- Minimal code example that demonstrates the issue

### Suggesting Features

Feature requests are welcome! Please:
1. Check existing issues to avoid duplicates
2. Clearly describe the feature and its use case
3. Explain why this feature would be beneficial to other users

### Pull Requests

1. **Fork** the repository
2. **Create** a feature branch: `git checkout -b feature/my-new-feature`
3. **Make** your changes
4. **Add tests** for new functionality
5. **Run tests**: `cargo test --all`
6. **Run clippy**: `cargo clippy --workspace --all-targets -- -D warnings` (see
   "Feature sets" below for the runs that cover the non-default features)
7. **Format code**: `cargo fmt --all`
8. **Commit** your changes: `git commit -am 'Add some feature'`
9. **Push** to the branch: `git push origin feature/my-new-feature`
10. **Submit** a pull request

### Development Setup

Use stable Rust for building, testing and formatting. CI also checks beta,
nightly and the minimum supported Rust version. For live tests, follow the
[EMQX and Mosquitto instructions](dev/README.md).

```bash
# Clone the repository
git clone https://github.com/holovskyi/mqtt-typed-client.git
cd mqtt-typed-client

# Run tests
cargo test --all

# Run examples
cargo run --example 000_hello_world

# Check formatting and linting
cargo fmt --all
cargo clippy --workspace --all-targets -- -D warnings
```

#### Feature sets

Do not use `--all-features`. It enables the topic engine's `paho-mqtt` feature,
which links a native C library, and the two MQTT backends are mutually exclusive,
so "all features" is not a buildable configuration. Exactly one `backend-*`
feature must be enabled; a build with none, or with both, fails with an error
saying which and how to fix it.

The two backends are:

- **`backend-rumqttc`** — upstream `rumqttc`. On by default, and what docs.rs
  builds.
- **`backend-rumqttc-next`** — the `thehouseisonfire` fork
  (`rumqttc-v4-next` / `rumqttc-v5-next`). Experimental. Use
  `--no-default-features` and list the serializers and macros you need.

CI exercises both backends on Rust 1.89.0 (the workspace minimum), stable,
beta and nightly. The explicit feature sets in `.github/workflows/ci.yml`
are checked by `scripts/check-feature-coverage.py`. It checks that every
example and integration suite has its required features and keeps the
default backend's feature lists in sync with docs.rs.

To reproduce the CI feature run locally (use `python3` or `python`, whichever
your platform provides):

```bash
FULL="backend-rumqttc,macros,wincode,json,messagepack,cbor,postcard,protobuf,ron,flexbuffers,\
websocket,tls-rustls,tls-rustls-no-provider,tls-native,proxy,unstable-backend-api"
CORE="backend-rumqttc,wincode-serializer,json,messagepack,cbor,postcard,protobuf,ron,flexbuffers,\
websocket,tls-rustls,tls-rustls-no-provider,tls-native,proxy,unstable-backend-api"

python scripts/check-feature-coverage.py -p mqtt-typed-client \
    --features "$FULL" --forwards-to mqtt-typed-client-core="$CORE"
python scripts/check-feature-coverage.py -p mqtt-typed-client-core --features "$CORE"

cargo clippy --workspace --all-targets -- -D warnings
cargo clippy -p mqtt-typed-client      --all-targets --features "$FULL" -- -D warnings
cargo clippy -p mqtt-typed-client-core --all-targets --features "$CORE" -- -D warnings

cargo test --workspace --lib
cargo test -p mqtt-typed-client      --features "$FULL" --lib
cargo test -p mqtt-typed-client      --features "$FULL" --doc
cargo test -p mqtt-typed-client-core --features "$CORE" --lib
cargo test -p mqtt-typed-client-core --features "$CORE" --doc

RUSTDOCFLAGS="-D warnings" cargo doc --no-deps -p mqtt-typed-client      --features "$FULL"
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps -p mqtt-typed-client-core --features "$CORE"
```

For the fork backend, run the same checks with defaults disabled.

```bash
FORK="backend-rumqttc-next,macros,wincode,json,messagepack,cbor,postcard,protobuf,ron,flexbuffers,\
websocket,tls-rustls,tls-rustls-no-provider,tls-native,proxy,unstable-backend-api"
FORK_CORE="backend-rumqttc-next,wincode-serializer,json,messagepack,cbor,postcard,protobuf,ron,flexbuffers,\
websocket,tls-rustls,tls-rustls-no-provider,tls-native,proxy,unstable-backend-api"

python scripts/check-feature-coverage.py -p mqtt-typed-client --no-default-features \
    --features "$FORK" --skip-docs-rs --exclusive backend-rumqttc \
    --forwards-to mqtt-typed-client-core="$FORK_CORE"
python scripts/check-feature-coverage.py -p mqtt-typed-client-core --no-default-features \
    --features "$FORK_CORE" --skip-docs-rs --exclusive backend-rumqttc

cargo clippy -p mqtt-typed-client      --all-targets --no-default-features --features "$FORK"      -- -D warnings
cargo clippy -p mqtt-typed-client-core --all-targets --no-default-features --features "$FORK_CORE" -- -D warnings

cargo test -p mqtt-typed-client-core --no-default-features --features "$FORK_CORE" --lib
cargo test -p mqtt-typed-client      --no-default-features --features "$FORK"      --lib
cargo test -p mqtt-typed-client      --no-default-features --features "$FORK"      --doc

RUSTDOCFLAGS="-D warnings" cargo doc --no-deps -p mqtt-typed-client-core \
    --no-default-features --features "$FORK_CORE"
```

Both negative cases are asserted in CI and are worth reproducing after touching
`core/src/backend/mod.rs` — each must print exactly two `error` lines, ours plus
cargo's summary:

```bash
cargo check -p mqtt-typed-client-core --no-default-features            # no backend
cargo check -p mqtt-typed-client-core --features backend-rumqttc,backend-rumqttc-next
```

### Testing

- Write tests for new functionality
- Ensure all existing tests pass
- Include integration tests for complex features
- Test with different MQTT brokers if possible
- Reconnect / fault-injection tests (deterministic network faults via
  `turmoil`) are planned — see [issue #3](https://github.com/holovskyi/mqtt-typed-client/issues/3).
  Run instructions will land here once the harness exists.

### Documentation

- Update documentation for new features
- Add examples for complex functionality
- Ensure all public APIs are documented
- Update CHANGELOG.md for notable changes

### Code Style

- Follow Rust standard formatting (`cargo fmt`)
- Address all clippy warnings
- Use descriptive variable and function names
- Add comments for complex logic

## Project Structure

```
mqtt-typed-client/
├── src/
│   └── lib.rs          # Main library entry
├── core/
│   ├── src/
│   │   ├── client/          # High-level client API
│   │   ├── routing/         # Message routing system
│   │   ├── topic/           # Topic pattern handling
│   │   ├── structured/      # Structured subscribers
│   │   └── lib.rs          # Core library entry
│   └── Cargo.toml
├── macros/             # Procedural macros
│   ├── src/
│   └── Cargo.toml
├── examples/           # Usage examples
└── docs/              # Additional documentation
```

## Questions?

Feel free to open an issue for any questions about contributing!

## License

By contributing, you agree that your contributions will be licensed under the same license as the project (MIT OR Apache-2.0).
