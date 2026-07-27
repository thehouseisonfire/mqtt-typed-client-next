//! Everything that knows about a concrete MQTT backend crate.
//!
//! The rule this module exists to enforce: **no backend crate type appears
//! outside `backend::*`**, in either direction. Neutral facade types
//! (`BackendEvent`, `RawMeta`, `SubscribeOptions`, `ConnectionOptions`, the
//! error enums) are defined in their own modules; the mappings between them and
//! the backend's wire types live here.
//!
//! One deliberate exception, documented where it is defined: `BackendPollError`
//! (defined in each backend's `protocol` module) carries the backend's
//! protocol-typed connection error across the facade so that
//! `establish_connection` can recover the broker's CONNACK reason code instead
//! of flattening it into an opaque `BackendError`.
//!
//! Sibling backend modules are free to duplicate each other. Unifying them
//! behind a macro or a shared generic would bake in the assumption that the
//! backends are alike, which is exactly what this abstraction exists to test.
//!
//! The conversions inside each backend module are **free functions**, never
//! inherent methods on the neutral facade types: those types are crate-local, so
//! two backends spelling the same `impl ConnectReasonCode { fn from_v5(..) }`
//! would be duplicate definitions (E0592), and the cascade would bury the
//! guiding error below.

// Selecting no backend, or more than one, must fail HERE, with an instruction,
// rather than as a cascade of "cannot find type `ActiveBackend`" further down.
//
// It does, and empirically even unresolved imports stay quiet — but NOT for the
// reason it first appears: resolution does run (the `unused_imports` warnings in
// this configuration prove it), and rustc simply suppresses resolution-error
// *reporting* once any error has been emitted. That is an implementation
// detail, not a language guarantee, which is why CI asserts the outcome instead
// of trusting it.
#[cfg(not(any(
	feature = "backend-rumqttc",
	feature = "backend-rumqttc-next",
	feature = "backend-mqtt5"
)))]
compile_error!(
	"no MQTT backend selected. Enable exactly one `backend-*` feature: \
	 `backend-rumqttc` (default, upstream rumqttc) or `backend-rumqttc-next` \
	 (experimental fork, needs Rust 1.89+). Seeing this means a \
	 `--no-default-features` build that did not name one. Add `--features \
	 backend-rumqttc`, or `features = [\"backend-rumqttc\"]` in Cargo.toml."
);

// CI asserts on both messages above and below — it greps for "Enable exactly
// one `backend-*` feature" and "Exactly one `backend-*` feature may be enabled"
// respectively. Rewording those two clauses means editing
// `.github/workflows/ci.yml` in the same commit; the opening sentence is free
// to change, which is why the assertion no longer matches it.
//
// Pairwise rather than a count, because `cfg` has no arithmetic. Three backends
// mean three pairs; a fourth would mean six, at which point this wants a build
// script instead. The message stays the same for every pair: the cause is nearly
// always the default feature being left on.
#[cfg(any(
	all(feature = "backend-rumqttc", feature = "backend-rumqttc-next"),
	all(feature = "backend-rumqttc", feature = "backend-mqtt5"),
	all(feature = "backend-rumqttc-next", feature = "backend-mqtt5")
))]
compile_error!(
	"more than one MQTT backend selected. Exactly one `backend-*` feature may \
	 be enabled, and `backend-rumqttc` is ON BY DEFAULT — so adding another \
	 on top of the defaults is what usually causes this. Select a non-default \
	 backend with `default-features = false` plus the features you still \
	 want, e.g. `features = [\"backend-rumqttc-next\", \"macros\", \
	 \"json\"]`. Note that Cargo features are additive across a dependency \
	 graph: if anything else in your build asks for `backend-rumqttc`, both \
	 end up enabled."
);

// The mqtt5 PoC has no TLS, and this is where saying so is cheap. `active` must
// supply a `rustls` re-export whenever a `tls-rustls*` feature is on (see the
// re-export near the bottom of this file), and mqtt5 exposes no rustls of its
// own to re-export — it accepts PEM/DER bytes only, with `build_tls_config`
// private. Without this the combination fails as an unresolved import pointing
// at a line that explains nothing.
//
// `TlsConfig::Pem` (landed) removes the *representability* half of that: PEM
// bytes are what mqtt5's `set_tls_config` takes. Two gaps found while reviewing
// it, both belonging to the mqtt5-TLS step rather than this one:
//
//   - `set_tls_config(cert, key, ca)` has NO ALPN parameter. Carrying ALPN means
//     `connect_with_tls_and_options`, whose config struct leads with a
//     `SocketAddr` — the adapter would have to resolve DNS itself.
//   - it swallows malformed PEM (logs, returns, stores nothing), so a bad CA
//     silently falls back to system roots instead of failing the connect. Ours
//     is registered as W2-E in `docs/EXTERNAL_ISSUES.md`.
//
// So this stays a compile error, and lifting it means the re-export above plus a
// lowering that answers both. See DESIGN §8 #4.
#[cfg(all(
	feature = "backend-mqtt5",
	any(
		feature = "tls-rustls",
		feature = "tls-rustls-no-provider",
		feature = "tls-native"
	)
))]
compile_error!(
	"`backend-mqtt5` does not support TLS yet. It is an experimental proof of \
	 concept: MQTT 5 only, plaintext only, auto-ack. PEM bytes are what mqtt5 \
	 accepts, so `TlsConfig::Pem` is the likely shape, but the lowering is \
	 unwritten and its ALPN path is unresolved. Drop the `tls-*` features for \
	 this backend, or use `backend-rumqttc`."
);

mod api;
mod capabilities;
mod event;
// In the both-backends configuration — which the `compile_error!` above has
// ALREADY rejected — compile only the first backend. Every cross-backend
// collision then simply cannot arise, and the guiding error stays the only
// error.
//
// This is not a priority order between backends; it is a tie-break that never
// runs in a valid build. It has to live at the MODULE declaration rather than
// only on the `active` binding below, because the collisions are not limited to
// that binding: `ConnectionOptions`' tweak callback is typed against
// `crate::backend::unstable::BackendOptions`, i.e. against whichever backend
// `active` resolves to, so with both features on the OTHER backend's options
// lowering fails with E0308 — two extra errors, found by review after the first
// attempt gated only the binding.
#[cfg(all(
	feature = "backend-mqtt5",
	not(any(feature = "backend-rumqttc", feature = "backend-rumqttc-next"))
))]
pub(crate) mod mqtt5;
#[cfg(feature = "backend-rumqttc")]
pub(crate) mod rumqttc;
#[cfg(all(feature = "backend-rumqttc-next", not(feature = "backend-rumqttc")))]
pub(crate) mod rumqttc_next;

pub(crate) use self::api::{MqttBackend, MqttBackendFactory, MqttEventSource};
pub(crate) use self::capabilities::{Capabilities, Support, UnsupportedReason};
pub(crate) use self::event::{BackendEvent, DisconnectInitiator};
#[cfg(all(
	feature = "backend-mqtt5",
	not(any(feature = "backend-rumqttc", feature = "backend-rumqttc-next"))
))]
use self::mqtt5 as active;
// The ONE place a backend is named. Everything below says `active::…` with no
// `cfg` of its own, so adding a backend touches the declarations above and these
// two lines rather than every alias and re-export.
//
// The conditions MIRROR the module gates above and must keep mirroring them: an
// unconditional second `use` would be E0252 (name defined twice) in the
// both-backends configuration, and a `use` of a module that the gate above left
// out would be E0432.
#[cfg(feature = "backend-rumqttc")]
use self::rumqttc as active;
#[cfg(all(
	feature = "backend-rumqttc-next",
	not(feature = "backend-rumqttc")
))]
use self::rumqttc_next as active;

/// The backend this build selected. Exactly one, resolved at compile time —
/// `MqttClient` is NOT generic over it (that would thread a type parameter
/// through publisher, subscriber, RPC and the macros for no gain under the
/// one-backend-per-build rule).
pub(crate) type ActiveBackend = self::active::protocol::Factory;
/// The connected-client half of [`ActiveBackend`], as held by `MqttClient`,
/// the publishers, the connection handle and the routing actor.
pub(crate) type ActiveClient = <ActiveBackend as MqttBackendFactory>::Client;
/// The event-loop half of [`ActiveBackend`], owned by the run task.
pub(crate) type ActiveEvents = <ActiveBackend as MqttBackendFactory>::Events;

/// The rustls stack the active backend is built against, re-exported so a
/// caller can build a `ClientConfig` for `Transport::Tls(..)` without a
/// version-matched rustls dependency of their own.
///
/// Canonically re-exported at the crate root as `rustls`.
///
/// Deliberately NOT also gated on a backend feature: its consumers
/// (`crate::rustls`, `RustlsClientConfig`, `TlsConfig`) are gated on the
/// transport feature alone, and adding a backend condition here without adding
/// it there is an unresolved import waiting to happen.
#[cfg(any(feature = "tls-rustls", feature = "tls-rustls-no-provider"))]
#[doc(hidden)]
pub use self::active::rustls;
/// SEMVER-EXEMPT raw backend access (`unstable-backend-api` feature).
///
/// Everything in this module may change with any backend change, without a
/// major version bump — including its shape: the fork backend splits the
/// protocols across two crates, so it re-exports two. See
/// [`ConnectionOptions::backend_tweak`].
///
/// [`ConnectionOptions::backend_tweak`]: crate::client::connection_options::ConnectionOptions::backend_tweak
///
/// A re-export of the module, not a wrapper around `pub use …::*`. A glob out
/// of a `cfg`'d-out module is reported even when the no-backend
/// `compile_error!` has already fired, whereas this named form is suppressed
/// along with everything else — so the guiding error stays the only one.
#[cfg(feature = "unstable-backend-api")]
pub use self::active::unstable;
