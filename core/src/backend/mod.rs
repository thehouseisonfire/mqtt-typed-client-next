//! Everything that knows about a concrete MQTT backend crate.
//!
//! The rule this module exists to enforce: **no backend crate type appears
//! outside `backend::*`**, in either direction. Neutral facade types
//! (`BackendEvent`, `RawMeta`, `SubscribeOptions`, `ConnectionOptions`, the
//! error enums) are defined in their own modules; the mappings between them and
//! the backend's wire types live here.
//!
//! One deliberate exception, documented where it is defined:
//! `BackendPollError` (defined in `backend::rumqttc::protocol`) carries the
//! backend's protocol-typed connection error across the facade so that
//! `establish_connection` can recover the broker's CONNACK reason code instead
//! of flattening it into an opaque `BackendError`.
//!
//! Sibling backend modules are free to duplicate each other. Unifying them
//! behind a macro or a shared generic would bake in the assumption that the
//! backends are alike, which is exactly what this abstraction exists to test.

// Selecting no backend must fail HERE, with an instruction, rather than as a
// cascade of "cannot find type `ActiveBackend`" further down.
//
// It does, and empirically even unresolved imports stay quiet — but NOT for the
// reason it first appears: resolution does run (the `unused_imports` warnings in
// this configuration prove it), and rustc simply suppresses resolution-error
// *reporting* once any error has been emitted. That is an implementation
// detail, not a language guarantee, which is why CI asserts the outcome instead
// of trusting it.
#[cfg(not(feature = "backend-rumqttc"))]
compile_error!(
	"no MQTT backend selected. Enable exactly one `backend-*` feature; today \
	 the only one is `backend-rumqttc`, which is on by default — so this \
	 means a `--no-default-features` build that did not name it. Add \
	 `--features backend-rumqttc`, or `features = [\"backend-rumqttc\"]` in \
	 Cargo.toml."
);

mod api;
mod capabilities;
mod event;
#[cfg(feature = "backend-rumqttc")]
pub(crate) mod rumqttc;

pub(crate) use self::api::{MqttBackend, MqttBackendFactory, MqttEventSource};
pub(crate) use self::capabilities::{Capabilities, Support, UnsupportedReason};
pub(crate) use self::event::{BackendEvent, DisconnectInitiator};

/// The backend this build selected. Exactly one, resolved at compile time —
/// `MqttClient` is NOT generic over it (that would thread a type parameter
/// through publisher, subscriber, RPC and the macros for no gain under the
/// one-backend-per-build rule).
#[cfg(feature = "backend-rumqttc")]
pub(crate) type ActiveBackend = self::rumqttc::protocol::RumqttcFactory;
/// The connected-client half of [`ActiveBackend`], as held by `MqttClient`,
/// the publishers, the connection handle and the routing actor.
#[cfg(feature = "backend-rumqttc")]
pub(crate) type ActiveClient = <ActiveBackend as MqttBackendFactory>::Client;
/// The event-loop half of [`ActiveBackend`], owned by the run task.
#[cfg(feature = "backend-rumqttc")]
pub(crate) type ActiveEvents = <ActiveBackend as MqttBackendFactory>::Events;

/// The rustls stack the active backend is built against, re-exported so a
/// caller can build a `ClientConfig` for `Transport::Tls(..)` without a
/// version-matched rustls dependency of their own.
///
/// Canonically re-exported at the crate root as `rustls`.
///
/// Deliberately NOT also gated on a backend feature, even though the path names
/// one: its consumers (`crate::rustls`, `RustlsClientConfig`, `TlsConfig`) are
/// gated on the transport feature alone, and adding a backend condition here
/// without adding it there is an unresolved import waiting for the second
/// backend. This line stays the single point where the active backend is
/// named; a second backend makes it a cfg branch, not six.
#[cfg(any(feature = "tls-rustls", feature = "tls-rustls-no-provider"))]
#[doc(hidden)]
pub use self::rumqttc::rustls;
/// SEMVER-EXEMPT raw backend access (`unstable-backend-api` feature).
///
/// Everything in this module may change with any backend change, without a
/// major version bump. See [`ConnectionOptions::backend_tweak`].
///
/// [`ConnectionOptions::backend_tweak`]: crate::client::connection_options::ConnectionOptions::backend_tweak
///
/// Same reasoning as [`rustls`] above: gated on its own feature only, because
/// `connection_options.rs` names `backend::unstable::BackendOptions` under
/// `unstable-backend-api` alone.
///
/// A re-export of the module, not a wrapper around `pub use …::*`. A glob out
/// of a `cfg`'d-out module is reported even when the no-backend
/// `compile_error!` has already fired, whereas this named form is suppressed
/// along with everything else — so the guiding error stays the only one.
#[cfg(feature = "unstable-backend-api")]
pub use self::rumqttc::unstable;
