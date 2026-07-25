//! Everything that knows about a concrete MQTT backend crate.
//!
//! The rule this module exists to enforce: **no backend crate type appears
//! outside `backend::*`**, in either direction. Neutral facade types
//! (`BackendEvent`, `RawMeta`, `SubscribeOptions`, `ConnectionOptions`, the
//! error enums) are defined in their own modules; the mappings between them and
//! the backend's wire types live here.
//!
//! One deliberate exception, documented where it is defined:
//! [`BackendPollError`](crate::client::protocol::BackendPollError) carries the
//! backend's protocol-typed connection error across the facade so that
//! `establish_connection` can recover the broker's CONNACK reason code instead
//! of flattening it into an opaque `BackendError`.
//!
//! Sibling backend modules are free to duplicate each other. Unifying them
//! behind a macro or a shared generic would bake in the assumption that the
//! backends are alike, which is exactly what this abstraction exists to test.

pub(crate) mod rumqttc;

/// The rustls stack the active backend is built against, re-exported so a
/// caller can build a `ClientConfig` for `Transport::Tls(..)` without a
/// version-matched rustls dependency of their own.
///
/// Canonically re-exported at the crate root as `rustls`.
#[cfg(any(feature = "tls-rustls", feature = "tls-rustls-no-provider"))]
#[doc(hidden)]
pub use self::rumqttc::rustls;

/// SEMVER-EXEMPT raw backend access (`unstable-backend-api` feature).
///
/// Everything in this module may change with any backend change, without a
/// major version bump. See [`ConnectionOptions::backend_tweak`].
///
/// [`ConnectionOptions::backend_tweak`]: crate::client::connection_options::ConnectionOptions::backend_tweak
#[cfg(feature = "unstable-backend-api")]
pub mod unstable {
	pub use super::rumqttc::unstable::*;
}
