//! The `mqtt5` backend (LabOverWire/mqtt-lib) — **EXPERIMENTAL PROOF OF
//! CONCEPT**, not a supported configuration.
//!
//! v0 speaks MQTT 5 only, plaintext only, and acknowledges inbound messages
//! automatically. It exists to answer one question that the two rumqttc-shaped
//! backends could not: **can a trustworthy disconnect signal be synthesized on
//! a backend that emits none?** See `docs/DESIGN_BACKEND_ABSTRACTION.md` §6 #1
//! and §9a, and `protocol::BackendEvents` for the answer this PoC produced.
//!
//! ## How this backend differs in KIND from the other two
//!
//! Both rumqttc backends hand the library a pollable event loop and let it
//! drive. mqtt5 does not have one to hand over: it delivers messages through
//! per-subscription callbacks and owns its own reader task. So:
//!
//! - **The event source is an mpsc receiver, not a borrowed loop.** Callbacks
//!   registered in [`MqttBackend::subscribe_raw`] forward into a channel that
//!   [`MqttEventSource::poll`] drains.
//! - **`Factory::connect` cannot connect.** The trait's `connect` is
//!   synchronous and returns both halves before any I/O; mqtt5's is `async` and
//!   performs the CONNECT. The gap is bridged by spawning the real connect and
//!   letting its outcome arrive as the first event, which is exactly what
//!   `establish_connection` already waits for.
//! - **Their reconnect is switched OFF** (`with_automatic_reconnect(false)`).
//!   Reconnect stays the library's, per DESIGN §6 #1 — not because mqtt5 fights
//!   us, but because delegating would give one backend two reconnect semantics
//!   depending on transport.
//!
//! Nothing here is shared with the sibling backends, on purpose: unifying them
//! would bake in the assumption that backends are alike, which is what this
//! abstraction exists to test.

pub(crate) mod error;
pub(crate) mod meta;
pub(crate) mod options;
pub(crate) mod protocol;
pub(crate) mod qos;

/// SEMVER-EXEMPT raw backend access (`unstable-backend-api` feature).
#[cfg(feature = "unstable-backend-api")]
pub mod unstable {
	/// The backend crate itself, version-matched to this library's build.
	pub use ::mqtt5;

	/// Mutable view of the raw backend options during facade conversion.
	///
	/// One variant, where the fork has two: mqtt5 carries both protocols in a
	/// single `ConnectOptions`. The shape of this module is itself part of what
	/// the escape hatch exempts from semver.
	#[non_exhaustive]
	pub enum BackendOptions<'a> {
		/// The backend's connect options, before the CONNECT is sent.
		Mqtt5(&'a mut ::mqtt5::types::ConnectOptions),
	}
}
