//! The two protocol crates share packet primitives and TLS configuration.
//! Each has its own client, event loop and transport type.

pub(crate) mod disconnect;
pub(crate) mod error;
pub(crate) mod grant;
pub(crate) mod meta;
pub(crate) mod options;
pub(crate) mod protocol;
pub(crate) mod publishes;
pub(crate) mod subscriptions;

/// Both protocol crates use the same rustls stack.
#[cfg(any(feature = "tls-rustls", feature = "tls-rustls-no-provider"))]
pub use ::rumqttc_v5_next::tokio_rustls::rustls;

/// SEMVER-EXEMPT raw access to this backend's option types.
#[cfg(feature = "unstable-backend-api")]
pub mod unstable {
	/// The backend crates themselves, version-matched to this library's build.
	pub use {::rumqttc_v4_next, ::rumqttc_v5_next};

	/// Mutable view of the raw backend options during facade conversion.
	///
	/// `#[non_exhaustive]` so further variants can arrive additively.
	#[non_exhaustive]
	pub enum BackendOptions<'a> {
		/// MQTT 3.1.1 backend options
		V4(&'a mut ::rumqttc_v4_next::MqttOptions),
		/// MQTT 5 backend options
		V5(&'a mut ::rumqttc_v5_next::MqttOptions),
	}
}
