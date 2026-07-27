//! The upstream `rumqttc` backend: a runtime enum over the crate's v4 and v5
//! stacks.
//!
//! Paths into the backend crate are always spelled `::rumqttc::…` so they are
//! never confused with this module.

pub(crate) mod disconnect;
pub(crate) mod error;
pub(crate) mod grant;
pub(crate) mod meta;
pub(crate) mod options;
pub(crate) mod protocol;
pub(crate) mod qos;

#[cfg(any(feature = "tls-rustls", feature = "tls-rustls-no-provider"))]
pub use ::rumqttc::tokio_rustls::rustls;

/// SEMVER-EXEMPT raw access to this backend's option types.
#[cfg(feature = "unstable-backend-api")]
pub mod unstable {
	/// The backend crate itself, version-matched to this library's build.
	pub use ::rumqttc;

	/// Mutable view of the raw backend options during facade conversion.
	///
	/// `#[non_exhaustive]` so further variants can arrive additively.
	#[non_exhaustive]
	pub enum BackendOptions<'a> {
		/// MQTT 3.1.1 backend options
		V4(&'a mut ::rumqttc::MqttOptions),
		/// MQTT 5 backend options
		V5(&'a mut ::rumqttc::v5::MqttOptions),
	}
}
