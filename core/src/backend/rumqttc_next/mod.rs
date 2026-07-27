//! The `thehouseisonfire/rumqtt` fork backend (`rumqttc-v4-next` /
//! `rumqttc-v5-next` 0.33.3), behind `backend-rumqttc-next`.
//!
//! Sibling of [`super::rumqttc`] and deliberately allowed to duplicate it
//! (PLAN §2.1): the premise of the two-backend exercise is that the backends
//! differ, so unifying them behind a macro or a shared generic now would bake in
//! the assumption the exercise exists to test.
//!
//! Where it actually differs from upstream, all of it structural rather than
//! cosmetic:
//!
//! - **Two crates, not one.** Upstream ships v4 and v5 in a single crate, so its
//!   backend is a plain runtime enum. The fork splits them, so this backend
//!   depends on two crates that share only `rumqttc-core` / `mqttbytes-core`.
//! - **`QoS` is unified** in `mqttbytes-core`, so one pair of conversions serves
//!   both protocols — where upstream needs two, because its v4 and v5 `QoS` are
//!   distinct enums. The engine's `From<v4 QoS>` / `From<v5 QoS>` pair would
//!   collapse into a duplicate impl against the fork, which is why this backend
//!   never used it — and, generalised, why no backend does now: each carries
//!   its own mapping. See [`qos`].
//! - **`Transport` is per-crate** while `TlsConfiguration` is shared, so
//!   transport selection resolves into a neutral plan first and is lowered per
//!   protocol afterwards. See [`options::TransportPlan`].
//! - **v4 `Publish.topic` is `Bytes`**, not `String`, so the UTF-8 gate upstream
//!   needs only on v5 is needed on both paths here.
//! - **`MqttOptions` takes an `impl Into<Broker>`**, keep-alive as whole `u16`
//!   seconds rather than a `Duration`, and an `impl Into<Bytes>` password; there
//!   is no `credentials()` getter to read the mapping back.
//! - **The client is builder-only** — `AsyncClient::builder(opts).capacity(n)
//!   .build()` rather than `AsyncClient::new(opts, n)`.

pub(crate) mod disconnect;
pub(crate) mod error;
pub(crate) mod grant;
pub(crate) mod meta;
pub(crate) mod options;
pub(crate) mod protocol;
pub(crate) mod qos;

/// The rustls stack this backend is built against. Taken from the v5 crate, but
/// both crates re-export the same `tokio_rustls` through `rumqttc-core` — a
/// mismatch would be a diamond, not a choice.
#[cfg(any(feature = "tls-rustls", feature = "tls-rustls-no-provider"))]
pub use ::rumqttc_v5_next::tokio_rustls::rustls;

/// SEMVER-EXEMPT raw access to this backend's option types.
#[cfg(feature = "unstable-backend-api")]
pub mod unstable {
	/// The backend crates themselves, version-matched to this library's build.
	/// Two of them, because the fork splits the protocols — the shape of this
	/// module is itself part of what the escape hatch exempts from semver.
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
