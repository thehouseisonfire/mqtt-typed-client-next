//! Protocol-neutral connection configuration.
//!
//! [`ConnectionOptions`] replaces the previously leaked `rumqttc::MqttOptions`
//! in the public API. It deliberately mirrors only the settings most
//! applications need; every other backend knob is reachable through the
//! semver-exempt escape hatch behind the `unstable-backend-api` feature.

#[cfg(any(
	feature = "tls-rustls",
	feature = "tls-rustls-no-provider",
	feature = "unstable-backend-api"
))]
use std::sync::Arc;
use std::time::Duration;

use mqtt_topic_engine::QoS;

use super::error::{CapabilityError, MqttClientError, UrlParseError};

/// Username/password pair sent in the MQTT CONNECT packet.
#[derive(Clone)]
pub struct Credentials {
	/// MQTT username
	pub username: String,
	/// MQTT password
	pub password: String,
}

impl std::fmt::Debug for Credentials {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.debug_struct("Credentials")
			.field("username", &self.username)
			.field("password", &"***")
			.finish()
	}
}

/// What happens to the MQTT session across connections.
///
/// Modeled on MQTT 5 semantics (`clean_start` + session expiry) with a
/// documented MQTT 3.1.1 mapping, per the dual-protocol API design.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SessionPolicy {
	/// Start fresh on every connect; the broker discards state on disconnect.
	///
	/// v4: `clean_session = true`. v5: `clean_start = true`, session expiry 0.
	#[default]
	CleanPerConnection,
	/// Resume the previous session; the broker keeps state indefinitely.
	///
	/// v4: `clean_session = false`. v5: `clean_start = false`, session never
	/// expires. Requires a non-empty `client_id`.
	Resume,
	/// Resume the previous session; the broker keeps state for the given time
	/// after disconnect.
	///
	/// MQTT 5 only (session expiry interval, rounded up to whole seconds).
	/// On MQTT 3.1.1 this is not representable and `connect` returns a
	/// configuration error rather than silently degrading.
	ResumeFor(Duration),
}

/// MQTT protocol version to speak on the wire.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ProtocolVersion {
	/// MQTT 3.1.1 (protocol level 4)
	#[default]
	V4,
	/// MQTT 5.0 (protocol level 5), on the upstream `rumqttc::v5` backend.
	V5,
}

/// TLS configuration for encrypted transports.
#[non_exhaustive]
#[derive(Debug, Clone, Default)]
pub enum TlsConfig {
	/// Backend defaults: rustls with the platform's native root certificates.
	/// Requires the `tls-rustls` (or `tls-rustls-no-provider`) feature.
	///
	/// Caveat: building the default config happens inside the backend and can
	/// panic at connect time if the platform certificate store is unreadable,
	/// or (under `tls-rustls-no-provider`) if no process-level rustls crypto
	/// provider is installed. Supply an explicit [`TlsConfig::Rustls`] to
	/// stay in full control.
	#[default]
	Default,
	/// A caller-supplied rustls `ClientConfig` (custom roots, client auth, …).
	Rustls(RustlsClientConfig),
}

/// Opaque holder for a rustls client configuration.
///
/// The type is always present so that [`TlsConfig`]'s shape never depends on
/// cargo features; constructing a non-trivial value requires the `tls-rustls`
/// (or `tls-rustls-no-provider`) feature, which gates the `From` impls and
/// re-exports the `rustls` crate at the crate root.
///
/// Note: the wrapped `rustls` major version tracks the backend's TLS stack —
/// a documented semver-coupled exception (see the crate docs).
#[derive(Clone)]
pub struct RustlsClientConfig {
	#[cfg(any(feature = "tls-rustls", feature = "tls-rustls-no-provider"))]
	pub(crate) config: Arc<rumqttc::tokio_rustls::rustls::ClientConfig>,
	#[cfg(not(any(
		feature = "tls-rustls",
		feature = "tls-rustls-no-provider"
	)))]
	pub(crate) _unconstructible: std::convert::Infallible,
}

impl std::fmt::Debug for RustlsClientConfig {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.write_str("RustlsClientConfig(..)")
	}
}

#[cfg(any(feature = "tls-rustls", feature = "tls-rustls-no-provider"))]
impl From<Arc<rumqttc::tokio_rustls::rustls::ClientConfig>>
	for RustlsClientConfig
{
	fn from(config: Arc<rumqttc::tokio_rustls::rustls::ClientConfig>) -> Self {
		Self { config }
	}
}

#[cfg(any(feature = "tls-rustls", feature = "tls-rustls-no-provider"))]
impl From<rumqttc::tokio_rustls::rustls::ClientConfig> for RustlsClientConfig {
	fn from(config: rumqttc::tokio_rustls::rustls::ClientConfig) -> Self {
		Self {
			config: Arc::new(config),
		}
	}
}

#[cfg(any(feature = "tls-rustls", feature = "tls-rustls-no-provider"))]
impl From<rumqttc::tokio_rustls::rustls::ClientConfig> for TlsConfig {
	fn from(config: rumqttc::tokio_rustls::rustls::ClientConfig) -> Self {
		TlsConfig::Rustls(config.into())
	}
}

/// Network transport for the MQTT connection.
///
/// URL schemes map to variants (`mqtt`/`tcp` → `Tcp`, `mqtts`/`ssl` → `Tls`,
/// `ws` → `Ws`, `wss` → `Wss`). Scheme parsing always succeeds; if the needed
/// transport support is not compiled in, `connect` returns a configuration
/// error naming the missing feature.
#[non_exhaustive]
#[derive(Debug, Clone, Default)]
pub enum Transport {
	/// Plain TCP
	#[default]
	Tcp,
	/// TLS over TCP (requires a `tls-rustls*` feature)
	Tls(TlsConfig),
	/// WebSocket (requires the `websocket` feature)
	Ws,
	/// WebSocket over TLS (requires `websocket` + a `tls-rustls*` feature)
	Wss(TlsConfig),
}

/// Serialized Last Will message, produced by
/// [`MqttClientConfig::with_last_will`](super::config::MqttClientConfig::with_last_will).
#[derive(Debug, Clone)]
pub(crate) struct LastWillMessage {
	pub topic: String,
	pub payload: Vec<u8>,
	pub qos: QoS,
	pub retain: bool,
}

/// Protocol-neutral MQTT connection options.
///
/// Covers the settings most applications need. Backend-specific knobs that
/// are intentionally not mirrored here (inflight window, request channel
/// sizes, pending throttle, packet-size caps, proxies, …) are reachable via
/// [`ConnectionOptions::backend_tweak`] behind the `unstable-backend-api`
/// feature.
#[derive(Clone)]
pub struct ConnectionOptions {
	/// MQTT client identifier. May be empty only with
	/// [`SessionPolicy::CleanPerConnection`].
	pub client_id: String,
	/// Broker host name or IP address
	pub host: String,
	/// Broker port
	pub port: u16,
	/// Keep-alive interval. `Duration::ZERO` disables keep-alive; non-zero
	/// values must be at least one second.
	pub keep_alive: Duration,
	/// Optional username/password
	pub credentials: Option<Credentials>,
	/// Session persistence policy
	pub session: SessionPolicy,
	/// Protocol version to speak on the wire (MQTT 3.1.1 or MQTT 5)
	pub protocol: ProtocolVersion,
	/// Network transport
	pub transport: Transport,
	pub(crate) last_will: Option<LastWillMessage>,
	#[cfg(feature = "unstable-backend-api")]
	backend_tweaks: Vec<Arc<BackendTweakFn>>,
}

#[cfg(feature = "unstable-backend-api")]
type BackendTweakFn = dyn Fn(&mut backend::BackendOptions<'_>) + Send + Sync;

impl std::fmt::Debug for ConnectionOptions {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		let mut s = f.debug_struct("ConnectionOptions");
		s.field("client_id", &self.client_id)
			.field("host", &self.host)
			.field("port", &self.port)
			.field("keep_alive", &self.keep_alive)
			.field("credentials", &self.credentials)
			.field("session", &self.session)
			.field("protocol", &self.protocol)
			.field("transport", &self.transport)
			.field("last_will", &self.last_will.as_ref().map(|w| &w.topic));
		#[cfg(feature = "unstable-backend-api")]
		s.field("backend_tweaks", &self.backend_tweaks.len());
		s.finish()
	}
}

impl ConnectionOptions {
	/// Create options with defaults: TCP transport, 60 s keep-alive,
	/// [`SessionPolicy::CleanPerConnection`], MQTT 3.1.1.
	pub fn new(
		client_id: impl Into<String>,
		host: impl Into<String>,
		port: u16,
	) -> Self {
		Self {
			client_id: client_id.into(),
			host: host.into(),
			port,
			keep_alive: Duration::from_secs(60),
			credentials: None,
			session: SessionPolicy::default(),
			protocol: ProtocolVersion::default(),
			transport: Transport::default(),
			last_will: None,
			#[cfg(feature = "unstable-backend-api")]
			backend_tweaks: Vec::new(),
		}
	}

	/// Parse connection options from an MQTT URL.
	///
	/// Grammar (compatible with rumqttc's URL grammar where mirrored):
	/// - schemes: `tcp`/`mqtt` (port 1883), `ssl`/`mqtts` (8883), `ws`/`wss`
	///   (8000 — rumqttc-compat quirk). All schemes parse regardless of
	///   compiled features; transport availability is checked at connect.
	/// - userinfo: `mqtt://user:pass@host` sets credentials.
	/// - query: `client_id` (required), `keep_alive_secs`, `clean_session`
	///   (`true` → [`SessionPolicy::CleanPerConnection`], `false` →
	///   [`SessionPolicy::Resume`]), `protocol` (`4` or `5`).
	///
	/// Backend-tuning parameters accepted by rumqttc URLs (`inflight_num`,
	/// `request_channel_capacity_num`, `max_request_batch_num`,
	/// `pending_throttle_usecs`, `max_incoming_packet_size_bytes`,
	/// `max_outgoing_packet_size_bytes`) are intentionally NOT supported —
	/// they error with a pointer to the `unstable-backend-api` escape hatch.
	/// Unknown parameters are an error.
	pub fn from_url(url: &str) -> Result<Self, UrlParseError> {
		const MOVED_TO_ESCAPE_HATCH: &[&str] = &[
			"inflight_num",
			"request_channel_capacity_num",
			"max_request_batch_num",
			"pending_throttle_usecs",
			"max_incoming_packet_size_bytes",
			"max_outgoing_packet_size_bytes",
		];

		let url = url::Url::parse(url)
			.map_err(|e| UrlParseError::Invalid(e.to_string()))?;

		let (transport, default_port) = match url.scheme() {
			| "mqtt" | "tcp" => (Transport::Tcp, 1883),
			| "mqtts" | "ssl" => (Transport::Tls(TlsConfig::Default), 8883),
			| "ws" => (Transport::Ws, 8000),
			// rumqttc-compat: wss also defaults to 8000, not 443
			| "wss" => (Transport::Wss(TlsConfig::Default), 8000),
			| other => return Err(UrlParseError::Scheme(other.to_string())),
		};

		let host = url
			.host_str()
			.filter(|h| !h.is_empty())
			.ok_or(UrlParseError::MissingHost)?
			.to_owned();
		let port = url.port().unwrap_or(default_port);

		let credentials = match url.username() {
			| "" => None,
			| user => Some(Credentials {
				username: user.to_owned(),
				password: url.password().unwrap_or("").to_owned(),
			}),
		};

		let mut options = Self::new(String::new(), host, port);
		options.transport = transport;
		options.credentials = credentials;

		let mut client_id_seen = false;
		for (key, value) in url.query_pairs() {
			match key.as_ref() {
				| "client_id" => {
					options.client_id = value.into_owned();
					client_id_seen = true;
				}
				| "keep_alive_secs" => {
					let secs: u64 = value.parse().map_err(|_| {
						UrlParseError::InvalidParam {
							name: "keep_alive_secs".into(),
							reason: format!("`{value}` is not a number"),
						}
					})?;
					options.keep_alive = Duration::from_secs(secs);
				}
				| "clean_session" => {
					let clean: bool = value.parse().map_err(|_| {
						UrlParseError::InvalidParam {
							name: "clean_session".into(),
							reason: format!("`{value}` is not a boolean"),
						}
					})?;
					options.session = if clean {
						SessionPolicy::CleanPerConnection
					} else {
						SessionPolicy::Resume
					};
				}
				| "protocol" => {
					options.protocol = match value.as_ref() {
						| "4" => ProtocolVersion::V4,
						| "5" => ProtocolVersion::V5,
						| other => {
							return Err(UrlParseError::UnsupportedProtocol(
								other.to_string(),
							));
						}
					};
				}
				| "conn_timeout_secs" => {
					// Not a backend option at all — the connect timeout lives
					// in ClientSettings, which a URL cannot carry.
					return Err(UrlParseError::InvalidParam {
						name: "conn_timeout_secs".into(),
						reason: "set ClientSettings.connection_timeout_millis \
						         instead"
							.into(),
					});
				}
				| moved if MOVED_TO_ESCAPE_HATCH.contains(&moved) => {
					return Err(UrlParseError::UnsupportedParam(
						moved.to_string(),
					));
				}
				| unknown => {
					return Err(UrlParseError::UnknownParam(
						unknown.to_string(),
					));
				}
			}
		}

		if !client_id_seen {
			return Err(UrlParseError::MissingClientId);
		}

		Ok(options)
	}

	/// Register a semver-exempt tweak applied to the raw backend options at
	/// connect time, after the facade conversion, in insertion order.
	///
	/// This is the escape hatch for backend knobs the facade does not mirror.
	/// Its signature may change with ANY backend change — it is exempt from
	/// this crate's semver guarantees. The backend crate itself is
	/// re-exported as `mqtt_typed_client_core::backend::rumqttc` so you don't
	/// need a version-matched dependency of your own.
	#[cfg(feature = "unstable-backend-api")]
	pub fn backend_tweak(
		&mut self,
		f: impl Fn(&mut backend::BackendOptions<'_>) + Send + Sync + 'static,
	) -> &mut Self {
		self.backend_tweaks.push(Arc::new(f));
		self
	}

	/// Validate and convert to rumqttc v4 options. The single choke point the
	/// 0.4 backend enum will branch on.
	pub(crate) fn to_backend_v4(
		&self,
	) -> Result<rumqttc::MqttOptions, MqttClientError> {
		if self.protocol == ProtocolVersion::V5 {
			return Err(MqttClientError::ConfigurationValue(
				"MQTT 5 wire support arrives in 0.4; use ProtocolVersion::V4"
					.into(),
			));
		}
		self.validate_keep_alive()?;
		let clean_session = match self.session {
			| SessionPolicy::CleanPerConnection => true,
			| SessionPolicy::Resume => false,
			| SessionPolicy::ResumeFor(_) => {
				return Err(CapabilityError::RequiresV5 {
					feature: "session expiry (SessionPolicy::ResumeFor)",
				}
				.into());
			}
		};
		self.validate_persistent_client_id(!clean_session)?;

		let mut opts = rumqttc::MqttOptions::new(
			self.client_id.clone(),
			self.host.clone(),
			self.port,
		);
		opts.set_keep_alive(self.keep_alive);
		opts.set_clean_session(clean_session);
		opts.set_transport(self.backend_transport()?);
		if let Some(creds) = &self.credentials {
			opts.set_credentials(&creds.username, &creds.password);
		}
		if let Some(will) = &self.last_will {
			opts.set_last_will(rumqttc::LastWill::new(
				will.topic.clone(),
				will.payload.clone(),
				will.qos.to_rumqttc(),
				will.retain,
			));
		}

		#[cfg(feature = "unstable-backend-api")]
		for tweak in &self.backend_tweaks {
			let mut backend_options = backend::BackendOptions::V4(&mut opts);
			tweak(&mut backend_options);
		}

		Ok(opts)
	}

	/// Validate and convert to rumqttc v5 options. The MQTT 5 counterpart of
	/// [`to_backend_v4`](Self::to_backend_v4); the backend enum branches on
	/// `protocol` and calls one or the other.
	pub(crate) fn to_backend_v5(
		&self,
	) -> Result<rumqttc::v5::MqttOptions, MqttClientError> {
		self.validate_keep_alive()?;
		// v5 expresses session persistence as clean_start + session-expiry
		// (in whole seconds). `u32::MAX` is the spec's "never expire" sentinel.
		let (clean_start, session_expiry): (bool, u32) = match self.session {
			| SessionPolicy::CleanPerConnection => (true, 0),
			| SessionPolicy::Resume => (false, u32::MAX),
			| SessionPolicy::ResumeFor(d) => {
				// Round UP to whole seconds (per the `ResumeFor` doc), so a
				// sub-second request never collapses to 0 (= discard the session
				// immediately). Saturate just below the never-expire sentinel so
				// a large finite retention stays finite.
				let secs =
					d.as_secs().saturating_add((d.subsec_nanos() > 0) as u64);
				(false, secs.min(u32::MAX as u64 - 1) as u32)
			}
		};
		self.validate_persistent_client_id(!clean_start)?;

		let mut opts = rumqttc::v5::MqttOptions::new(
			self.client_id.clone(),
			self.host.clone(),
			self.port,
		);
		opts.set_keep_alive(self.keep_alive);
		opts.set_clean_start(clean_start);
		opts.set_session_expiry_interval(Some(session_expiry));
		opts.set_transport(self.backend_transport()?);
		if let Some(creds) = &self.credentials {
			opts.set_credentials(
				creds.username.clone(),
				creds.password.clone(),
			);
		}
		if let Some(will) = &self.last_will {
			// v5 `LastWill` is a distinct type from v4 — its QoS goes through
			// the v5 QoS converter and it carries an extra (unused) properties
			// slot.
			opts.set_last_will(rumqttc::v5::mqttbytes::v5::LastWill::new(
				will.topic.clone(),
				will.payload.clone(),
				will.qos.to_rumqttc_v5(),
				will.retain,
				None,
			));
		}

		#[cfg(feature = "unstable-backend-api")]
		for tweak in &self.backend_tweaks {
			let mut backend_options = backend::BackendOptions::V5(&mut opts);
			tweak(&mut backend_options);
		}

		Ok(opts)
	}

	/// Protocol-independent keep-alive validation shared by both converters.
	/// rumqttc's `set_keep_alive` asserts (zero | >= 1s); validate instead of
	/// inheriting the panic.
	fn validate_keep_alive(&self) -> Result<(), MqttClientError> {
		if !self.keep_alive.is_zero()
			&& self.keep_alive < Duration::from_secs(1)
		{
			return Err(MqttClientError::ConfigurationValue(format!(
				"keep_alive must be zero (disabled) or at least 1 second, got \
				 {:?}",
				self.keep_alive
			)));
		}
		Ok(())
	}

	/// A persistent session is keyed by `client_id`; an empty id is meaningless
	/// and rumqttc's clean-session/clean-start setters assert on it.
	fn validate_persistent_client_id(
		&self,
		is_persistent: bool,
	) -> Result<(), MqttClientError> {
		if is_persistent && self.client_id.is_empty() {
			return Err(MqttClientError::ConfigurationValue(
				"a persistent session (SessionPolicy::Resume / ResumeFor) \
				 requires a non-empty client_id"
					.into(),
			));
		}
		Ok(())
	}

	fn backend_transport(&self) -> Result<rumqttc::Transport, MqttClientError> {
		match &self.transport {
			| Transport::Tcp => Ok(rumqttc::Transport::Tcp),
			| Transport::Tls(tls) => {
				#[cfg(any(
					feature = "tls-rustls",
					feature = "tls-rustls-no-provider"
				))]
				{
					Ok(rumqttc::Transport::Tls(Self::rustls_configuration(tls)))
				}
				#[cfg(not(any(
					feature = "tls-rustls",
					feature = "tls-rustls-no-provider"
				)))]
				{
					let _ = tls;
					Err(Self::tls_missing_error())
				}
			}
			| Transport::Ws => {
				#[cfg(feature = "websocket")]
				{
					Ok(rumqttc::Transport::Ws)
				}
				#[cfg(not(feature = "websocket"))]
				{
					Err(MqttClientError::ConfigurationValue(
						"WebSocket support is not compiled in — enable the \
						 `websocket` feature on mqtt-typed-client"
							.into(),
					))
				}
			}
			| Transport::Wss(tls) => {
				#[cfg(all(
					feature = "websocket",
					any(
						feature = "tls-rustls",
						feature = "tls-rustls-no-provider"
					)
				))]
				{
					Ok(rumqttc::Transport::Wss(Self::rustls_configuration(tls)))
				}
				#[cfg(all(
					feature = "websocket",
					not(any(
						feature = "tls-rustls",
						feature = "tls-rustls-no-provider"
					))
				))]
				{
					let _ = tls;
					Err(Self::tls_missing_error())
				}
				#[cfg(not(feature = "websocket"))]
				{
					let _ = tls;
					Err(MqttClientError::ConfigurationValue(
						"TLS over WebSocket needs the `websocket` feature \
						 plus `tls-rustls` on mqtt-typed-client"
							.into(),
					))
				}
			}
		}
	}

	#[cfg(not(any(
		feature = "tls-rustls",
		feature = "tls-rustls-no-provider"
	)))]
	fn tls_missing_error() -> MqttClientError {
		#[cfg(feature = "tls-native")]
		{
			MqttClientError::ConfigurationValue(
				"`tls-native` compiles native-tls into the backend, but \
				 `Transport::Tls` maps to rustls only in 0.3 — either enable \
				 `tls-rustls`, or reach native TLS via the \
				 `unstable-backend-api` escape hatch (keep Transport::Tcp and \
				 set the backend transport in backend_tweak)"
					.into(),
			)
		}
		#[cfg(not(feature = "tls-native"))]
		{
			MqttClientError::ConfigurationValue(
				"TLS support is not compiled in — enable the `tls-rustls` \
				 feature on mqtt-typed-client"
					.into(),
			)
		}
	}

	#[cfg(any(feature = "tls-rustls", feature = "tls-rustls-no-provider"))]
	fn rustls_configuration(tls: &TlsConfig) -> rumqttc::TlsConfiguration {
		match tls {
			| TlsConfig::Default => rumqttc::TlsConfiguration::default(),
			| TlsConfig::Rustls(config) => {
				rumqttc::TlsConfiguration::Rustls(config.config.clone())
			}
		}
	}
}

/// SEMVER-EXEMPT backend access (`unstable-backend-api` feature).
///
/// Everything in this module may change with any backend change, without a
/// major version bump. See [`ConnectionOptions::backend_tweak`].
#[cfg(feature = "unstable-backend-api")]
pub mod backend {
	/// The backend crate itself, version-matched to this library's build.
	pub use rumqttc;

	/// Mutable view of the raw backend options during facade conversion.
	///
	/// `#[non_exhaustive]` so a `V5` variant can arrive additively in 0.4.
	#[non_exhaustive]
	pub enum BackendOptions<'a> {
		/// MQTT 3.1.1 backend options
		V4(&'a mut rumqttc::MqttOptions),
		/// MQTT 5 backend options
		V5(&'a mut rumqttc::v5::MqttOptions),
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn from_url_basic() {
		let opts =
			ConnectionOptions::from_url("mqtt://broker:1884?client_id=abc")
				.unwrap();
		assert_eq!(opts.host, "broker");
		assert_eq!(opts.port, 1884);
		assert_eq!(opts.client_id, "abc");
		assert!(matches!(opts.transport, Transport::Tcp));
		assert_eq!(opts.protocol, ProtocolVersion::V4);
	}

	#[test]
	fn from_url_default_ports_and_schemes() {
		let cases = [
			("tcp://h?client_id=c", 1883),
			("mqtts://h?client_id=c", 8883),
			("ssl://h?client_id=c", 8883),
			("ws://h?client_id=c", 8000),
			("wss://h?client_id=c", 8000), // rumqttc-compat quirk
		];
		for (url, port) in cases {
			assert_eq!(ConnectionOptions::from_url(url).unwrap().port, port);
		}
	}

	#[test]
	fn from_url_credentials_and_session() {
		let opts = ConnectionOptions::from_url(
			"mqtt://user:pass@h?client_id=c&clean_session=false&\
			 keep_alive_secs=30",
		)
		.unwrap();
		let creds = opts.credentials.unwrap();
		assert_eq!(creds.username, "user");
		assert_eq!(creds.password, "pass");
		assert_eq!(opts.session, SessionPolicy::Resume);
		assert_eq!(opts.keep_alive, Duration::from_secs(30));
	}

	#[test]
	fn from_url_protocol_param() {
		let opts =
			ConnectionOptions::from_url("mqtt://h?client_id=c&protocol=5")
				.unwrap();
		assert_eq!(opts.protocol, ProtocolVersion::V5);
		// ...and in 0.4 it converts cleanly to v5 backend options.
		assert!(opts.to_backend_v5().is_ok());
		assert!(matches!(
			ConnectionOptions::from_url("mqtt://h?client_id=c&protocol=3"),
			Err(UrlParseError::UnsupportedProtocol(_))
		));
	}

	#[test]
	fn from_url_rejects_moved_and_unknown_params() {
		assert!(matches!(
			ConnectionOptions::from_url(
				"mqtt://h?client_id=c&inflight_num=5"
			),
			Err(UrlParseError::UnsupportedParam(p)) if p == "inflight_num"
		));
		assert!(matches!(
			ConnectionOptions::from_url("mqtt://h?client_id=c&frobnicate=1"),
			Err(UrlParseError::UnknownParam(p)) if p == "frobnicate"
		));
		assert!(matches!(
			ConnectionOptions::from_url("mqtt://h"),
			Err(UrlParseError::MissingClientId)
		));
		assert!(matches!(
			ConnectionOptions::from_url("gopher://h?client_id=c"),
			Err(UrlParseError::Scheme(_))
		));
	}

	#[test]
	fn to_backend_validates_instead_of_panicking() {
		// sub-second keep-alive (rumqttc would assert)
		let mut opts = ConnectionOptions::new("c", "h", 1883);
		opts.keep_alive = Duration::from_millis(500);
		assert!(matches!(
			opts.to_backend_v4(),
			Err(MqttClientError::ConfigurationValue(_))
		));

		// zero keep-alive is valid (disables keep-alive)
		let mut opts = ConnectionOptions::new("c", "h", 1883);
		opts.keep_alive = Duration::ZERO;
		assert!(opts.to_backend_v4().is_ok());

		// Resume with empty client_id (rumqttc would assert)
		let mut opts = ConnectionOptions::new("", "h", 1883);
		opts.session = SessionPolicy::Resume;
		assert!(matches!(
			opts.to_backend_v4(),
			Err(MqttClientError::ConfigurationValue(_))
		));

		// ResumeFor is v5-only: on v4 it is a capability error now.
		let mut opts = ConnectionOptions::new("c", "h", 1883);
		opts.session = SessionPolicy::ResumeFor(Duration::from_secs(60));
		assert!(matches!(
			opts.to_backend_v4(),
			Err(MqttClientError::Capability(
				CapabilityError::RequiresV5 { .. }
			))
		));
	}

	#[test]
	fn to_backend_v5_maps_session_policy() {
		let mut opts = ConnectionOptions::new("c", "h", 1883);
		opts.protocol = ProtocolVersion::V5;

		opts.session = SessionPolicy::CleanPerConnection;
		let v5 = opts.to_backend_v5().unwrap();
		assert!(v5.clean_start());
		assert_eq!(v5.session_expiry_interval(), Some(0));

		opts.session = SessionPolicy::Resume;
		let v5 = opts.to_backend_v5().unwrap();
		assert!(!v5.clean_start());
		assert_eq!(v5.session_expiry_interval(), Some(u32::MAX));

		// ResumeFor is now supported on v5.
		opts.session = SessionPolicy::ResumeFor(Duration::from_secs(90));
		let v5 = opts.to_backend_v5().unwrap();
		assert!(!v5.clean_start());
		assert_eq!(v5.session_expiry_interval(), Some(90));
	}

	#[test]
	fn to_backend_v5_resume_for_rounds_up_and_saturates() {
		let mut opts = ConnectionOptions::new("c", "h", 1883);
		opts.protocol = ProtocolVersion::V5;

		// Sub-second must NOT collapse to 0 (which MQTT5 reads as "discard the
		// session immediately") — round up to 1s.
		opts.session = SessionPolicy::ResumeFor(Duration::from_millis(800));
		assert_eq!(
			opts.to_backend_v5().unwrap().session_expiry_interval(),
			Some(1)
		);

		// Fractional seconds round up.
		opts.session = SessionPolicy::ResumeFor(Duration::from_millis(2500));
		assert_eq!(
			opts.to_backend_v5().unwrap().session_expiry_interval(),
			Some(3)
		);

		// A huge finite retention must stay finite (below the u32::MAX
		// "never expire" sentinel that `Resume` uses).
		opts.session =
			SessionPolicy::ResumeFor(Duration::from_secs(u32::MAX as u64));
		assert_eq!(
			opts.to_backend_v5().unwrap().session_expiry_interval(),
			Some(u32::MAX - 1)
		);
	}

	#[test]
	fn to_backend_v5_carries_keepalive_credentials_and_will() {
		let mut opts = ConnectionOptions::new("c", "h", 1883);
		opts.protocol = ProtocolVersion::V5;
		opts.keep_alive = Duration::from_secs(42);
		opts.credentials = Some(Credentials {
			username: "user".into(),
			password: "pass".into(),
		});
		opts.last_will = Some(LastWillMessage {
			topic: "status".into(),
			payload: b"offline".to_vec(),
			qos: QoS::AtLeastOnce,
			retain: true,
		});

		let v5 = opts.to_backend_v5().unwrap();
		assert_eq!(v5.keep_alive(), Duration::from_secs(42));
		let creds = v5.credentials().unwrap();
		assert_eq!(creds.username, "user");
		let will = v5.last_will().unwrap();
		assert_eq!(will.qos, QoS::AtLeastOnce.to_rumqttc_v5());
		assert!(will.retain);
	}

	#[test]
	fn to_backend_v5_rejects_empty_client_id_on_resume() {
		let mut opts = ConnectionOptions::new("", "h", 1883);
		opts.protocol = ProtocolVersion::V5;
		opts.session = SessionPolicy::Resume;
		assert!(matches!(
			opts.to_backend_v5(),
			Err(MqttClientError::ConfigurationValue(_))
		));
	}
}
