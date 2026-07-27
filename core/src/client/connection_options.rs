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

use super::error::UrlParseError;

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
#[derive(Clone, Default)]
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
	/// Certificate bytes rather than a backend type. **The portable variant** —
	/// see [`PemTls`] for what it can express.
	///
	/// Prefer this to [`TlsConfig::Rustls`] whenever it is enough. `Rustls` is
	/// the escape hatch, and it costs portability: a backend that accepts
	/// certificate bytes but exposes no rustls of its own cannot honour it at
	/// all.
	Pem(PemTls),
	/// A caller-supplied rustls `ClientConfig` (custom roots, client auth, …).
	///
	/// The full-control variant, and the **least portable** one: it names a type
	/// from the backend's TLS stack, so it is only constructible under a
	/// `tls-rustls*` feature and only meaningful on a backend built against
	/// rustls. See [`TlsConfig::Pem`] for the portable alternative.
	Rustls(RustlsClientConfig),
}

impl std::fmt::Debug for TlsConfig {
	/// Hand-written rather than derived so that the no-payload variant reads as
	/// a bare name; the interesting redaction lives on [`PemTls`].
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self {
			| TlsConfig::Default => f.write_str("Default"),
			| TlsConfig::Pem(pem) => f.debug_tuple("Pem").field(pem).finish(),
			| TlsConfig::Rustls(config) => {
				f.debug_tuple("Rustls").field(config).finish()
			}
		}
	}
}

/// TLS configured from PEM bytes: a private CA to trust, optional client
/// authentication, optional ALPN.
///
/// # Why the fields are private
///
/// This is a *tuple* variant wrapping an opaque struct rather than the struct
/// variant it looks like it should be, and that is deliberate.
/// `#[non_exhaustive]` on [`TlsConfig`] permits new **variants**; it says
/// nothing about the **fields** of an existing one. A struct variant with
/// public fields would freeze this field set for the life of the major version
/// — every downstream `TlsConfig::Pem { .. }` literal is an `E0063` the moment
/// a knob is added — and marking the variant `#[non_exhaustive]` instead only
/// makes it unconstructible from outside (`E0639`). Behind a constructor, the
/// knobs that are already visible on the horizon (skip-verify, an SNI override,
/// system roots *plus* client auth) stay minor additions.
///
/// ```no_run
/// # use mqtt_typed_client_core::client::connection_options::{TlsConfig, PemTls, PemClientAuth};
/// let tls = TlsConfig::Pem(
///     PemTls::with_ca(std::fs::read("ca.pem").unwrap()).with_client_auth(
///         PemClientAuth {
///             cert_chain: std::fs::read("client.pem").unwrap(),
///             key: std::fs::read("client.key").unwrap(),
///         },
///     ),
/// );
/// ```
///
/// # What it cannot express yet
///
/// Trusting the platform root store *and* presenting a client certificate — the
/// usual shape of mTLS against a broker with a publicly-trusted server
/// certificate. There is no constructor for it because there is no lowering:
/// `rumqttc::TlsConfiguration::Simple` has no optional-CA form, so honouring it
/// would mean assembling a rustls `ClientConfig` inside this crate, which is
/// exactly the backend coupling this variant exists to avoid. Use
/// [`TlsConfig::Rustls`] for that today; the private fields here are what keep
/// the door open to doing it properly later.
///
/// The bytes are not parsed here. On the rumqttc backends malformed PEM is a
/// connect-time error; that is a property of those backends, not a guarantee
/// this type makes.
#[derive(Clone)]
pub struct PemTls {
	pub(crate) ca: Vec<u8>,
	pub(crate) client_auth: Option<PemClientAuth>,
	pub(crate) alpn: Option<Vec<Vec<u8>>>,
}

impl PemTls {
	/// Trust the given PEM-encoded CA certificate(s) — **instead of** the
	/// platform root store, not in addition to it.
	pub fn with_ca(ca: impl Into<Vec<u8>>) -> Self {
		Self {
			ca: ca.into(),
			client_auth: None,
			alpn: None,
		}
	}

	/// Present a client certificate, for brokers that require mutual TLS.
	#[must_use]
	pub fn with_client_auth(mut self, client_auth: PemClientAuth) -> Self {
		self.client_auth = Some(client_auth);
		self
	}

	/// Offer these ALPN protocol names, in preference order.
	///
	/// ```no_run
	/// # use mqtt_typed_client_core::client::connection_options::PemTls;
	/// # let ca = Vec::new();
	/// // What AWS IoT requires when reaching the broker on :443.
	/// PemTls::with_ca(ca).with_alpn([b"x-amzn-mqtt-ca".to_vec()]);
	/// ```
	#[must_use]
	pub fn with_alpn(
		mut self,
		alpn: impl IntoIterator<Item = Vec<u8>>,
	) -> Self {
		self.alpn = Some(alpn.into_iter().collect());
		self
	}
}

impl std::fmt::Debug for PemTls {
	/// Hand-written so a printed `ConnectionOptions` does not carry a whole
	/// certificate chain into the log line.
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.debug_struct("PemTls")
			.field("ca", &format_args!("{} bytes", self.ca.len()))
			.field("client_auth", &self.client_auth)
			.field("alpn", &self.alpn)
			.finish()
	}
}

/// Client-side material for mutual TLS, PEM-encoded.
///
/// A named struct rather than upstream's `(Vec<u8>, Vec<u8>)`: both fields are
/// byte vectors, so swapping them is a compile-clean mistake that fails at
/// handshake time with an error that does not name the cause.
#[derive(Clone)]
pub struct PemClientAuth {
	/// PEM-encoded client certificate chain, leaf first.
	pub cert_chain: Vec<u8>,
	/// PEM-encoded private key for the leaf certificate.
	pub key: Vec<u8>,
}

impl std::fmt::Debug for PemClientAuth {
	/// Hand-written for the same reason as [`Credentials`]: the key is a secret,
	/// and `ConnectionOptions` ends up in logs.
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.debug_struct("PemClientAuth")
			.field(
				"cert_chain",
				&format_args!("{} bytes", self.cert_chain.len()),
			)
			.field("key", &"***")
			.finish()
	}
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
	pub(crate) config: Arc<crate::backend::rustls::ClientConfig>,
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
impl From<Arc<crate::backend::rustls::ClientConfig>> for RustlsClientConfig {
	fn from(config: Arc<crate::backend::rustls::ClientConfig>) -> Self {
		Self { config }
	}
}

#[cfg(any(feature = "tls-rustls", feature = "tls-rustls-no-provider"))]
impl From<crate::backend::rustls::ClientConfig> for RustlsClientConfig {
	fn from(config: crate::backend::rustls::ClientConfig) -> Self {
		Self {
			config: Arc::new(config),
		}
	}
}

#[cfg(any(feature = "tls-rustls", feature = "tls-rustls-no-provider"))]
impl From<crate::backend::rustls::ClientConfig> for TlsConfig {
	fn from(config: crate::backend::rustls::ClientConfig) -> Self {
		TlsConfig::Rustls(config.into())
	}
}

/// Network transport for the MQTT connection.
///
/// URL schemes map to variants (`mqtt`/`tcp` → `Tcp`, `mqtts`/`ssl` → `Tls`,
/// `ws` → `Ws`, `wss` → `Wss`). Scheme parsing always succeeds; if the needed
/// transport support is not compiled in, `connect` returns a configuration
/// error naming the missing feature.
///
/// # WebSocket needs a URL in `host`, not a host name
///
/// `Ws` and `Wss` are the one case where
/// [`ConnectionOptions::host`](ConnectionOptions#structfield.host) is NOT a bare
/// host: the broker's WebSocket endpoint has a path, so `host` must carry the
/// whole URL.
///
/// ```no_run
/// # use mqtt_typed_client_core::client::connection_options::{ConnectionOptions, Transport};
/// let mut options =
///     ConnectionOptions::new("client-id", "ws://broker.example:8000/mqtt", 8000);
/// options.transport = Transport::Ws;
/// ```
///
/// # The scheme must match the variant — `wss://` for [`Transport::Wss`]
///
/// <div class="warning">
///
/// Up to and including 0.4.0 this page said to use `ws://` even for `Wss`,
/// "because the TLS is stated by the variant, not by the scheme". **That is
/// wrong on the default backend and the mistake is silent.**
///
/// Upstream `rumqttc` selects the TLS mode from the URL scheme: with `ws://` it
/// treats the connection as plaintext and discards the TLS configuration, so
/// the connection is established **unencrypted**, with no error and no warning.
/// The `backend-rumqttc-next` fork applies TLS itself and is unaffected.
///
/// Write `wss://` for [`Transport::Wss`] and `ws://` for [`Transport::Ws`].
/// `wss://` works correctly on both backends.
///
/// </div>
///
/// ```no_run
/// # use mqtt_typed_client_core::client::connection_options::{ConnectionOptions, Transport, TlsConfig};
/// let mut options = ConnectionOptions::new(
///     "client-id",
///     // `wss`, matching the variant below — NOT `ws`.
///     "wss://broker.example:8084/mqtt",
///     8084,
/// );
/// options.transport = Transport::Wss(TlsConfig::Default);
/// ```
///
/// **[`ConnectionOptions::from_url`] cannot produce this** — it stores
/// `url.host_str()`, so the scheme and path are lost and the resulting options
/// do not connect. Build them by hand for WebSocket. See the "known defects"
/// entry in `docs/ROADMAP.md`.
#[non_exhaustive]
#[derive(Debug, Clone, Default)]
pub enum Transport {
	/// Plain TCP
	#[default]
	Tcp,
	/// TLS over TCP (requires a `tls-rustls*` feature)
	Tls(TlsConfig),
	/// WebSocket (requires the `websocket` feature). `host` must be a full
	/// `ws://…` URL — see the type-level note above.
	Ws,
	/// WebSocket over TLS (requires `websocket` + a `tls-rustls*` feature).
	/// `host` must be a full `ws://…` URL — see the type-level note above.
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
	/// Broker host name or IP address — except under
	/// [`Transport::Ws`]/[`Transport::Wss`], where it must be the full URL of
	/// the WebSocket endpoint: `ws://host:port/path` for
	/// [`Transport::Ws`] and `wss://host:port/path` for [`Transport::Wss`].
	///
	/// **The scheme must match the variant.** Writing `ws://` alongside
	/// [`Transport::Wss`] silently produces an unencrypted connection on the
	/// default backend — see the warning on [`Transport`].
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
type BackendTweakFn =
	dyn Fn(&mut crate::backend::unstable::BackendOptions<'_>) + Send + Sync;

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
	///
	/// **The `ws`/`wss` schemes parse but do not yield a working configuration**
	/// — only the host survives (`url.host_str()`), while a WebSocket connection
	/// needs the whole URL in [`host`](Self::host) (see [`Transport`]). Build
	/// WebSocket options by hand until the connection target stops being three
	/// separate fields; tracked in `docs/ROADMAP.md`.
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
	/// re-exported as `mqtt_typed_client_core::backend::unstable::rumqttc` so you
	/// don't need a version-matched dependency of your own.
	#[cfg(feature = "unstable-backend-api")]
	pub fn backend_tweak(
		&mut self,
		f: impl Fn(&mut crate::backend::unstable::BackendOptions<'_>)
		+ Send
		+ Sync
		+ 'static,
	) -> &mut Self {
		self.backend_tweaks.push(Arc::new(f));
		self
	}

	/// The registered tweaks, for the active backend's options lowering. The
	/// lowering lives in `crate::backend`, so the field cannot stay private.
	#[cfg(feature = "unstable-backend-api")]
	pub(crate) fn backend_tweaks(
		&self,
	) -> impl Iterator<Item = &Arc<BackendTweakFn>> {
		self.backend_tweaks.iter()
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	/// The three hand-written `Debug` impls in this module exist for exactly one
	/// reason, and until now nothing checked it. `ConnectionOptions` is `Debug`
	/// and gets logged; re-deriving `Debug` on any of these — or adding a field
	/// to one — would put a private key in the log line and leave CI green.
	///
	/// Asserting on the secret's absence rather than on the exact rendering, so
	/// the impls stay free to change how they format.
	#[test]
	fn debug_never_renders_a_secret() {
		let creds = Credentials {
			username: "user".into(),
			password: "hunter2".into(),
		};
		let rendered = format!("{creds:?}");
		assert!(!rendered.contains("hunter2"), "password leaked: {rendered}");
		assert!(rendered.contains("user"), "username should stay visible");

		// Byte patterns that would be unmistakable in the output, and that a
		// derived `Debug` would print in full as `[80, 82, 73, …]`.
		let auth = PemClientAuth {
			cert_chain: vec![b'C'; 64],
			key: vec![b'K'; 64],
		};
		let rendered = format!("{auth:?}");
		assert!(!rendered.contains("75, 75"), "key bytes leaked: {rendered}");
		assert!(
			!rendered.contains("67, 67"),
			"cert bytes bloat the log line: {rendered}"
		);
		assert!(rendered.contains("64 bytes"), "length should stay visible");

		// And through the enum, which is how it actually reaches a log line.
		let tls = TlsConfig::Pem(
			PemTls::with_ca(vec![b'A'; 32]).with_client_auth(auth),
		);
		let rendered = format!("{tls:?}");
		assert!(!rendered.contains("75, 75"), "key leaked via TlsConfig");
		assert!(!rendered.contains("65, 65"), "CA leaked via TlsConfig");
		assert!(rendered.contains("32 bytes"));
	}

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
		// ...and the parsed options are ones the active backend accepts. Routed
		// through the factory rather than a named per-backend converter so this
		// stays true for every backend; `connect` performs no I/O, the event
		// loop it hands back is never polled.
		assert!(
			<crate::backend::ActiveBackend as crate::backend::MqttBackendFactory>::connect(
				&opts, 10
			)
			.is_ok()
		);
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
}
