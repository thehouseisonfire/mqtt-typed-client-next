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

/// Where to connect, and how — host, port, transport and TLS as **one** value.
///
/// Replaces the `host` + `port` + `transport` triple, which permitted a
/// combination no backend can honour ([`Transport::Ws`] with a bare host name)
/// and forced the WebSocket URL to be smuggled through a field documented as a
/// host. Here the four constructors are the only way in, so that state cannot be
/// written down.
///
/// ```no_run
/// # use mqtt_typed_client_core::client::connection_options::{ConnectionTarget, TlsConfig};
/// ConnectionTarget::tcp("broker.example", 1883);
/// ConnectionTarget::tls("broker.example", 8883, TlsConfig::Default);
/// ConnectionTarget::websocket("broker.example", 8083, "/mqtt");
/// ConnectionTarget::websocket_tls("broker.example", 8084, "/mqtt", TlsConfig::Default);
/// ```
///
/// # No URL scheme, on purpose
///
/// The WebSocket constructors take parts rather than a URL because the backends
/// disagree about which scheme means TLS: upstream `rumqttc` derives the mode
/// from the scheme and needs `wss://`, while the `rumqttc-*-next` fork applies
/// TLS itself and **rejects** `wss://`. A single spelling chosen here would be
/// wrong on one of them, silently. Each backend renders its own URL from these
/// parts instead. Keeping the URL out of the caller's hands also keeps
/// credentials and query parameters out of it: only host, port and
/// `path_and_query` ever reach the wire, so nothing this type holds can put a
/// password into the broker's access log.
///
/// # Fields are private and stay that way
///
/// Same reasoning as [`PemTls`]: an SNI override, a resolved `SocketAddr` or a
/// per-target timeout must be addable without a major bump, and public fields —
/// or public enum variants with fields — would freeze the set. Growth arrives as
/// `#[must_use] with_*` methods and new constructors.
///
/// # What it does not check
///
/// Constructing a TLS or WebSocket target is always possible; whether the
/// running build can honour it is a separate question, answered at connect time
/// by the capability lattice (missing `tls-rustls*` / `websocket` feature, or a
/// backend that does not implement the transport). This type removes one
/// illegal state, not every unsupported configuration.
#[derive(Clone)]
pub struct ConnectionTarget {
	host: String,
	port: u16,
	/// `Some` iff this is a WebSocket endpoint; holds the normalized path with
	/// its query, if any.
	path_and_query: Option<String>,
	tls: Option<TlsConfig>,
}

impl ConnectionTarget {
	/// Plain TCP.
	pub fn tcp(host: impl Into<String>, port: u16) -> Self {
		Self {
			host: host.into(),
			port,
			path_and_query: None,
			tls: None,
		}
	}

	/// TLS over TCP. Requires a `tls-rustls*` feature at connect time.
	pub fn tls(host: impl Into<String>, port: u16, tls: TlsConfig) -> Self {
		Self {
			tls: Some(tls),
			..Self::tcp(host, port)
		}
	}

	/// A WebSocket endpoint. Requires the `websocket` feature at connect time.
	///
	/// `path_and_query` is the part after the authority — `/mqtt`, or
	/// `/mqtt?token=…` for brokers that authenticate the handshake with a query
	/// parameter. It is passed through as given (a missing leading `/` is
	/// added); it is **not** percent-encoded here, and a `#fragment` is dropped
	/// because a WebSocket request URI has no use for one.
	pub fn websocket(
		host: impl Into<String>,
		port: u16,
		path_and_query: impl Into<String>,
	) -> Self {
		Self {
			host: bracket_ipv6(host.into()),
			port,
			path_and_query: Some(normalize_path(path_and_query.into())),
			tls: None,
		}
	}

	/// A WebSocket endpoint over TLS. Requires `websocket` plus a `tls-rustls*`
	/// feature at connect time.
	pub fn websocket_tls(
		host: impl Into<String>,
		port: u16,
		path_and_query: impl Into<String>,
		tls: TlsConfig,
	) -> Self {
		Self {
			tls: Some(tls),
			..Self::websocket(host, port, path_and_query)
		}
	}

	/// The broker host, for logs and health endpoints.
	///
	/// `Option` because the set of targets is meant to grow to ones that have no
	/// host — a Unix domain socket is the next candidate, and both backends can
	/// already express it. Returning `&str` today would mean either inventing
	/// `""` later or breaking the signature, in a type that exists to avoid
	/// exactly that.
	pub fn host(&self) -> Option<&str> {
		Some(&self.host)
	}

	/// The broker port. `Option` for the same reason as [`Self::host`].
	pub fn port(&self) -> Option<u16> {
		Some(self.port)
	}
}

/// Wrap a bare IPv6 literal in brackets so the assembled WebSocket URL parses.
///
/// Without brackets `ws://::1:8083/mqtt` is not a valid URI and is rejected
/// before any connection is attempted. Both backends then strip the brackets
/// again and rebuild the address as `format!("{domain}:{port}")` — which looks
/// broken and is not: `std`'s `ToSocketAddrs` splits at the *last* colon, so
/// `::1:8083` resolves to `[::1]:8083`. Not exercised end to end here, so this
/// is documented as "should work", not as tested.
fn bracket_ipv6(host: String) -> String {
	if host.contains(':') && !host.starts_with('[') {
		format!("[{host}]")
	} else {
		host
	}
}

/// Without a leading slash, `ws://h:8083mqtt` parses its port as `8083mqtt`.
fn normalize_path(path_and_query: String) -> String {
	let without_fragment = match path_and_query.split_once('#') {
		| Some((head, _)) => head,
		| None => &path_and_query,
	};
	if without_fragment.starts_with('/') {
		without_fragment.to_owned()
	} else {
		format!("/{without_fragment}")
	}
}

impl std::fmt::Debug for ConnectionTarget {
	/// Hand-written because the query of a WebSocket path is a credential on
	/// brokers that authenticate the handshake with a token, and this type is
	/// reachable from `ConnectionOptions`, which gets logged.
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		let mut s = f.debug_struct("ConnectionTarget");
		s.field("host", &self.host).field("port", &self.port);
		if let Some(path_and_query) = &self.path_and_query {
			match path_and_query.split_once('?') {
				| Some((path, _)) => {
					s.field("path", &path).field("query", &"***")
				}
				| None => s.field("path", path_and_query),
			};
		}
		s.field("tls", &self.tls).finish()
	}
}

/// The connection target as a lowering needs to see it: destination and
/// transport as **one** decision.
///
/// Internal, and the shape is dictated by the backends rather than chosen. It
/// must be an enum and not a struct with `Option` fields, because the mqtt5
/// lowering refuses the transports it cannot do by exhaustive match — a new
/// target arriving as `None` in one more field would compile there and silently
/// downgrade to plaintext TCP, which is the worst answer available.
///
/// TLS rides as an `Option` on each arm rather than doubling the arms: it is a
/// modifier of both, and both rumqttc backends already model it that way.
///
/// `Copy` so a lowering can match it once for the address and again for the
/// transport without threading a borrow through both.
#[derive(Clone, Copy)]
pub(crate) enum ConnectionTargetView<'a> {
	/// TCP, optionally wrapped in TLS.
	Tcp {
		host: &'a str,
		port: u16,
		tls: Option<&'a TlsConfig>,
	},
	/// A WebSocket endpoint, still carried as the whole URL string it is today.
	///
	/// `port` is what upstream `rumqttc` receives as `MqttOptions::port`, and no
	/// backend reads it on this path — the port comes from the URL, defaulting
	/// to 80/443 via `split_url`. It is passed through unchanged rather than
	/// dropped so that this view is exactly the status quo; it becomes
	/// load-bearing once we assemble the URL ourselves.
	WebSocket {
		/// Unread only on mqtt5, which refuses WebSocket before looking.
		#[cfg_attr(feature = "backend-mqtt5", allow(dead_code))]
		url: &'a str,
		/// Read by upstream rumqttc alone, and even there nothing downstream
		/// consumes it (see above). Scoped per backend rather than allowed
		/// outright, so that a field which stops being used *everywhere* still
		/// gets caught.
		#[cfg_attr(not(feature = "backend-rumqttc"), allow(dead_code))]
		port: u16,
		tls: Option<&'a TlsConfig>,
	},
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

	/// The destination and transport as one value, for the backend lowerings.
	///
	/// Derived from the `host` + `port` + `transport` triple for now; when the
	/// triple becomes a single [`ConnectionTarget`] this collapses into a
	/// projection of it. Every lowering goes through here so that the change is
	/// confined to this function.
	pub(crate) fn target_view(&self) -> ConnectionTargetView<'_> {
		match &self.transport {
			| Transport::Tcp => ConnectionTargetView::Tcp {
				host: &self.host,
				port: self.port,
				tls: None,
			},
			| Transport::Tls(tls) => ConnectionTargetView::Tcp {
				host: &self.host,
				port: self.port,
				tls: Some(tls),
			},
			| Transport::Ws => ConnectionTargetView::WebSocket {
				url: &self.host,
				port: self.port,
				tls: None,
			},
			| Transport::Wss(tls) => ConnectionTargetView::WebSocket {
				url: &self.host,
				port: self.port,
				tls: Some(tls),
			},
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

		// And the fourth: a WebSocket query is a bearer token on brokers that
		// authenticate the handshake with one.
		let target = ConnectionTarget::websocket_tls(
			"broker.example",
			8084,
			"/mqtt?token=hunter2",
			tls,
		);
		let rendered = format!("{target:?}");
		assert!(!rendered.contains("hunter2"), "token leaked: {rendered}");
		assert!(!rendered.contains("75, 75"), "key leaked via the target");
		assert!(
			rendered.contains("/mqtt"),
			"the path itself should stay visible: {rendered}"
		);
	}

	#[test]
	fn target_accessors_report_host_and_port() {
		let target =
			ConnectionTarget::websocket("broker.example", 8083, "mqtt");
		assert_eq!(target.host(), Some("broker.example"));
		assert_eq!(target.port(), Some(8083));
	}

	#[test]
	fn websocket_normalizes_the_path_but_keeps_the_query() {
		let cases = [
			("mqtt", "/mqtt"),
			("/mqtt", "/mqtt"),
			("", "/"),
			// A query token authenticates the handshake on some brokers, so it
			// survives; a fragment has no meaning in a request URI.
			("/mqtt?token=abc", "/mqtt?token=abc"),
			("/mqtt#frag", "/mqtt"),
			("/mqtt?token=abc#frag", "/mqtt?token=abc"),
		];
		for (given, expected) in cases {
			let target = ConnectionTarget::websocket("h", 8083, given);
			assert_eq!(
				target.path_and_query.as_deref(),
				Some(expected),
				"input {given:?}"
			);
		}
	}

	#[test]
	fn websocket_brackets_a_bare_ipv6_host_exactly_once() {
		// Bracketing is what makes the assembled URL parse at all.
		assert_eq!(
			ConnectionTarget::websocket("::1", 8083, "/mqtt").host(),
			Some("[::1]")
		);
		assert_eq!(
			ConnectionTarget::websocket("[::1]", 8083, "/mqtt").host(),
			Some("[::1]")
		);
		assert_eq!(
			ConnectionTarget::websocket("broker.example", 8083, "/mqtt").host(),
			Some("broker.example")
		);
		// TCP hosts are left verbatim: nothing parses them as a URL, and both
		// backends want the bare form for `to_socket_addrs`.
		assert_eq!(ConnectionTarget::tcp("::1", 1883).host(), Some("::1"));
	}

	#[test]
	fn tls_is_carried_only_by_the_tls_constructors() {
		assert!(ConnectionTarget::tcp("h", 1883).tls.is_none());
		assert!(
			ConnectionTarget::websocket("h", 8083, "/mqtt")
				.tls
				.is_none()
		);
		assert!(
			ConnectionTarget::tls("h", 8883, TlsConfig::Default)
				.tls
				.is_some()
		);
		// `..Self::websocket(..)` is easy to write as `..Self::tcp(..)`, which
		// would compile and quietly produce a non-WebSocket target.
		let wss = ConnectionTarget::websocket_tls(
			"h",
			8084,
			"/mqtt",
			TlsConfig::Default,
		);
		assert!(wss.tls.is_some());
		assert_eq!(wss.path_and_query.as_deref(), Some("/mqtt"));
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
