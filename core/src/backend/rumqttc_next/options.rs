//! Validate connection options and build the protocol-specific rumqttc-next
//! broker and transport together.

use std::time::Duration;

#[cfg(any(feature = "tls-rustls", feature = "tls-rustls-no-provider"))]
use crate::client::connection_options::TlsConfig;
use crate::client::{
	connection_options::{
		ConnectionOptions, ConnectionTargetView, ProtocolVersion, SessionPolicy,
	},
	error::{CapabilityError, MqttClientError},
};

/// Select features once for the two protocol-specific transport types.
/// Both use the same TLS configuration.
enum TransportPlan {
	Tcp,
	#[cfg(any(feature = "tls-rustls", feature = "tls-rustls-no-provider"))]
	Tls(::rumqttc_v5_next::TlsConfiguration),
	#[cfg(feature = "websocket")]
	Ws,
	#[cfg(all(
		feature = "websocket",
		any(feature = "tls-rustls", feature = "tls-rustls-no-provider")
	))]
	Wss(::rumqttc_v5_next::TlsConfiguration),
}

impl TransportPlan {
	fn into_v4(self) -> ::rumqttc_v4_next::Transport {
		match self {
			| Self::Tcp => ::rumqttc_v4_next::Transport::Tcp,
			#[cfg(any(
				feature = "tls-rustls",
				feature = "tls-rustls-no-provider"
			))]
			| Self::Tls(config) => ::rumqttc_v4_next::Transport::Tls(config),
			#[cfg(feature = "websocket")]
			| Self::Ws => ::rumqttc_v4_next::Transport::Ws,
			#[cfg(all(
				feature = "websocket",
				any(
					feature = "tls-rustls",
					feature = "tls-rustls-no-provider"
				)
			))]
			| Self::Wss(config) => ::rumqttc_v4_next::Transport::Wss(config),
		}
	}

	fn into_v5(self) -> ::rumqttc_v5_next::Transport {
		match self {
			| Self::Tcp => ::rumqttc_v5_next::Transport::Tcp,
			#[cfg(any(
				feature = "tls-rustls",
				feature = "tls-rustls-no-provider"
			))]
			| Self::Tls(config) => ::rumqttc_v5_next::Transport::Tls(config),
			#[cfg(feature = "websocket")]
			| Self::Ws => ::rumqttc_v5_next::Transport::Ws,
			#[cfg(all(
				feature = "websocket",
				any(
					feature = "tls-rustls",
					feature = "tls-rustls-no-provider"
				)
			))]
			| Self::Wss(config) => ::rumqttc_v5_next::Transport::Wss(config),
		}
	}
}

/// WebSocket requires a WebSocket broker. Pairing its transport with a TCP
/// broker would fail only when polling the event loop.
enum BrokerPlan {
	Tcp {
		host: String,
		port: u16,
	},
	#[cfg(feature = "websocket")]
	Websocket(String),
}

/// The transport and the broker target are one decision; see [`BrokerPlan`].
struct ConnectionPlan {
	transport: TransportPlan,
	broker: BrokerPlan,
}

impl BrokerPlan {
	#[cfg(feature = "websocket")]
	fn websocket_url(url: &str) -> Self {
		// rumqttc-next takes a ws:// broker URL even for TLS. The Wss
		// transport carries the TLS configuration separately.
		let normalized = match url.strip_prefix("wss://") {
			| Some(rest) => format!("ws://{rest}"),
			| None => url.to_owned(),
		};
		Self::Websocket(normalized)
	}
}

impl ConnectionPlan {
	fn into_v4(
		self,
	) -> Result<
		(::rumqttc_v4_next::Broker, ::rumqttc_v4_next::Transport),
		MqttClientError,
	> {
		let broker = match self.broker {
			| BrokerPlan::Tcp { host, port } => {
				::rumqttc_v4_next::Broker::tcp(host, port)
			}
			#[cfg(feature = "websocket")]
			| BrokerPlan::Websocket(url) => ::rumqttc_v4_next::Broker::websocket(url)
				.map_err(websocket_url_error)?,
		};
		Ok((broker, self.transport.into_v4()))
	}

	fn into_v5(
		self,
	) -> Result<
		(::rumqttc_v5_next::Broker, ::rumqttc_v5_next::Transport),
		MqttClientError,
	> {
		let broker = match self.broker {
			| BrokerPlan::Tcp { host, port } => {
				::rumqttc_v5_next::Broker::tcp(host, port)
			}
			#[cfg(feature = "websocket")]
			| BrokerPlan::Websocket(url) => ::rumqttc_v5_next::Broker::websocket(url)
				.map_err(websocket_url_error)?,
		};
		Ok((broker, self.transport.into_v5()))
	}
}

/// `Broker::websocket` fails on a malformed URL. Both crates have their own
/// `OptionError`, so this takes the message rather than the type.
#[cfg(feature = "websocket")]
fn websocket_url_error(err: impl std::fmt::Display) -> MqttClientError {
	MqttClientError::ConfigurationValue(format!(
		"a WebSocket transport needs `host` to be a full `ws://…` URL (the \
		 backend rejected it: {err})"
	))
}

/// rumqttc-next sets keep-alive as whole seconds in a `u16`, not a `Duration`.
/// `validate_keep_alive` has already rejected everything under a second, and
/// `u16::MAX` seconds is ~18 hours, well past any usable keep-alive — so the
/// saturation below is unreachable for input this crate accepts.
fn keep_alive_secs(keep_alive: Duration) -> u16 {
	u16::try_from(keep_alive.as_secs()).unwrap_or(u16::MAX)
}

/// Validate and convert to MQTT v4 options.
pub(super) fn to_v4_options(
	o: &ConnectionOptions,
) -> Result<::rumqttc_v4_next::MqttOptions, MqttClientError> {
	if o.protocol == ProtocolVersion::V5 {
		return Err(MqttClientError::ConfigurationValue(
			"v5 options must be built with to_v5_options; use \
			 ProtocolVersion::V4 for this converter"
				.into(),
		));
	}
	validate_keep_alive(o)?;
	let clean_session = match o.session {
		| SessionPolicy::CleanPerConnection => true,
		| SessionPolicy::Resume => false,
		| SessionPolicy::ResumeFor(_) => {
			return Err(CapabilityError::RequiresV5 {
				feature: "session expiry (SessionPolicy::ResumeFor)",
			}
			.into());
		}
	};
	validate_persistent_client_id(o, !clean_session)?;

	let (broker, transport) = connection_plan(o.target_view())?.into_v4()?;
	let mut opts =
		::rumqttc_v4_next::MqttOptions::new(o.client_id.clone(), broker);
	opts.set_keep_alive(keep_alive_secs(o.keep_alive));
	opts.set_clean_session(clean_session);
	opts.set_transport(transport);
	if let Some(creds) = &o.credentials {
		opts.set_credentials(creds.username.clone(), creds.password.clone());
	}
	if let Some(will) = &o.last_will {
		opts.set_last_will(::rumqttc_v4_next::LastWill::new(
			will.topic.clone(),
			will.payload.clone(),
			will.qos.into(),
			will.retain,
		));
	}

	#[cfg(feature = "unstable-backend-api")]
	for tweak in o.backend_tweaks() {
		let mut backend_options =
			super::unstable::BackendOptions::V4(&mut opts);
		tweak(&mut backend_options);
	}

	Ok(opts)
}

/// Validate and convert to MQTT v5 options. The MQTT 5 counterpart of
/// [`to_v4_options`]; the factory branches on `protocol` and calls one or the
/// other.
pub(super) fn to_v5_options(
	o: &ConnectionOptions,
) -> Result<::rumqttc_v5_next::MqttOptions, MqttClientError> {
	validate_keep_alive(o)?;
	// v5 expresses session persistence as clean_start + session-expiry (in whole
	// seconds). `u32::MAX` is the spec's "never expire" sentinel.
	let (clean_start, session_expiry): (bool, u32) = match o.session {
		| SessionPolicy::CleanPerConnection => (true, 0),
		| SessionPolicy::Resume => (false, u32::MAX),
		| SessionPolicy::ResumeFor(d) => {
			// Round UP to whole seconds (per the `ResumeFor` doc), so a
			// sub-second request never collapses to 0 (= discard the session
			// immediately). Saturate just below the never-expire sentinel so a
			// large finite retention stays finite.
			let secs =
				d.as_secs().saturating_add((d.subsec_nanos() > 0) as u64);
			(false, secs.min(u32::MAX as u64 - 1) as u32)
		}
	};
	validate_persistent_client_id(o, !clean_start)?;

	let (broker, transport) = connection_plan(o.target_view())?.into_v5()?;
	let mut opts =
		::rumqttc_v5_next::MqttOptions::new(o.client_id.clone(), broker);
	opts.set_keep_alive(keep_alive_secs(o.keep_alive));
	opts.set_clean_start(clean_start);
	opts.set_session_expiry_interval(Some(session_expiry));
	opts.set_transport(transport);
	if let Some(creds) = &o.credentials {
		opts.set_credentials(creds.username.clone(), creds.password.clone());
	}
	if let Some(will) = &o.last_will {
		// The v5 `LastWill` is a distinct type from its v4 one — it
		// carries an extra (unused) properties slot — even though the two now
		// share a `QoS`.
		opts.set_last_will(::rumqttc_v5_next::LastWill::new(
			will.topic.clone(),
			will.payload.clone(),
			will.qos.into(),
			will.retain,
			None,
		));
	}

	// rumqttc-v5-next 0.35 clears the whole batch on a broker DISCONNECT,
	// including any earlier PUBLISH. Surface each packet before reading
	// the next one so the routing inbox can drain in wire order.
	opts.set_read_batch_size(1);

	// Leave application-supplied aliases alone.
	opts.set_topic_alias_policy(rumqttc_v5_next::TopicAliasPolicy::Disabled);

	#[cfg(feature = "unstable-backend-api")]
	for tweak in o.backend_tweaks() {
		let mut backend_options =
			super::unstable::BackendOptions::V5(&mut opts);
		tweak(&mut backend_options);
	}

	// Broker-only resumes cannot send SUBSCRIBE or QoS 1/2 PUBLISH.
	// Require matching local packet identifiers even after backend tweaks.
	opts.set_broker_session_resume_policy(
		rumqttc_v5_next::BrokerSessionResumePolicy::Strict,
	);
	Ok(opts)
}

/// Protocol-independent keep-alive validation shared by both converters. The
/// backend's `set_keep_alive` takes seconds and would silently truncate a
/// sub-second value to zero (= keep-alive disabled), so validate instead.
fn validate_keep_alive(o: &ConnectionOptions) -> Result<(), MqttClientError> {
	if !o.keep_alive.is_zero() && o.keep_alive < Duration::from_secs(1) {
		return Err(MqttClientError::ConfigurationValue(format!(
			"keep_alive must be zero (disabled) or at least 1 second, got {:?}",
			o.keep_alive
		)));
	}
	Ok(())
}

/// A persistent session is keyed by `client_id`; an empty id is meaningless.
/// Validate both protocols before v4 can panic in `set_clean_session`.
fn validate_persistent_client_id(
	o: &ConnectionOptions,
	is_persistent: bool,
) -> Result<(), MqttClientError> {
	if is_persistent && o.client_id.is_empty() {
		return Err(MqttClientError::ConfigurationValue(
			"a persistent session requires a non-empty client_id".into(),
		));
	}
	Ok(())
}

fn connection_plan(
	target: ConnectionTargetView<'_>,
) -> Result<ConnectionPlan, MqttClientError> {
	match target {
		| ConnectionTargetView::Tcp {
			host,
			port,
			tls: None,
		} => Ok(ConnectionPlan {
			transport: TransportPlan::Tcp,
			broker: BrokerPlan::Tcp {
				host: host.to_owned(),
				port,
			},
		}),
		| ConnectionTargetView::Tcp {
			host,
			port,
			tls: Some(tls),
		} => {
			#[cfg(any(
				feature = "tls-rustls",
				feature = "tls-rustls-no-provider"
			))]
			{
				Ok(ConnectionPlan {
					transport: TransportPlan::Tls(rustls_configuration(tls)),
					broker: BrokerPlan::Tcp {
						host: host.to_owned(),
						port,
					},
				})
			}
			#[cfg(not(any(
				feature = "tls-rustls",
				feature = "tls-rustls-no-provider"
			)))]
			{
				let _ = (tls, host, port);
				Err(tls_missing_error())
			}
		}
		| ConnectionTargetView::WebSocket { url, tls: None } => {
			#[cfg(feature = "websocket")]
			{
				Ok(ConnectionPlan {
					transport: TransportPlan::Ws,
					broker: BrokerPlan::websocket_url(url),
				})
			}
			#[cfg(not(feature = "websocket"))]
			{
				let _ = url;
				Err(MqttClientError::ConfigurationValue(
					"WebSocket support is not compiled in — enable the \
					 `websocket` feature on mqtt-typed-client"
						.into(),
				))
			}
		}
		| ConnectionTargetView::WebSocket {
			url,
			tls: Some(tls),
		} => {
			#[cfg(all(
				feature = "websocket",
				any(
					feature = "tls-rustls",
					feature = "tls-rustls-no-provider"
				)
			))]
			{
				Ok(ConnectionPlan {
					transport: TransportPlan::Wss(rustls_configuration(tls)),
					broker: BrokerPlan::websocket_url(url),
				})
			}
			#[cfg(all(
				feature = "websocket",
				not(any(
					feature = "tls-rustls",
					feature = "tls-rustls-no-provider"
				))
			))]
			{
				let _ = (tls, url);
				Err(tls_missing_error())
			}
			#[cfg(not(feature = "websocket"))]
			{
				let _ = (tls, url);
				Err(MqttClientError::ConfigurationValue(
					"TLS over WebSocket needs the `websocket` feature plus \
					 `tls-rustls` on mqtt-typed-client"
						.into(),
				))
			}
		}
	}
}

#[cfg(not(any(feature = "tls-rustls", feature = "tls-rustls-no-provider")))]
fn tls_missing_error() -> MqttClientError {
	#[cfg(feature = "tls-native")]
	{
		MqttClientError::ConfigurationValue(
			"`tls-native` compiles native-tls into the backend, but \
			 `Transport::Tls` maps to rustls only — either enable \
			 `tls-rustls`, or reach native TLS via the `unstable-backend-api` \
			 escape hatch (keep Transport::Tcp and set the backend transport \
			 in backend_tweak)"
				.into(),
		)
	}
	#[cfg(not(feature = "tls-native"))]
	{
		MqttClientError::ConfigurationValue(
			"TLS support is not compiled in — enable the `tls-rustls` feature \
			 on mqtt-typed-client"
				.into(),
		)
	}
}

#[cfg(any(feature = "tls-rustls", feature = "tls-rustls-no-provider"))]
fn rustls_configuration(
	tls: &TlsConfig,
) -> ::rumqttc_v5_next::TlsConfiguration {
	match tls {
		// Select rustls explicitly. TlsConfiguration has no Default impl
		// when both rustls and native TLS are enabled.
		| TlsConfig::Default => {
			::rumqttc_v5_next::TlsConfiguration::default_rustls()
		}
		| TlsConfig::Pem(pem) => ::rumqttc_v5_next::TlsConfiguration::Simple {
			ca: pem.ca.clone(),
			alpn: pem.alpn.clone(),
			client_auth: pem
				.client_auth
				.as_ref()
				.map(|auth| (auth.cert_chain.clone(), auth.key.clone())),
		},
		| TlsConfig::Rustls(config) => {
			::rumqttc_v5_next::TlsConfiguration::Rustls(config.config.clone())
		}
	}
}

#[cfg(test)]
mod tests {
	use mqtt_topic_engine::QoS;

	use super::*;
	#[cfg(any(
		feature = "tls-rustls",
		feature = "tls-rustls-no-provider",
		feature = "websocket"
	))]
	use crate::client::connection_options::Transport;
	use crate::client::connection_options::{Credentials, LastWillMessage};

	#[cfg(any(feature = "tls-rustls", feature = "tls-rustls-no-provider"))]
	#[test]
	fn pem_lowers_onto_simple_without_transposing_the_client_auth_pair() {
		use crate::client::connection_options::{PemClientAuth, PemTls};

		let lowered = rustls_configuration(&TlsConfig::Pem(
			PemTls::with_ca(vec![1, 1, 1])
				.with_client_auth(PemClientAuth {
					cert_chain: vec![2, 2, 2],
					key: vec![3, 3, 3],
				})
				.with_alpn([b"mqtt".to_vec()]),
		));

		let ::rumqttc_v5_next::TlsConfiguration::Simple {
			ca,
			alpn,
			client_auth,
		} = lowered
		else {
			panic!("Pem must lower onto TlsConfiguration::Simple");
		};
		assert_eq!(ca, vec![1, 1, 1]);
		assert_eq!(alpn, Some(vec![b"mqtt".to_vec()]));
		let (cert_chain, key) = client_auth.expect("client auth must survive");
		assert_eq!(
			cert_chain,
			vec![2, 2, 2],
			"cert must land in the cert slot"
		);
		assert_eq!(key, vec![3, 3, 3], "key must land in the key slot");
	}

	#[cfg(any(feature = "tls-rustls", feature = "tls-rustls-no-provider"))]
	#[test]
	fn pem_without_client_auth_stays_none() {
		use crate::client::connection_options::PemTls;

		let lowered =
			rustls_configuration(&TlsConfig::Pem(PemTls::with_ca(vec![1])));
		assert!(matches!(
			lowered,
			::rumqttc_v5_next::TlsConfiguration::Simple {
				client_auth: None,
				..
			}
		));
	}

	#[cfg(any(feature = "tls-rustls", feature = "tls-rustls-no-provider"))]
	#[test]
	fn transport_tls_carries_pem_all_the_way_into_the_plan() {
		use crate::client::connection_options::PemTls;

		let mut opts = ConnectionOptions::new("c", "h", 8883);
		opts.transport =
			Transport::Tls(TlsConfig::Pem(PemTls::with_ca(vec![7, 7, 7])));

		let plan = connection_plan(opts.target_view()).unwrap();
		let TransportPlan::Tls(::rumqttc_v5_next::TlsConfiguration::Simple {
			ca,
			..
		}) = plan.transport
		else {
			panic!("Transport::Tls(Pem) must reach the plan as Simple");
		};
		assert_eq!(ca, vec![7, 7, 7]);
	}

	#[test]
	fn to_backend_validates_instead_of_panicking() {
		// sub-second keep-alive (the backend would truncate it to "disabled")
		let mut opts = ConnectionOptions::new("c", "h", 1883);
		opts.keep_alive = Duration::from_millis(500);
		assert!(matches!(
			to_v4_options(&opts),
			Err(MqttClientError::ConfigurationValue(_))
		));

		// zero keep-alive is valid (disables keep-alive)
		let mut opts = ConnectionOptions::new("c", "h", 1883);
		opts.keep_alive = Duration::ZERO;
		assert!(to_v4_options(&opts).is_ok());

		// Resume with empty client_id
		let mut opts = ConnectionOptions::new("", "h", 1883);
		opts.session = SessionPolicy::Resume;
		assert!(matches!(
			to_v4_options(&opts),
			Err(MqttClientError::ConfigurationValue(_))
		));

		// ResumeFor is v5-only: on v4 it is a capability error.
		let mut opts = ConnectionOptions::new("c", "h", 1883);
		opts.session = SessionPolicy::ResumeFor(Duration::from_secs(60));
		assert!(matches!(
			to_v4_options(&opts),
			Err(MqttClientError::Capability(
				CapabilityError::RequiresV5 { .. }
			))
		));
	}

	#[test]
	fn to_v5_options_maps_session_policy() {
		let mut opts = ConnectionOptions::new("c", "h", 1883);
		opts.protocol = ProtocolVersion::V5;

		opts.session = SessionPolicy::CleanPerConnection;
		let v5 = to_v5_options(&opts).unwrap();
		assert!(v5.clean_start());
		assert_eq!(v5.session_expiry_interval(), Some(0));

		opts.session = SessionPolicy::Resume;
		let v5 = to_v5_options(&opts).unwrap();
		assert!(!v5.clean_start());
		assert_eq!(v5.session_expiry_interval(), Some(u32::MAX));
		assert_eq!(
			v5.broker_session_resume_policy(),
			rumqttc_v5_next::BrokerSessionResumePolicy::Strict
		);

		opts.session = SessionPolicy::ResumeFor(Duration::from_secs(90));
		let v5 = to_v5_options(&opts).unwrap();
		assert!(!v5.clean_start());
		assert_eq!(v5.session_expiry_interval(), Some(90));
	}

	#[test]
	fn to_v5_options_resume_for_rounds_up_and_saturates() {
		let mut opts = ConnectionOptions::new("c", "h", 1883);
		opts.protocol = ProtocolVersion::V5;

		// Sub-second must NOT collapse to 0 (which MQTT5 reads as "discard the
		// session immediately") — round up to 1s.
		opts.session = SessionPolicy::ResumeFor(Duration::from_millis(800));
		assert_eq!(
			to_v5_options(&opts).unwrap().session_expiry_interval(),
			Some(1)
		);

		// Fractional seconds round up.
		opts.session = SessionPolicy::ResumeFor(Duration::from_millis(2500));
		assert_eq!(
			to_v5_options(&opts).unwrap().session_expiry_interval(),
			Some(3)
		);

		// A huge finite retention must stay finite (below the u32::MAX
		// "never expire" sentinel that `Resume` uses).
		opts.session =
			SessionPolicy::ResumeFor(Duration::from_secs(u32::MAX as u64));
		assert_eq!(
			to_v5_options(&opts).unwrap().session_expiry_interval(),
			Some(u32::MAX - 1)
		);
	}

	#[test]
	fn to_v5_options_carries_keepalive_and_will() {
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

		let v5 = to_v5_options(&opts).unwrap();
		assert_eq!(v5.keep_alive(), Duration::from_secs(42));
		match v5.auth() {
			| ::rumqttc_v5_next::ConnectAuth::UsernamePassword {
				username,
				password,
			} => {
				assert_eq!(username, "user");
				assert_eq!(password.as_ref(), b"pass");
			}
			| other => panic!("expected username/password auth, got {other:?}"),
		}
		let will = v5.last_will().unwrap();
		assert_eq!(will.qos, rumqttc_v5_next::QoS::AtLeastOnce);
		assert!(will.retain);
	}

	#[test]
	fn to_v5_options_rejects_empty_client_id_on_resume() {
		let mut opts = ConnectionOptions::new("", "h", 1883);
		opts.protocol = ProtocolVersion::V5;
		opts.session = SessionPolicy::Resume;
		assert!(matches!(
			to_v5_options(&opts),
			Err(MqttClientError::ConfigurationValue(_))
		));
	}

	/// The WebSocket target lives in the BROKER on this backend, not in the
	/// transport. Building it from `(host, port)` yields a TCP broker, and the
	/// mismatch is invisible until `poll()` — every poll, forever, as
	/// `BrokerTransportMismatch` flattened into a generic network error. These
	/// assertions are the whole defence, because no unit test opens a socket.
	#[cfg(feature = "websocket")]
	#[test]
	fn websocket_transport_produces_a_websocket_broker() {
		let mut opts = ConnectionOptions::new(
			"c",
			"ws://broker.example.com:8000/mqtt",
			8000,
		);
		opts.protocol = ProtocolVersion::V5;
		opts.transport = Transport::Ws;
		let v5 = to_v5_options(&opts).unwrap();
		assert_eq!(
			v5.broker().websocket_url(),
			Some("ws://broker.example.com:8000/mqtt")
		);

		opts.protocol = ProtocolVersion::V4;
		let v4 = to_v4_options(&opts).unwrap();
		assert_eq!(
			v4.broker().websocket_url(),
			Some("ws://broker.example.com:8000/mqtt")
		);
	}

	/// `Broker::websocket` rejects a `wss://` URL outright — it wants `ws://`
	/// plus an explicit `Transport::Wss`.
	#[cfg(all(
		feature = "websocket",
		any(feature = "tls-rustls", feature = "tls-rustls-no-provider")
	))]
	#[test]
	fn wss_normalizes_the_broker_url_and_preserves_tls_for_both_protocols() {
		let mut opts = ConnectionOptions::new(
			"c",
			"wss://broker.example.com:8084/mqtt",
			8084,
		);
		opts.transport = Transport::Wss(TlsConfig::Default);
		let url = Some("ws://broker.example.com:8084/mqtt");

		opts.protocol = ProtocolVersion::V4;
		let v4 = to_v4_options(&opts).unwrap();
		assert_eq!(v4.broker().websocket_url(), url);
		assert!(matches!(v4.transport(), rumqttc_v4_next::Transport::Wss(_)));

		opts.protocol = ProtocolVersion::V5;
		let v5 = to_v5_options(&opts).unwrap();
		assert_eq!(v5.broker().websocket_url(), url);
		assert!(matches!(v5.transport(), rumqttc_v5_next::Transport::Wss(_)));
	}

	#[cfg(feature = "unstable-backend-api")]
	#[test]
	fn tweaks_receive_the_matching_protocol_options() {
		use crate::backend::unstable::BackendOptions;

		let mut opts = ConnectionOptions::new("c", "h", 1883);
		opts.backend_tweak(|options| match options {
			| BackendOptions::V4(v4) => {
				v4.set_keep_alive(14);
			}
			| BackendOptions::V5(v5) => {
				v5.set_keep_alive(15);
			}
		});

		opts.protocol = ProtocolVersion::V4;
		assert_eq!(
			to_v4_options(&opts).unwrap().keep_alive(),
			Duration::from_secs(14)
		);
		opts.protocol = ProtocolVersion::V5;
		assert_eq!(
			to_v5_options(&opts).unwrap().keep_alive(),
			Duration::from_secs(15)
		);
	}

	/// A plain TCP connection must NOT become a websocket broker.
	#[test]
	fn tcp_transport_produces_a_tcp_broker() {
		let mut opts = ConnectionOptions::new("c", "broker.example.com", 1883);
		opts.protocol = ProtocolVersion::V5;
		let v5 = to_v5_options(&opts).unwrap();
		assert_eq!(
			v5.broker().tcp_address(),
			Some(("broker.example.com", 1883))
		);
	}

	#[test]
	fn automatic_topic_aliasing_is_off() {
		let mut opts = ConnectionOptions::new("c", "h", 1883);
		opts.protocol = ProtocolVersion::V5;
		assert_eq!(
			to_v5_options(&opts).unwrap().topic_alias_policy(),
			rumqttc_v5_next::TopicAliasPolicy::Disabled
		);
	}
}
