//! Lowering of the neutral [`ConnectionOptions`] onto `rumqttc`'s per-protocol
//! `MqttOptions`, plus the validation that exists to pre-empt rumqttc's
//! assert-panics.
//!
//! Free functions rather than inherent methods on `ConnectionOptions`: see
//! `error.rs` for why the facade types must not carry per-backend constructors.

use std::time::Duration;

use super::qos;
#[cfg(any(feature = "tls-rustls", feature = "tls-rustls-no-provider"))]
use crate::client::connection_options::TlsConfig;
use crate::client::{
	connection_options::{
		ConnectionOptions, ConnectionTargetView, ProtocolVersion, SessionPolicy,
	},
	error::{CapabilityError, MqttClientError},
};

/// Validate and convert to rumqttc v4 options.
pub(super) fn to_v4_options(
	o: &ConnectionOptions,
) -> Result<::rumqttc::MqttOptions, MqttClientError> {
	if o.protocol == ProtocolVersion::V5 {
		return Err(MqttClientError::ConfigurationValue(
			"v5 options must be built with to_backend_v5; use \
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

	let target = o.target_view();
	let (broker_addr, port) = broker_addr(target);
	let mut opts =
		::rumqttc::MqttOptions::new(o.client_id.clone(), broker_addr, port);
	opts.set_keep_alive(o.keep_alive);
	opts.set_clean_session(clean_session);
	opts.set_transport(backend_transport(target)?);
	if let Some(creds) = &o.credentials {
		opts.set_credentials(&creds.username, &creds.password);
	}
	if let Some(will) = &o.last_will {
		opts.set_last_will(::rumqttc::LastWill::new(
			will.topic.clone(),
			will.payload.clone(),
			qos::to_backend_v4(will.qos),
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

/// Validate and convert to rumqttc v5 options. The MQTT 5 counterpart of
/// [`to_v4_options`]; the factory branches on `protocol` and calls one or the
/// other.
pub(super) fn to_v5_options(
	o: &ConnectionOptions,
) -> Result<::rumqttc::v5::MqttOptions, MqttClientError> {
	validate_keep_alive(o)?;
	// v5 expresses session persistence as clean_start + session-expiry
	// (in whole seconds). `u32::MAX` is the spec's "never expire" sentinel.
	let (clean_start, session_expiry): (bool, u32) = match o.session {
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
	validate_persistent_client_id(o, !clean_start)?;

	let target = o.target_view();
	let (broker_addr, port) = broker_addr(target);
	let mut opts =
		::rumqttc::v5::MqttOptions::new(o.client_id.clone(), broker_addr, port);
	opts.set_keep_alive(o.keep_alive);
	opts.set_clean_start(clean_start);
	opts.set_session_expiry_interval(Some(session_expiry));
	opts.set_transport(backend_transport(target)?);
	if let Some(creds) = &o.credentials {
		opts.set_credentials(creds.username.clone(), creds.password.clone());
	}
	if let Some(will) = &o.last_will {
		// v5 `LastWill` is a distinct type from v4 — its QoS goes through
		// the v5 QoS converter and it carries an extra (unused) properties
		// slot.
		opts.set_last_will(::rumqttc::v5::mqttbytes::v5::LastWill::new(
			will.topic.clone(),
			will.payload.clone(),
			qos::to_backend_v5(will.qos),
			will.retain,
			None,
		));
	}

	#[cfg(feature = "unstable-backend-api")]
	for tweak in o.backend_tweaks() {
		let mut backend_options =
			super::unstable::BackendOptions::V5(&mut opts);
		tweak(&mut backend_options);
	}

	Ok(opts)
}

/// Protocol-independent keep-alive validation shared by both converters.
/// rumqttc's `set_keep_alive` asserts (zero | >= 1s); validate instead of
/// inheriting the panic.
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
/// Only v4's `set_clean_session` actually asserts on it — `set_clean_start` is a
/// plain setter — so this is half panic-prevention and half refusing to send a
/// request no broker can honour.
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

/// What upstream calls `broker_addr` — a host name for TCP, and the whole URL
/// for WebSocket, which is the shape upstream wants and the reason the neutral
/// facade could get away with one `host` field for so long.
fn broker_addr(target: ConnectionTargetView<'_>) -> (&str, u16) {
	match target {
		| ConnectionTargetView::Tcp { host, port, .. } => (host, port),
		| ConnectionTargetView::WebSocket { url, port, .. } => (url, port),
	}
}

fn backend_transport(
	target: ConnectionTargetView<'_>,
) -> Result<::rumqttc::Transport, MqttClientError> {
	match target {
		| ConnectionTargetView::Tcp { tls: None, .. } => {
			Ok(::rumqttc::Transport::Tcp)
		}
		| ConnectionTargetView::Tcp { tls: Some(tls), .. } => {
			#[cfg(any(
				feature = "tls-rustls",
				feature = "tls-rustls-no-provider"
			))]
			{
				Ok(::rumqttc::Transport::Tls(rustls_configuration(tls)))
			}
			#[cfg(not(any(
				feature = "tls-rustls",
				feature = "tls-rustls-no-provider"
			)))]
			{
				let _ = tls;
				Err(tls_missing_error())
			}
		}
		| ConnectionTargetView::WebSocket { tls: None, .. } => {
			#[cfg(feature = "websocket")]
			{
				Ok(::rumqttc::Transport::Ws)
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
		| ConnectionTargetView::WebSocket { tls: Some(tls), .. } => {
			#[cfg(all(
				feature = "websocket",
				any(
					feature = "tls-rustls",
					feature = "tls-rustls-no-provider"
				)
			))]
			{
				Ok(::rumqttc::Transport::Wss(rustls_configuration(tls)))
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
				Err(tls_missing_error())
			}
			#[cfg(not(feature = "websocket"))]
			{
				let _ = tls;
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
fn rustls_configuration(tls: &TlsConfig) -> ::rumqttc::TlsConfiguration {
	match tls {
		| TlsConfig::Default => ::rumqttc::TlsConfiguration::default(),
		// Field-for-field, which is why `PemTls` has the shape it has — see
		// DESIGN §8 #4.
		| TlsConfig::Pem(pem) => ::rumqttc::TlsConfiguration::Simple {
			ca: pem.ca.clone(),
			alpn: pem.alpn.clone(),
			client_auth: pem
				.client_auth
				.as_ref()
				.map(|auth| (auth.cert_chain.clone(), auth.key.clone())),
		},
		| TlsConfig::Rustls(config) => {
			::rumqttc::TlsConfiguration::Rustls(config.config.clone())
		}
	}
}

#[cfg(test)]
mod tests {
	use mqtt_topic_engine::QoS;

	use super::*;
	// `Transport` is still the public way to say this; the lowerings just no
	// longer see it, having moved onto the neutral view (S3a).
	use crate::client::connection_options::{
		Credentials, LastWillMessage, Transport,
	};

	#[test]
	fn to_backend_validates_instead_of_panicking() {
		// sub-second keep-alive (rumqttc would assert)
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

		// Resume with empty client_id (rumqttc would assert)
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
	fn to_backend_v5_maps_session_policy() {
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

		opts.session = SessionPolicy::ResumeFor(Duration::from_secs(90));
		let v5 = to_v5_options(&opts).unwrap();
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

		let v5 = to_v5_options(&opts).unwrap();
		assert_eq!(v5.keep_alive(), Duration::from_secs(42));
		let creds = v5.credentials().unwrap();
		assert_eq!(creds.username, "user");
		let will = v5.last_will().unwrap();
		assert_eq!(will.qos, qos::to_backend_v5(QoS::AtLeastOnce));
		assert!(will.retain);
	}

	/// The mapping is field-for-field, so the risk is not arithmetic — it is
	/// putting the key where the certificate belongs, which upstream's
	/// `(Vec<u8>, Vec<u8>)` makes easy and which a handshake failure would not
	/// name. Distinct byte patterns per field are what makes that visible here.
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

		let ::rumqttc::TlsConfiguration::Simple {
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
			::rumqttc::TlsConfiguration::Simple {
				client_auth: None,
				..
			}
		));
	}

	/// The two tests above call the private helper, so they would still pass if
	/// the `Transport::Tls` arm dropped the config on the floor. This one goes
	/// through the real entry point.
	#[cfg(any(feature = "tls-rustls", feature = "tls-rustls-no-provider"))]
	#[test]
	fn transport_tls_carries_pem_all_the_way_into_mqtt_options() {
		use crate::client::connection_options::PemTls;

		let mut opts = ConnectionOptions::new("c", "h", 8883);
		opts.transport =
			Transport::Tls(TlsConfig::Pem(PemTls::with_ca(vec![7, 7, 7])));

		let ::rumqttc::Transport::Tls(::rumqttc::TlsConfiguration::Simple {
			ca,
			..
		}) = to_v4_options(&opts).unwrap().transport()
		else {
			panic!("Transport::Tls(Pem) must reach the backend as Simple");
		};
		assert_eq!(ca, vec![7, 7, 7]);
	}

	#[test]
	fn to_backend_v5_rejects_empty_client_id_on_resume() {
		let mut opts = ConnectionOptions::new("", "h", 1883);
		opts.protocol = ProtocolVersion::V5;
		opts.session = SessionPolicy::Resume;
		assert!(matches!(
			to_v5_options(&opts),
			Err(MqttClientError::ConfigurationValue(_))
		));
	}
}
