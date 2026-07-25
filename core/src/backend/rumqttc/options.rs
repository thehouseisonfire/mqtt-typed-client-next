//! Lowering of the neutral [`ConnectionOptions`] onto `rumqttc`'s per-protocol
//! `MqttOptions`, plus the validation that exists to pre-empt rumqttc's
//! assert-panics.

use std::time::Duration;

#[cfg(any(feature = "tls-rustls", feature = "tls-rustls-no-provider"))]
use crate::client::connection_options::TlsConfig;
use crate::client::{
	connection_options::{
		ConnectionOptions, ProtocolVersion, SessionPolicy, Transport,
	},
	error::{CapabilityError, MqttClientError},
};

impl ConnectionOptions {
	/// Validate and convert to rumqttc v4 options.
	pub(crate) fn to_backend_v4(
		&self,
	) -> Result<::rumqttc::MqttOptions, MqttClientError> {
		if self.protocol == ProtocolVersion::V5 {
			return Err(MqttClientError::ConfigurationValue(
				"v5 options must be built with to_backend_v5; use \
				 ProtocolVersion::V4 for this converter"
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

		let mut opts = ::rumqttc::MqttOptions::new(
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
			opts.set_last_will(::rumqttc::LastWill::new(
				will.topic.clone(),
				will.payload.clone(),
				will.qos.to_rumqttc(),
				will.retain,
			));
		}

		#[cfg(feature = "unstable-backend-api")]
		for tweak in self.backend_tweaks() {
			let mut backend_options =
				super::unstable::BackendOptions::V4(&mut opts);
			tweak(&mut backend_options);
		}

		Ok(opts)
	}

	/// Validate and convert to rumqttc v5 options. The MQTT 5 counterpart of
	/// [`to_backend_v4`](Self::to_backend_v4); the backend enum branches on
	/// `protocol` and calls one or the other.
	pub(crate) fn to_backend_v5(
		&self,
	) -> Result<::rumqttc::v5::MqttOptions, MqttClientError> {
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

		let mut opts = ::rumqttc::v5::MqttOptions::new(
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
			opts.set_last_will(::rumqttc::v5::mqttbytes::v5::LastWill::new(
				will.topic.clone(),
				will.payload.clone(),
				will.qos.to_rumqttc_v5(),
				will.retain,
				None,
			));
		}

		#[cfg(feature = "unstable-backend-api")]
		for tweak in self.backend_tweaks() {
			let mut backend_options =
				super::unstable::BackendOptions::V5(&mut opts);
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
				"a persistent session requires a non-empty client_id".into(),
			));
		}
		Ok(())
	}

	fn backend_transport(
		&self,
	) -> Result<::rumqttc::Transport, MqttClientError> {
		match &self.transport {
			| Transport::Tcp => Ok(::rumqttc::Transport::Tcp),
			| Transport::Tls(tls) => {
				#[cfg(any(
					feature = "tls-rustls",
					feature = "tls-rustls-no-provider"
				))]
				{
					Ok(::rumqttc::Transport::Tls(Self::rustls_configuration(
						tls,
					)))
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
			| Transport::Wss(tls) => {
				#[cfg(all(
					feature = "websocket",
					any(
						feature = "tls-rustls",
						feature = "tls-rustls-no-provider"
					)
				))]
				{
					Ok(::rumqttc::Transport::Wss(Self::rustls_configuration(
						tls,
					)))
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
				 `Transport::Tls` maps to rustls only — either enable \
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
	fn rustls_configuration(tls: &TlsConfig) -> ::rumqttc::TlsConfiguration {
		match tls {
			| TlsConfig::Default => ::rumqttc::TlsConfiguration::default(),
			| TlsConfig::Rustls(config) => {
				::rumqttc::TlsConfiguration::Rustls(config.config.clone())
			}
		}
	}
}

#[cfg(test)]
mod tests {
	use mqtt_topic_engine::QoS;

	use super::*;
	use crate::client::connection_options::{Credentials, LastWillMessage};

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

		// ResumeFor is v5-only: on v4 it is a capability error.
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
