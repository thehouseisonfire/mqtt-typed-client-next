//! Lowering of the neutral [`ConnectionOptions`] onto the fork's per-protocol
//! `MqttOptions`, plus the validation that exists to pre-empt the backend's
//! assert-panics.
//!
//! Free functions for the same reason as in the upstream sibling — see
//! `error.rs`.
//!
//! Three fork-specific shapes drive the differences from that sibling:
//! `MqttOptions::new` takes the broker as one `impl Into<Broker>` value rather
//! than a host and a port; keep-alive is set as whole `u16` seconds rather than
//! a `Duration`; and the password is `impl Into<Bytes>`, with no `credentials()`
//! getter to read the mapping back.

use std::time::Duration;

use super::qos;
#[cfg(any(feature = "tls-rustls", feature = "tls-rustls-no-provider"))]
use crate::client::connection_options::TlsConfig;
use crate::client::{
	connection_options::{
		ConnectionOptions, ProtocolVersion, SessionPolicy, Transport,
	},
	error::{CapabilityError, MqttClientError},
};

/// Upstream shares ONE `Transport` enum between its protocol stacks; the fork
/// gives each protocol crate its own, while `TlsConfiguration` stays shared via
/// `rumqttc-core`. Feature-gated transport selection therefore has to happen
/// once, into this neutral plan, and be lowered per protocol afterwards —
/// otherwise every `cfg` block would exist twice.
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

/// The fork sets keep-alive as whole seconds in a `u16`, not a `Duration`.
/// `validate_keep_alive` has already rejected everything under a second, and
/// `u16::MAX` seconds is ~18 hours, well past any usable keep-alive — so the
/// saturation below is unreachable for input this crate accepts.
fn keep_alive_secs(keep_alive: Duration) -> u16 {
	u16::try_from(keep_alive.as_secs()).unwrap_or(u16::MAX)
}

/// Validate and convert to the fork's v4 options.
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

	let mut opts = ::rumqttc_v4_next::MqttOptions::new(
		o.client_id.clone(),
		(o.host.clone(), o.port),
	);
	opts.set_keep_alive(keep_alive_secs(o.keep_alive));
	opts.set_clean_session(clean_session);
	opts.set_transport(backend_transport(o)?.into_v4());
	if let Some(creds) = &o.credentials {
		opts.set_credentials(creds.username.clone(), creds.password.clone());
	}
	if let Some(will) = &o.last_will {
		opts.set_last_will(::rumqttc_v4_next::LastWill::new(
			will.topic.clone(),
			will.payload.clone(),
			qos::to_backend(will.qos),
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

/// Validate and convert to the fork's v5 options. The MQTT 5 counterpart of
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

	let mut opts = ::rumqttc_v5_next::MqttOptions::new(
		o.client_id.clone(),
		(o.host.clone(), o.port),
	);
	opts.set_keep_alive(keep_alive_secs(o.keep_alive));
	opts.set_clean_start(clean_start);
	opts.set_session_expiry_interval(Some(session_expiry));
	opts.set_transport(backend_transport(o)?.into_v5());
	if let Some(creds) = &o.credentials {
		opts.set_credentials(creds.username.clone(), creds.password.clone());
	}
	if let Some(will) = &o.last_will {
		// The fork's v5 `LastWill` is a distinct type from its v4 one — it
		// carries an extra (unused) properties slot — even though the two now
		// share a `QoS`.
		opts.set_last_will(::rumqttc_v5_next::LastWill::new(
			will.topic.clone(),
			will.payload.clone(),
			qos::to_backend(will.qos),
			will.retain,
			None,
		));
	}

	// Automatic client-side topic aliasing is left OFF, matching upstream, which
	// has no such mechanism at all: a facade that quietly rewrote topics would
	// diverge between backends. `auto_topic_aliases` already defaults to false
	// in 0.33.3, so this is not a behaviour change — it is a guard against the
	// default moving, and the reason `TopicAliasPolicy` is NOT set here (its
	// value is inert while the switch above is off, and pinning it would be the
	// thing that breaks on a version bump).
	opts.set_auto_topic_aliases(false);

	#[cfg(feature = "unstable-backend-api")]
	for tweak in o.backend_tweaks() {
		let mut backend_options =
			super::unstable::BackendOptions::V5(&mut opts);
		tweak(&mut backend_options);
	}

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

/// A persistent session is keyed by `client_id`; an empty id is meaningless and
/// the backend's clean-session/clean-start setters assert on it.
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

fn backend_transport(
	o: &ConnectionOptions,
) -> Result<TransportPlan, MqttClientError> {
	match &o.transport {
		| Transport::Tcp => Ok(TransportPlan::Tcp),
		| Transport::Tls(tls) => {
			#[cfg(any(
				feature = "tls-rustls",
				feature = "tls-rustls-no-provider"
			))]
			{
				Ok(TransportPlan::Tls(rustls_configuration(tls)))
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
		| Transport::Ws => {
			#[cfg(feature = "websocket")]
			{
				Ok(TransportPlan::Ws)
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
				Ok(TransportPlan::Wss(rustls_configuration(tls)))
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
fn rustls_configuration(
	tls: &TlsConfig,
) -> ::rumqttc_v5_next::TlsConfiguration {
	match tls {
		// `default_rustls()`, NOT `default()`. The fork withdraws its `Default`
		// impl when `use-rustls-no-provider` and `use-native-tls` are BOTH on,
		// deliberately refusing to pick a stack for you — so `default()` stops
		// compiling exactly in the configuration our full feature set builds.
		// Naming rustls explicitly is also what this crate documents:
		// `Transport::Tls` maps to rustls only, and native TLS is reachable
		// through the `unstable-backend-api` escape hatch (see
		// `tls_missing_error`). Upstream's `Default` is gated on rustls alone,
		// so its sibling has no equivalent hazard.
		| TlsConfig::Default => {
			::rumqttc_v5_next::TlsConfiguration::default_rustls()
		}
		| TlsConfig::Rustls(config) => {
			::rumqttc_v5_next::TlsConfiguration::Rustls(config.config.clone())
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
		// FINDING (commit G): the upstream sibling also asserts the credentials
		// reached the options. The fork dropped the `credentials()` getter from
		// `MqttOptions` (only `last_will()` and `client_id()` survive), so that
		// assertion has no equivalent here — a mapping bug in the credentials
		// path would go uncaught by unit tests on this backend. Raised with the
		// maintainer in thehouseisonfire/rumqtt#10.
		let will = v5.last_will().unwrap();
		assert_eq!(will.qos, qos::to_backend(QoS::AtLeastOnce));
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

	/// Automatic topic aliasing must stay off: upstream cannot do it at all, and
	/// a facade that rewrote topics on one backend only would not be one facade.
	#[test]
	fn automatic_topic_aliasing_is_off() {
		let mut opts = ConnectionOptions::new("c", "h", 1883);
		opts.protocol = ProtocolVersion::V5;
		assert!(!to_v5_options(&opts).unwrap().auto_topic_aliases());
	}
}
