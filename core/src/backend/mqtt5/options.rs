//! Lowering of the neutral [`ConnectionOptions`] onto mqtt5's `ConnectOptions`.
//!
//! Two shape differences from both rumqttc backends:
//!
//! - **The connection target is not part of the options.** mqtt5 takes the
//!   address as an argument to `connect()`, so this returns it alongside. That
//!   is the second backend to say the target wants to be one value rather than
//!   `host` + `port` + `transport` (DESIGN §11 point 1).
//! - **Their reconnect is turned OFF here**, which is a decision, not a
//!   default: reconnect stays the library's (DESIGN §6 #1).

use ::mqtt5::types::ConnectOptions;
use ::mqtt5::{ProtocolVersion as BackendProtocol, WillMessage};

use super::qos::to_backend;
use crate::client::connection_options::{
	ConnectionOptions, ProtocolVersion, SessionPolicy, Transport,
};
use crate::client::error::{CapabilityError, MqttClientError};

/// Where to connect, and how.
pub(super) struct Lowered {
	/// `host:port`, as mqtt5's `connect()` wants it.
	pub address: String,
	pub options: ConnectOptions,
}

pub(super) fn lower(
	options: &ConnectionOptions,
) -> Result<Lowered, MqttClientError> {
	// v0 is v5-only. This is a PoC limitation, NOT the backend's: mqtt5 has
	// spoken v3.1.1 since 0.12.0. The eventual policy is DESIGN §6 #7 — allow
	// v4 and withhold `DeferredAck` — but their v4 path has no integration
	// tests upstream, so proving it is a separate piece of work with its own
	// test matrix rather than a line in this function.
	if options.protocol != ProtocolVersion::V5 {
		return Err(CapabilityError::RequiresV5 {
			feature: "the mqtt5 backend (v0 speaks MQTT 5 only)",
		}
		.into());
	}

	// TLS and WebSocket are rejected here as well as by the `compile_error!` in
	// `backend/mod.rs`. That one fires on the FEATURE; this one catches a build
	// with the transport features off that still asks for `Transport::Tls` —
	// unreachable today, since `TlsConfig` needs a `tls-*` feature to name, but
	// the match must be exhaustive and a silent downgrade to plaintext would be
	// the worst possible answer.
	let transport_unsupported = match options.transport {
		| Transport::Tcp => None,
		| Transport::Ws => Some("WebSocket"),
		| Transport::Tls(_) => Some("TLS"),
		| Transport::Wss(_) => Some("WebSocket over TLS"),
	};
	if let Some(transport) = transport_unsupported {
		return Err(MqttClientError::ConfigurationValue(format!(
			"the mqtt5 backend does not support {transport} yet — v0 is \
			 plaintext TCP only"
		)));
	}

	let mut lowered = ConnectOptions::new(options.client_id.clone())
		.with_protocol_version(BackendProtocol::V5)
		.with_keep_alive(options.keep_alive)
		// Not a default we inherited: the library owns reconnect on every
		// backend, so theirs must be silent. With this off their monitor task
		// is never spawned at all.
		.with_automatic_reconnect(false);

	lowered = match options.session {
		| SessionPolicy::CleanPerConnection => lowered
			.with_clean_start(true)
			.with_session_expiry_interval(0),
		| SessionPolicy::Resume => lowered
			.with_clean_start(false)
			.with_session_expiry_interval(u32::MAX),
		| SessionPolicy::ResumeFor(duration) => {
			// Round UP to whole seconds, matching the facade's documented
			// contract. Rounding down would silently shorten a session the
			// caller asked to keep.
			let secs =
				duration.as_secs() + u64::from(duration.subsec_nanos() > 0);
			lowered
				.with_clean_start(false)
				.with_session_expiry_interval(
					u32::try_from(secs).unwrap_or(u32::MAX),
				)
		}
	};

	if let Some(credentials) = &options.credentials {
		lowered = lowered.with_credentials(
			credentials.username.clone(),
			credentials.password.as_bytes(),
		);
	}

	if let Some(will) = &options.last_will {
		let mut backend_will =
			WillMessage::new(will.topic.clone(), will.payload.clone());
		backend_will.qos = to_backend(will.qos);
		backend_will.retain = will.retain;
		lowered = lowered.with_will(backend_will);
	}

	#[cfg(feature = "unstable-backend-api")]
	for tweak in options.backend_tweaks() {
		tweak(&mut super::unstable::BackendOptions::Mqtt5(&mut lowered));
	}

	Ok(Lowered {
		address: format!("{}:{}", options.host, options.port),
		options: lowered,
	})
}
