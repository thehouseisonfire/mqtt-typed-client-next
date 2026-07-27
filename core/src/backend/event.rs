//! Protocol-neutral events crossing the backend seam.
//!
//! Defined outside any backend module on purpose: every backend normalizes
//! into these, and none of them may appear in the shape of these types.

use bytes::Bytes;

use crate::{
	connection_state::DisconnectReasonCode, message_meta::RawMeta,
	routing::grant::SubReasonCode,
};

/// Who initiated a terminating disconnect. Any protocol-specific detail (the v5
/// reason code) rides [`BackendEvent::Disconnected`], not this enum.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DisconnectInitiator {
	/// The broker sent a DISCONNECT.
	Broker,
	/// We sent a DISCONNECT (via `MqttConnection::shutdown`).
	Client,
}

/// A protocol-neutral event yielded by
/// [`MqttEventSource::poll`](super::MqttEventSource::poll).
///
/// Each backend's normalizers are pure — they construct this and never log or
/// touch shared state, which keeps them unit-testable.
///
/// The `Message` variant is larger than the rest (it carries the v5 metadata
/// inline), but exactly one `BackendEvent` exists at a time — it is returned by
/// value from `poll` and immediately consumed in `run`, never collected — so the
/// size disparity the lint guards against does not apply, and boxing would add a
/// per-message allocation on the hot path.
#[allow(clippy::large_enum_variant)]
pub(crate) enum BackendEvent {
	/// A CONNACK carrying a success code (bootstrap or reconnect).
	Connected {
		/// Broker resumed a prior session rather than starting clean.
		session_present: bool,
	},
	/// An inbound application message.
	Message {
		topic: String,
		payload: Bytes,
		meta: RawMeta,
	},
	/// The connection is terminating. `reason_code` is `Some` only for a v5
	/// broker DISCONNECT that carried a reason code.
	Disconnected {
		initiator: DisconnectInitiator,
		reason_code: Option<DisconnectReasonCode>,
	},
	/// A poll that made progress but needs no further handling (ping, ack, a
	/// non-success CONNACK on the Ok path — impossible today, see below — or a
	/// dropped non-UTF-8 v5 message).
	#[cfg_attr(
		not(any(
			feature = "backend-rumqttc",
			feature = "backend-rumqttc-next"
		)),
		allow(dead_code, reason = "no analogue on the mqtt5 backend")
	)]
	Progress,
	/// A SUBACK was observed. `failures` holds the reason code for each filter
	/// the broker REJECTED (granted filters are dropped by the normalizer — a
	/// grant is not a notice), so an empty list means every filter was granted.
	///
	/// Internal-only (§3a): the SUBACK is not correlatable to the `subscribe()`
	/// that triggered it in 0.4, so this drives a `run`-loop `warn!` rather than
	/// any public per-subscriber event. QoS downgrades are NOT surfaced — that
	/// needs the requested QoS, which only correlation (Track B) can supply.
	#[cfg_attr(
		not(any(
			feature = "backend-rumqttc",
			feature = "backend-rumqttc-next"
		)),
		allow(dead_code, reason = "no analogue on the mqtt5 backend")
	)]
	SubAckObserved { failures: Vec<SubReasonCode> },
	// RESERVED (Track B): `AckNotice(..)` lands here additively with the
	// tracked-notice backend.
}
