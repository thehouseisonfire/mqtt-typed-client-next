//! Events shared by the MQTT 3.1.1 and MQTT 5 event loops.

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
/// [`BackendEventLoop::poll`](super::BackendEventLoop::poll).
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
	Progress,
	/// Connection-wide diagnostics, including rejected renewals. Individual
	/// subscribers receive the result through the tracked notice.
	SubAckObserved { failures: Vec<SubReasonCode> },
}
