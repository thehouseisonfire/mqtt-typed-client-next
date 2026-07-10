//! Observable connection lifecycle state.
//!
//! Published on a [`tokio::sync::watch`] channel and read via
//! [`MqttClient::connection_state`](crate::MqttClient::connection_state). The
//! channel is level-triggered: consumers observe the latest state, and rapid
//! intermediate transitions (e.g. `Reconnecting{1}` → `Reconnecting{2}`) may
//! collapse. The terminal [`ConnectionState::Disconnected`] is never missed —
//! `watch` always retains the last value.

/// The connection's current lifecycle state.
///
/// Designed v5-first: every variant is `#[non_exhaustive]` so protocol-5 fields
/// (reason codes, properties) can be added without a breaking change.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConnectionState {
	/// The connection is up. `session_present` reports whether the broker
	/// resumed an existing session (v4 CONNACK today; v5 CONNACK identically
	/// later) — `false` means a clean session, so subscriptions were
	/// re-established by the client.
	#[non_exhaustive]
	Connected {
		/// Broker resumed a prior session rather than starting a clean one.
		session_present: bool,
	},

	/// The connection was lost and the backend is retrying. `attempt` is the
	/// number of *consecutive poll failures since the last successful poll*; it
	/// resets to 0 on any success (a reconnect, a delivered message, or another
	/// notification). It is tracked separately from the internal error counter
	/// that drives backoff and [`DisconnectReason::MaxErrorsExceeded`], so a
	/// broker that keeps reconnecting is not permanently killed yet a truly
	/// unreachable broker still terminates.
	#[non_exhaustive]
	Reconnecting {
		/// Consecutive poll failures since the last successful poll.
		attempt: u32,
	},

	/// Terminal. The event loop has exited; no further transitions occur and
	/// every subscriber's `receive()` now yields `None`.
	#[non_exhaustive]
	Disconnected {
		/// Why the event loop terminated.
		reason: DisconnectReason,
	},
}

/// Why the connection reached its terminal [`ConnectionState::Disconnected`].
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DisconnectReason {
	/// [`MqttConnection::shutdown`](crate::MqttConnection::shutdown) was called
	/// (the outgoing-DISCONNECT path).
	CleanShutdown,

	/// The broker sent a DISCONNECT with a non-recoverable reason (a recoverable
	/// one triggers a reconnect instead of this terminal state).
	///
	/// `reason_code` is `None` on MQTT 3.1.1 (which has no disconnect reason
	/// code) and always `Some` on MQTT 5 — a bare v5 DISCONNECT decodes as
	/// `NormalDisconnection`, not an absent code.
	#[non_exhaustive]
	BrokerDisconnected {
		/// The MQTT 5 disconnect reason code (always present on v5).
		reason_code: Option<DisconnectReasonCode>,
	},

	/// The event loop terminated after too many consecutive poll errors.
	#[non_exhaustive]
	MaxErrorsExceeded {
		/// The consecutive-error count at termination.
		errors: u32,
	},
}

/// MQTT 5 DISCONNECT reason code, surfaced on
/// [`DisconnectReason::BrokerDisconnected`].
///
/// Modeled as the MQTT 5 reason-code set; MQTT 3.1.1 has no disconnect reason
/// code, so this is only ever populated on a v5 connection.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DisconnectReasonCode {
	/// Normal disconnection (`0x00`)
	NormalDisconnection,
	/// Disconnect with Will Message (`0x04`)
	DisconnectWithWillMessage,
	/// Unspecified error (`0x80`)
	UnspecifiedError,
	/// Malformed packet (`0x81`)
	MalformedPacket,
	/// Protocol error (`0x82`)
	ProtocolError,
	/// Implementation-specific error (`0x83`)
	ImplementationSpecificError,
	/// Not authorized (`0x87`)
	NotAuthorized,
	/// Server busy (`0x89`)
	ServerBusy,
	/// Server shutting down (`0x8B`)
	ServerShuttingDown,
	/// Keep-alive timeout (`0x8D`)
	KeepAliveTimeout,
	/// Session taken over by another connection with the same client id (`0x8E`)
	SessionTakenOver,
	/// Topic filter invalid (`0x8F`)
	TopicFilterInvalid,
	/// Topic name invalid (`0x90`)
	TopicNameInvalid,
	/// Receive maximum exceeded (`0x93`)
	ReceiveMaximumExceeded,
	/// Topic alias invalid (`0x94`)
	TopicAliasInvalid,
	/// Packet too large (`0x95`)
	PacketTooLarge,
	/// Message rate too high (`0x96`)
	MessageRateTooHigh,
	/// Quota exceeded (`0x97`)
	QuotaExceeded,
	/// Administrative action (`0x98`)
	AdministrativeAction,
	/// Payload format invalid (`0x99`)
	PayloadFormatInvalid,
	/// Retain not supported (`0x9A`)
	RetainNotSupported,
	/// QoS not supported (`0x9B`)
	QoSNotSupported,
	/// Use another server (`0x9C`)
	UseAnotherServer,
	/// Server moved (`0x9D`)
	ServerMoved,
	/// Shared subscriptions not supported (`0x9E`)
	SharedSubscriptionNotSupported,
	/// Connection rate exceeded (`0x9F`)
	ConnectionRateExceeded,
	/// Maximum connect time exceeded (`0xA0`)
	MaximumConnectTime,
	/// Subscription identifiers not supported (`0xA1`)
	SubscriptionIdentifiersNotSupported,
	/// Wildcard subscriptions not supported (`0xA2`)
	WildcardSubscriptionsNotSupported,
}

impl DisconnectReasonCode {
	/// Whether a broker DISCONNECT with this code is worth reconnecting after.
	///
	/// Transient/advisory codes (server cycling, load shedding, rate limits, a
	/// normal close) are recoverable: the client backs off and reconnects, as it
	/// does for any dropped connection. Codes that reconnecting cannot fix or
	/// would make worse are terminal:
	/// - `SessionTakenOver` — another client owns the id; reconnecting starts a
	///   takeover ping-pong.
	/// - auth/redirect — `NotAuthorized`, `ServerMoved`.
	/// - our-fault protocol/packet errors — reconnecting resends the same bad
	///   data (`MalformedPacket`, `ProtocolError`, `TopicNameInvalid`, …).
	/// - capability gaps — `*NotSupported`.
	pub(crate) fn is_recoverable(self) -> bool {
		!matches!(
			self,
			Self::MalformedPacket
				| Self::ProtocolError
				| Self::ImplementationSpecificError
				| Self::NotAuthorized
				| Self::SessionTakenOver
				| Self::TopicFilterInvalid
				| Self::TopicNameInvalid
				| Self::TopicAliasInvalid
				| Self::PacketTooLarge
				| Self::PayloadFormatInvalid
				| Self::RetainNotSupported
				| Self::QoSNotSupported
				| Self::ServerMoved
				| Self::SharedSubscriptionNotSupported
				| Self::SubscriptionIdentifiersNotSupported
				| Self::WildcardSubscriptionsNotSupported
		)
	}

	pub(crate) fn from_v5(
		code: rumqttc::v5::mqttbytes::v5::DisconnectReasonCode,
	) -> Self {
		use rumqttc::v5::mqttbytes::v5::DisconnectReasonCode as V5;
		match code {
			| V5::NormalDisconnection => Self::NormalDisconnection,
			| V5::DisconnectWithWillMessage => Self::DisconnectWithWillMessage,
			| V5::UnspecifiedError => Self::UnspecifiedError,
			| V5::MalformedPacket => Self::MalformedPacket,
			| V5::ProtocolError => Self::ProtocolError,
			| V5::ImplementationSpecificError => {
				Self::ImplementationSpecificError
			}
			| V5::NotAuthorized => Self::NotAuthorized,
			| V5::ServerBusy => Self::ServerBusy,
			| V5::ServerShuttingDown => Self::ServerShuttingDown,
			| V5::KeepAliveTimeout => Self::KeepAliveTimeout,
			| V5::SessionTakenOver => Self::SessionTakenOver,
			| V5::TopicFilterInvalid => Self::TopicFilterInvalid,
			| V5::TopicNameInvalid => Self::TopicNameInvalid,
			| V5::ReceiveMaximumExceeded => Self::ReceiveMaximumExceeded,
			| V5::TopicAliasInvalid => Self::TopicAliasInvalid,
			| V5::PacketTooLarge => Self::PacketTooLarge,
			| V5::MessageRateTooHigh => Self::MessageRateTooHigh,
			| V5::QuotaExceeded => Self::QuotaExceeded,
			| V5::AdministrativeAction => Self::AdministrativeAction,
			| V5::PayloadFormatInvalid => Self::PayloadFormatInvalid,
			| V5::RetainNotSupported => Self::RetainNotSupported,
			| V5::QoSNotSupported => Self::QoSNotSupported,
			| V5::UseAnotherServer => Self::UseAnotherServer,
			| V5::ServerMoved => Self::ServerMoved,
			| V5::SharedSubscriptionNotSupported => {
				Self::SharedSubscriptionNotSupported
			}
			| V5::ConnectionRateExceeded => Self::ConnectionRateExceeded,
			| V5::MaximumConnectTime => Self::MaximumConnectTime,
			| V5::SubscriptionIdentifiersNotSupported => {
				Self::SubscriptionIdentifiersNotSupported
			}
			| V5::WildcardSubscriptionsNotSupported => {
				Self::WildcardSubscriptionsNotSupported
			}
		}
	}
}

#[cfg(test)]
mod tests {
	use super::DisconnectReasonCode;

	#[test]
	fn is_recoverable_policy() {
		// Recoverable: transient / advisory.
		assert!(DisconnectReasonCode::NormalDisconnection.is_recoverable());
		assert!(DisconnectReasonCode::ServerShuttingDown.is_recoverable());
		assert!(DisconnectReasonCode::ServerBusy.is_recoverable());
		assert!(DisconnectReasonCode::ConnectionRateExceeded.is_recoverable());
		// Terminal: reconnecting is futile or harmful.
		assert!(!DisconnectReasonCode::SessionTakenOver.is_recoverable());
		assert!(!DisconnectReasonCode::NotAuthorized.is_recoverable());
		assert!(!DisconnectReasonCode::ServerMoved.is_recoverable());
		assert!(
			!DisconnectReasonCode::WildcardSubscriptionsNotSupported
				.is_recoverable()
		);
	}

	#[test]
	fn disconnect_reason_from_v5_maps_key_codes() {
		use rumqttc::v5::mqttbytes::v5::DisconnectReasonCode as V5;
		assert_eq!(
			DisconnectReasonCode::from_v5(V5::NormalDisconnection),
			DisconnectReasonCode::NormalDisconnection
		);
		assert_eq!(
			DisconnectReasonCode::from_v5(V5::SessionTakenOver),
			DisconnectReasonCode::SessionTakenOver
		);
		assert_eq!(
			DisconnectReasonCode::from_v5(V5::ServerShuttingDown),
			DisconnectReasonCode::ServerShuttingDown
		);
		assert_eq!(
			DisconnectReasonCode::from_v5(V5::NotAuthorized),
			DisconnectReasonCode::NotAuthorized
		);
	}
}
