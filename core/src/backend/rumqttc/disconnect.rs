//! Mapping from `rumqttc`'s v5 DISCONNECT reason code onto the facade's.

use crate::connection_state::DisconnectReasonCode;

impl DisconnectReasonCode {
	pub(crate) fn from_v5(
		code: ::rumqttc::v5::mqttbytes::v5::DisconnectReasonCode,
	) -> Self {
		use ::rumqttc::v5::mqttbytes::v5::DisconnectReasonCode as V5;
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
	use super::*;

	#[test]
	fn disconnect_reason_from_v5_maps_key_codes() {
		use ::rumqttc::v5::mqttbytes::v5::DisconnectReasonCode as V5;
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
