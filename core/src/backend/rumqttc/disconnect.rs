//! Mapping from `rumqttc`'s v5 DISCONNECT reason code onto the facade's.
//!
//! A free function rather than an inherent method: see `error.rs` for why the
//! facade types must not carry per-backend constructors.

use crate::connection_state::DisconnectReasonCode;

pub(super) fn disconnect_reason_v5(
	code: ::rumqttc::v5::mqttbytes::v5::DisconnectReasonCode,
) -> DisconnectReasonCode {
	use ::rumqttc::v5::mqttbytes::v5::DisconnectReasonCode as V5;
	use DisconnectReasonCode as Facade;
	match code {
		| V5::NormalDisconnection => Facade::NormalDisconnection,
		| V5::DisconnectWithWillMessage => Facade::DisconnectWithWillMessage,
		| V5::UnspecifiedError => Facade::UnspecifiedError,
		| V5::MalformedPacket => Facade::MalformedPacket,
		| V5::ProtocolError => Facade::ProtocolError,
		| V5::ImplementationSpecificError => {
			Facade::ImplementationSpecificError
		}
		| V5::NotAuthorized => Facade::NotAuthorized,
		| V5::ServerBusy => Facade::ServerBusy,
		| V5::ServerShuttingDown => Facade::ServerShuttingDown,
		| V5::KeepAliveTimeout => Facade::KeepAliveTimeout,
		| V5::SessionTakenOver => Facade::SessionTakenOver,
		| V5::TopicFilterInvalid => Facade::TopicFilterInvalid,
		| V5::TopicNameInvalid => Facade::TopicNameInvalid,
		| V5::ReceiveMaximumExceeded => Facade::ReceiveMaximumExceeded,
		| V5::TopicAliasInvalid => Facade::TopicAliasInvalid,
		| V5::PacketTooLarge => Facade::PacketTooLarge,
		| V5::MessageRateTooHigh => Facade::MessageRateTooHigh,
		| V5::QuotaExceeded => Facade::QuotaExceeded,
		| V5::AdministrativeAction => Facade::AdministrativeAction,
		| V5::PayloadFormatInvalid => Facade::PayloadFormatInvalid,
		| V5::RetainNotSupported => Facade::RetainNotSupported,
		| V5::QoSNotSupported => Facade::QoSNotSupported,
		| V5::UseAnotherServer => Facade::UseAnotherServer,
		| V5::ServerMoved => Facade::ServerMoved,
		| V5::SharedSubscriptionNotSupported => {
			Facade::SharedSubscriptionNotSupported
		}
		| V5::ConnectionRateExceeded => Facade::ConnectionRateExceeded,
		| V5::MaximumConnectTime => Facade::MaximumConnectTime,
		| V5::SubscriptionIdentifiersNotSupported => {
			Facade::SubscriptionIdentifiersNotSupported
		}
		| V5::WildcardSubscriptionsNotSupported => {
			Facade::WildcardSubscriptionsNotSupported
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
			disconnect_reason_v5(V5::NormalDisconnection),
			DisconnectReasonCode::NormalDisconnection
		);
		assert_eq!(
			disconnect_reason_v5(V5::SessionTakenOver),
			DisconnectReasonCode::SessionTakenOver
		);
		assert_eq!(
			disconnect_reason_v5(V5::ServerShuttingDown),
			DisconnectReasonCode::ServerShuttingDown
		);
		assert_eq!(
			disconnect_reason_v5(V5::NotAuthorized),
			DisconnectReasonCode::NotAuthorized
		);
	}
}
