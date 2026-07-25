//! Mappings from `rumqttc`'s error and reason-code types onto the facade's.

use crate::client::error::{
	BackendError, ClientOperationError, ConnectReasonCode,
	ConnectionEstablishmentError, MqttClientError,
};

impl ConnectReasonCode {
	pub(crate) fn from_v4(code: ::rumqttc::ConnectReturnCode) -> Self {
		use ::rumqttc::ConnectReturnCode as V4;
		match code {
			| V4::Success => Self::Success,
			| V4::RefusedProtocolVersion => Self::UnsupportedProtocolVersion,
			| V4::BadClientId => Self::ClientIdentifierNotValid,
			| V4::ServiceUnavailable => Self::ServerUnavailable,
			| V4::BadUserNamePassword => Self::BadUserNamePassword,
			| V4::NotAuthorized => Self::NotAuthorized,
		}
	}

	pub(crate) fn from_v5(
		code: ::rumqttc::v5::mqttbytes::v5::ConnectReturnCode,
	) -> Self {
		use ::rumqttc::v5::mqttbytes::v5::ConnectReturnCode as V5;
		match code {
			| V5::Success => Self::Success,
			| V5::RefusedProtocolVersion => Self::UnsupportedProtocolVersion,
			| V5::BadClientId => Self::ClientIdentifierNotValid,
			// v5 carries both the v3.1.1-style `ServiceUnavailable` and the
			// v5-style `ServerUnavailable`; the facade coalesces them.
			| V5::ServiceUnavailable | V5::ServerUnavailable => {
				Self::ServerUnavailable
			}
			| V5::UnspecifiedError => Self::UnspecifiedError,
			| V5::MalformedPacket => Self::MalformedPacket,
			| V5::ProtocolError => Self::ProtocolError,
			| V5::ImplementationSpecificError => {
				Self::ImplementationSpecificError
			}
			| V5::UnsupportedProtocolVersion => {
				Self::UnsupportedProtocolVersion
			}
			| V5::ClientIdentifierNotValid => Self::ClientIdentifierNotValid,
			| V5::BadUserNamePassword => Self::BadUserNamePassword,
			| V5::NotAuthorized => Self::NotAuthorized,
			| V5::ServerBusy => Self::ServerBusy,
			| V5::Banned => Self::Banned,
			| V5::BadAuthenticationMethod => Self::BadAuthenticationMethod,
			| V5::TopicNameInvalid => Self::TopicNameInvalid,
			| V5::PacketTooLarge => Self::PacketTooLarge,
			| V5::QuotaExceeded => Self::QuotaExceeded,
			| V5::PayloadFormatInvalid => Self::PayloadFormatInvalid,
			| V5::RetainNotSupported => Self::RetainNotSupported,
			| V5::QoSNotSupported => Self::QoSNotSupported,
			| V5::UseAnotherServer => Self::UseAnotherServer,
			| V5::ServerMoved => Self::ServerMoved,
			| V5::ConnectionRateExceeded => Self::ConnectionRateExceeded,
		}
	}
}

impl ClientOperationError {
	// rumqttc's `ClientError::TryRequest` has already discarded the
	// Full/Disconnected discriminant, so `TryRequest -> RequestChannelFull`
	// is an approximation. We never call `try_*` methods today, so the
	// variant is currently unreachable.
	pub(crate) fn from_backend(err: ::rumqttc::ClientError) -> Self {
		match err {
			| ::rumqttc::ClientError::Request(_) => Self::RequestChannelClosed,
			| ::rumqttc::ClientError::TryRequest(_) => Self::RequestChannelFull,
		}
	}

	pub(crate) fn from_backend_v5(err: ::rumqttc::v5::ClientError) -> Self {
		use ::rumqttc::v5::ClientError as V5;
		match err {
			| V5::Request(_) => Self::RequestChannelClosed,
			| V5::TryRequest(_) => Self::RequestChannelFull,
		}
	}
}

impl ConnectionEstablishmentError {
	// Broker rejection travels as `ConnectionError::ConnectionRefused` on some
	// code paths; normalize it so a rejection has exactly one representation.
	pub(crate) fn from_backend(err: ::rumqttc::ConnectionError) -> Self {
		match err {
			| ::rumqttc::ConnectionError::ConnectionRefused(code) => {
				Self::BrokerRejected {
					code: ConnectReasonCode::from_v4(code),
				}
			}
			| other => Self::Network(BackendError::new(other)),
		}
	}

	// v5 mirror of `from_backend`: a rejected v5 CONNACK arrives as a poll
	// `Err(ConnectionRefused(code))` (never as an `Ok(Incoming(ConnAck))`), so
	// this recovers the reason code instead of losing it in an opaque
	// `BackendError`.
	pub(crate) fn from_backend_v5(err: ::rumqttc::v5::ConnectionError) -> Self {
		match err {
			| ::rumqttc::v5::ConnectionError::ConnectionRefused(code) => {
				Self::BrokerRejected {
					code: ConnectReasonCode::from_v5(code),
				}
			}
			| other => Self::Network(BackendError::new(other)),
		}
	}
}

impl MqttClientError {
	pub(crate) fn from_backend_client_error(
		err: ::rumqttc::ClientError,
	) -> Self {
		Self::ClientOperation(ClientOperationError::from_backend(err))
	}

	pub(crate) fn from_backend_v5_client_error(
		err: ::rumqttc::v5::ClientError,
	) -> Self {
		Self::ClientOperation(ClientOperationError::from_backend_v5(err))
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn connect_reason_from_v5_maps_key_codes() {
		use ::rumqttc::v5::mqttbytes::v5::ConnectReturnCode as V5;
		assert_eq!(
			ConnectReasonCode::from_v5(V5::Success),
			ConnectReasonCode::Success
		);
		assert_eq!(
			ConnectReasonCode::from_v5(V5::NotAuthorized),
			ConnectReasonCode::NotAuthorized
		);
		assert_eq!(
			ConnectReasonCode::from_v5(V5::Banned),
			ConnectReasonCode::Banned
		);
		// both v3.1.1-style and v5-style unavailable coalesce to one facade code
		assert_eq!(
			ConnectReasonCode::from_v5(V5::ServiceUnavailable),
			ConnectReasonCode::ServerUnavailable
		);
		assert_eq!(
			ConnectReasonCode::from_v5(V5::ServerUnavailable),
			ConnectReasonCode::ServerUnavailable
		);
	}
}
