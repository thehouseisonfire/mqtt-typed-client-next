//! Mappings from `rumqttc`'s error and reason-code types onto the facade's.
//!
//! Free functions, not inherent methods on the facade types: the facade types
//! are crate-local, so a sibling backend module writing the same
//! `impl ConnectReasonCode { fn from_v5(..) }` would be a duplicate definition
//! (E0592) even though the two modules are `cfg`'d apart. Module scope is what
//! keeps the names apart instead.

use crate::client::error::{
	BackendError, ClientOperationError, ConnectReasonCode,
	ConnectionEstablishmentError, MqttClientError,
};

pub(super) fn connect_reason_v4(
	code: ::rumqttc::ConnectReturnCode,
) -> ConnectReasonCode {
	use ::rumqttc::ConnectReturnCode as V4;
	match code {
		| V4::Success => ConnectReasonCode::Success,
		| V4::RefusedProtocolVersion => {
			ConnectReasonCode::UnsupportedProtocolVersion
		}
		| V4::BadClientId => ConnectReasonCode::ClientIdentifierNotValid,
		| V4::ServiceUnavailable => ConnectReasonCode::ServerUnavailable,
		| V4::BadUserNamePassword => ConnectReasonCode::BadUserNamePassword,
		| V4::NotAuthorized => ConnectReasonCode::NotAuthorized,
	}
}

pub(super) fn connect_reason_v5(
	code: ::rumqttc::v5::mqttbytes::v5::ConnectReturnCode,
) -> ConnectReasonCode {
	use ::rumqttc::v5::mqttbytes::v5::ConnectReturnCode as V5;
	use ConnectReasonCode as Facade;
	match code {
		| V5::Success => Facade::Success,
		| V5::RefusedProtocolVersion => Facade::UnsupportedProtocolVersion,
		| V5::BadClientId => Facade::ClientIdentifierNotValid,
		// v5 carries both the v3.1.1-style `ServiceUnavailable` and the
		// v5-style `ServerUnavailable`; the facade coalesces them.
		| V5::ServiceUnavailable | V5::ServerUnavailable => {
			Facade::ServerUnavailable
		}
		| V5::UnspecifiedError => Facade::UnspecifiedError,
		| V5::MalformedPacket => Facade::MalformedPacket,
		| V5::ProtocolError => Facade::ProtocolError,
		| V5::ImplementationSpecificError => {
			Facade::ImplementationSpecificError
		}
		| V5::UnsupportedProtocolVersion => Facade::UnsupportedProtocolVersion,
		| V5::ClientIdentifierNotValid => Facade::ClientIdentifierNotValid,
		| V5::BadUserNamePassword => Facade::BadUserNamePassword,
		| V5::NotAuthorized => Facade::NotAuthorized,
		| V5::ServerBusy => Facade::ServerBusy,
		| V5::Banned => Facade::Banned,
		| V5::BadAuthenticationMethod => Facade::BadAuthenticationMethod,
		| V5::TopicNameInvalid => Facade::TopicNameInvalid,
		| V5::PacketTooLarge => Facade::PacketTooLarge,
		| V5::QuotaExceeded => Facade::QuotaExceeded,
		| V5::PayloadFormatInvalid => Facade::PayloadFormatInvalid,
		| V5::RetainNotSupported => Facade::RetainNotSupported,
		| V5::QoSNotSupported => Facade::QoSNotSupported,
		| V5::UseAnotherServer => Facade::UseAnotherServer,
		| V5::ServerMoved => Facade::ServerMoved,
		| V5::ConnectionRateExceeded => Facade::ConnectionRateExceeded,
	}
}

// rumqttc's `ClientError::TryRequest` has already discarded the
// Full/Disconnected discriminant, so `TryRequest -> RequestChannelFull` is an
// approximation. We never call `try_*` methods today, so the variant is
// currently unreachable.
fn client_op_error_v4(err: ::rumqttc::ClientError) -> ClientOperationError {
	match err {
		| ::rumqttc::ClientError::Request(_) => {
			ClientOperationError::RequestChannelClosed
		}
		| ::rumqttc::ClientError::TryRequest(_) => {
			ClientOperationError::RequestChannelFull
		}
	}
}

fn client_op_error_v5(err: ::rumqttc::v5::ClientError) -> ClientOperationError {
	use ::rumqttc::v5::ClientError as V5;
	match err {
		| V5::Request(_) => ClientOperationError::RequestChannelClosed,
		| V5::TryRequest(_) => ClientOperationError::RequestChannelFull,
	}
}

// Broker rejection travels as `ConnectionError::ConnectionRefused` on some code
// paths; normalize it so a rejection has exactly one representation.
pub(super) fn establishment_error_v4(
	err: ::rumqttc::ConnectionError,
) -> ConnectionEstablishmentError {
	match err {
		| ::rumqttc::ConnectionError::ConnectionRefused(code) => {
			ConnectionEstablishmentError::BrokerRejected {
				code: connect_reason_v4(code),
			}
		}
		| other => {
			ConnectionEstablishmentError::Network(BackendError::new(other))
		}
	}
}

// v5 mirror of `establishment_error_v4`: a rejected v5 CONNACK arrives as a poll
// `Err(ConnectionRefused(code))` (never as an `Ok(Incoming(ConnAck))`), so this
// recovers the reason code instead of losing it in an opaque `BackendError`.
pub(super) fn establishment_error_v5(
	err: ::rumqttc::v5::ConnectionError,
) -> ConnectionEstablishmentError {
	match err {
		| ::rumqttc::v5::ConnectionError::ConnectionRefused(code) => {
			ConnectionEstablishmentError::BrokerRejected {
				code: connect_reason_v5(code),
			}
		}
		| other => {
			ConnectionEstablishmentError::Network(BackendError::new(other))
		}
	}
}

pub(super) fn client_error_v4(err: ::rumqttc::ClientError) -> MqttClientError {
	MqttClientError::ClientOperation(client_op_error_v4(err))
}

pub(super) fn client_error_v5(
	err: ::rumqttc::v5::ClientError,
) -> MqttClientError {
	MqttClientError::ClientOperation(client_op_error_v5(err))
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn connect_reason_from_v5_maps_key_codes() {
		use ::rumqttc::v5::mqttbytes::v5::ConnectReturnCode as V5;
		assert_eq!(connect_reason_v5(V5::Success), ConnectReasonCode::Success);
		assert_eq!(
			connect_reason_v5(V5::NotAuthorized),
			ConnectReasonCode::NotAuthorized
		);
		assert_eq!(connect_reason_v5(V5::Banned), ConnectReasonCode::Banned);
		// both v3.1.1-style and v5-style unavailable coalesce to one facade code
		assert_eq!(
			connect_reason_v5(V5::ServiceUnavailable),
			ConnectReasonCode::ServerUnavailable
		);
		assert_eq!(
			connect_reason_v5(V5::ServerUnavailable),
			ConnectReasonCode::ServerUnavailable
		);
	}
}
