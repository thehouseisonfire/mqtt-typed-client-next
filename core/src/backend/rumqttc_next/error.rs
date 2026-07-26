//! Mappings from the fork's error and reason-code types onto the facade's.
//!
//! Free functions for the same reason as in the upstream sibling: the facade
//! types are crate-local, so two backends writing `impl ConnectReasonCode { fn
//! from_v5(..) }` would be duplicate definitions (E0592) even though the modules
//! are `cfg`'d apart.

use crate::client::error::{
	BackendError, ClientOperationError, ConnectReasonCode,
	ConnectionEstablishmentError, MqttClientError,
};

pub(super) fn connect_reason_v4(
	code: ::rumqttc_v4_next::ConnectReturnCode,
) -> ConnectReasonCode {
	use ::rumqttc_v4_next::ConnectReturnCode as V4;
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
	code: ::rumqttc_v5_next::ConnectReturnCode,
) -> ConnectReasonCode {
	use ::rumqttc_v5_next::ConnectReturnCode as V5;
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

// FINDING (commit G): `Request(_)` is LOSSY here in a way it is not upstream.
// The fork validates the topic inside `publish`/`subscribe` and reports a
// rejected topic filter as `ClientError::Request(..)` — the same variant it uses
// for "the event loop is gone" (`client.rs`, `handle_publish_bytes`). The facade
// has `RequestChannelClosed` / `RequestChannelFull` and no third thing to say,
// so an invalid topic is reported here as a closed channel.
//
// Not fixed inside G: a new `ClientOperationError` variant is public API, and
// the honest fix needs both backends to agree on what the variant means.
// Recorded in PLAN §3-G and carried into commit I. `TrackingUnavailable` cannot
// occur — it is raised only for clients built via `from_senders`, and this
// backend always goes through the builder.
fn client_op_error_v4(
	err: ::rumqttc_v4_next::ClientError,
) -> ClientOperationError {
	use ::rumqttc_v4_next::ClientError as V4;
	match err {
		| V4::Request(_) | V4::TrackingUnavailable => {
			ClientOperationError::RequestChannelClosed
		}
		| V4::TryRequest(_) => ClientOperationError::RequestChannelFull,
	}
}

fn client_op_error_v5(
	err: ::rumqttc_v5_next::ClientError,
) -> ClientOperationError {
	use ::rumqttc_v5_next::ClientError as V5;
	match err {
		| V5::Request(_) | V5::TrackingUnavailable => {
			ClientOperationError::RequestChannelClosed
		}
		| V5::TryRequest(_) => ClientOperationError::RequestChannelFull,
	}
}

// Broker rejection travels as `ConnectionError::ConnectionRefused` on some code
// paths; normalize it so a rejection has exactly one representation.
pub(super) fn establishment_error_v4(
	err: ::rumqttc_v4_next::ConnectionError,
) -> ConnectionEstablishmentError {
	match err {
		| ::rumqttc_v4_next::ConnectionError::ConnectionRefused(code) => {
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
	err: ::rumqttc_v5_next::ConnectionError,
) -> ConnectionEstablishmentError {
	match err {
		| ::rumqttc_v5_next::ConnectionError::ConnectionRefused(code) => {
			ConnectionEstablishmentError::BrokerRejected {
				code: connect_reason_v5(code),
			}
		}
		| other => {
			ConnectionEstablishmentError::Network(BackendError::new(other))
		}
	}
}

pub(super) fn client_error_v4(
	err: ::rumqttc_v4_next::ClientError,
) -> MqttClientError {
	MqttClientError::ClientOperation(client_op_error_v4(err))
}

pub(super) fn client_error_v5(
	err: ::rumqttc_v5_next::ClientError,
) -> MqttClientError {
	MqttClientError::ClientOperation(client_op_error_v5(err))
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn connect_reason_from_v5_maps_key_codes() {
		use ::rumqttc_v5_next::ConnectReturnCode as V5;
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
