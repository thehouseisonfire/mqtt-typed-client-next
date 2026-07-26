//! Mappings from `rumqttc`'s SUBACK reason codes onto [`SubReasonCode`].
//!
//! Free functions rather than inherent methods: see `error.rs` for why the
//! facade types must not carry per-backend constructors.

use ::rumqttc::v5::mqttbytes::v5::SubscribeReasonCode;

use crate::routing::grant::SubReasonCode;

/// Map a v5 SUBACK reason code to a failure reason. `Success` is a grant, not a
/// loss, so it maps to `None`.
pub(super) fn sub_reason_v5(
	code: SubscribeReasonCode,
) -> Option<SubReasonCode> {
	use SubReasonCode as Facade;
	match code {
		| SubscribeReasonCode::Success(_) => None,
		| SubscribeReasonCode::Failure | SubscribeReasonCode::Unspecified => {
			Some(Facade::UnspecifiedError)
		}
		| SubscribeReasonCode::ImplementationSpecific => {
			Some(Facade::ImplementationSpecificError)
		}
		| SubscribeReasonCode::NotAuthorized => Some(Facade::NotAuthorized),
		| SubscribeReasonCode::TopicFilterInvalid => {
			Some(Facade::TopicFilterInvalid)
		}
		| SubscribeReasonCode::PkidInUse => Some(Facade::PacketIdentifierInUse),
		| SubscribeReasonCode::QuotaExceeded => Some(Facade::QuotaExceeded),
		| SubscribeReasonCode::SharedSubscriptionsNotSupported => {
			Some(Facade::SharedSubscriptionsNotSupported)
		}
		| SubscribeReasonCode::SubscriptionIdNotSupported => {
			Some(Facade::SubscriptionIdentifiersNotSupported)
		}
		| SubscribeReasonCode::WildcardSubscriptionsNotSupported => {
			Some(Facade::WildcardSubscriptionsNotSupported)
		}
	}
}

/// Map a v4 SUBACK reason code to a failure reason. v4 has only two outcomes: a
/// granted QoS (`Success`, not a loss → `None`) or `Failure`, which carries no
/// detail, so it maps to the unspecified error.
pub(super) fn sub_reason_v4(
	code: ::rumqttc::mqttbytes::v4::SubscribeReasonCode,
) -> Option<SubReasonCode> {
	use ::rumqttc::mqttbytes::v4::SubscribeReasonCode as V4;
	match code {
		| V4::Success(_) => None,
		| V4::Failure => Some(SubReasonCode::UnspecifiedError),
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn v5_success_is_not_a_loss() {
		assert_eq!(
			sub_reason_v5(SubscribeReasonCode::Success(
				::rumqttc::v5::mqttbytes::QoS::AtLeastOnce
			)),
			None
		);
	}

	#[test]
	fn v5_failures_map_to_reason_codes() {
		assert_eq!(
			sub_reason_v5(SubscribeReasonCode::NotAuthorized),
			Some(SubReasonCode::NotAuthorized)
		);
		assert_eq!(
			sub_reason_v5(SubscribeReasonCode::Failure),
			Some(SubReasonCode::UnspecifiedError)
		);
		assert_eq!(
			sub_reason_v5(
				SubscribeReasonCode::WildcardSubscriptionsNotSupported
			),
			Some(SubReasonCode::WildcardSubscriptionsNotSupported)
		);
	}

	#[test]
	fn v4_success_is_a_grant_failure_is_unspecified() {
		use ::rumqttc::mqttbytes::QoS;
		use ::rumqttc::mqttbytes::v4::SubscribeReasonCode as V4;
		assert_eq!(sub_reason_v4(V4::Success(QoS::AtMostOnce)), None);
		assert_eq!(sub_reason_v4(V4::Success(QoS::ExactlyOnce)), None);
		assert_eq!(
			sub_reason_v4(V4::Failure),
			Some(SubReasonCode::UnspecifiedError)
		);
	}
}
