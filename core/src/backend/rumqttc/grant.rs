//! Mappings from `rumqttc`'s SUBACK reason codes onto [`SubReasonCode`].

use ::rumqttc::v5::mqttbytes::v5::SubscribeReasonCode;

use crate::routing::grant::SubReasonCode;

impl SubReasonCode {
	/// Map a v5 SUBACK reason code to a failure reason. `Success` is a grant,
	/// not a loss, so it maps to `None`.
	pub(crate) fn from_v5(code: SubscribeReasonCode) -> Option<Self> {
		match code {
			| SubscribeReasonCode::Success(_) => None,
			| SubscribeReasonCode::Failure
			| SubscribeReasonCode::Unspecified => Some(Self::UnspecifiedError),
			| SubscribeReasonCode::ImplementationSpecific => {
				Some(Self::ImplementationSpecificError)
			}
			| SubscribeReasonCode::NotAuthorized => Some(Self::NotAuthorized),
			| SubscribeReasonCode::TopicFilterInvalid => {
				Some(Self::TopicFilterInvalid)
			}
			| SubscribeReasonCode::PkidInUse => {
				Some(Self::PacketIdentifierInUse)
			}
			| SubscribeReasonCode::QuotaExceeded => Some(Self::QuotaExceeded),
			| SubscribeReasonCode::SharedSubscriptionsNotSupported => {
				Some(Self::SharedSubscriptionsNotSupported)
			}
			| SubscribeReasonCode::SubscriptionIdNotSupported => {
				Some(Self::SubscriptionIdentifiersNotSupported)
			}
			| SubscribeReasonCode::WildcardSubscriptionsNotSupported => {
				Some(Self::WildcardSubscriptionsNotSupported)
			}
		}
	}

	/// Map a v4 SUBACK reason code to a failure reason. v4 has only two outcomes:
	/// a granted QoS (`Success`, not a loss → `None`) or `Failure`, which carries
	/// no detail, so it maps to the unspecified error.
	pub(crate) fn from_v4(
		code: ::rumqttc::mqttbytes::v4::SubscribeReasonCode,
	) -> Option<Self> {
		use ::rumqttc::mqttbytes::v4::SubscribeReasonCode as V4;
		match code {
			| V4::Success(_) => None,
			| V4::Failure => Some(Self::UnspecifiedError),
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn v5_success_is_not_a_loss() {
		assert_eq!(
			SubReasonCode::from_v5(SubscribeReasonCode::Success(
				::rumqttc::v5::mqttbytes::QoS::AtLeastOnce
			)),
			None
		);
	}

	#[test]
	fn v5_failures_map_to_reason_codes() {
		assert_eq!(
			SubReasonCode::from_v5(SubscribeReasonCode::NotAuthorized),
			Some(SubReasonCode::NotAuthorized)
		);
		assert_eq!(
			SubReasonCode::from_v5(SubscribeReasonCode::Failure),
			Some(SubReasonCode::UnspecifiedError)
		);
		assert_eq!(
			SubReasonCode::from_v5(
				SubscribeReasonCode::WildcardSubscriptionsNotSupported
			),
			Some(SubReasonCode::WildcardSubscriptionsNotSupported)
		);
	}

	#[test]
	fn v4_success_is_a_grant_failure_is_unspecified() {
		use ::rumqttc::mqttbytes::QoS;
		use ::rumqttc::mqttbytes::v4::SubscribeReasonCode as V4;
		assert_eq!(SubReasonCode::from_v4(V4::Success(QoS::AtMostOnce)), None);
		assert_eq!(SubReasonCode::from_v4(V4::Success(QoS::ExactlyOnce)), None);
		assert_eq!(
			SubReasonCode::from_v4(V4::Failure),
			Some(SubReasonCode::UnspecifiedError)
		);
	}
}
