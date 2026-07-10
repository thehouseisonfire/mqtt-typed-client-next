//! Reserved subscription-grant types (MQTT 5 SUBACK outcome, Track B).
//!
//! These describe the per-subscription result the broker reports in a SUBACK:
//! the QoS actually granted, or the reason a filter was rejected. They are
//! **never constructed in 0.4** — the addressable per-subscriber delivery of
//! [`SubscriptionGranted`](crate::ReceiveEvent::SubscriptionGranted) /
//! [`SubscriptionLost`](crate::ReceiveEvent::SubscriptionLost) needs the
//! subscriber-id reverse mapping that lands with Track B. The types (and their
//! wire mappings) exist now so those reserved `ReceiveEvent` variants have a
//! stable public payload and adding the delivery later is not a semver break.

use mqtt_topic_engine::QoS;
use rumqttc::v5::mqttbytes::v5::SubscribeReasonCode;

/// A subscription the broker accepted, with the QoS it actually granted (which
/// may be a downgrade from what we requested).
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SubscriptionGrant {
	/// QoS the broker granted for this filter.
	pub qos: QoS,
	/// QoS the client requested.
	pub requested: QoS,
}

/// A subscription the broker rejected (or later dropped), with the reason.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SubscriptionLoss {
	/// Why the subscription was rejected or lost.
	pub reason: SubReasonCode,
}

/// Reason a subscription was rejected by the broker (the failure half of a
/// SUBACK reason code — `Success` is a [`SubscriptionGrant`], not a loss).
///
/// `#[non_exhaustive]`: the MQTT 5 reason-code registry may grow, and the v4
/// mapping only distinguishes success from a single `0x80` failure.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SubReasonCode {
	/// Unspecified error (`0x80`); the only failure v4 can report.
	UnspecifiedError,
	/// The subscription was not accepted for an implementation-specific reason.
	ImplementationSpecificError,
	/// The client is not authorized to make this subscription.
	NotAuthorized,
	/// The topic filter is correctly formed but not accepted by this broker.
	TopicFilterInvalid,
	/// The packet identifier is already in use.
	PacketIdentifierInUse,
	/// An implementation or administrative quota was exceeded.
	QuotaExceeded,
	/// The broker does not support shared subscriptions.
	SharedSubscriptionsNotSupported,
	/// The broker does not support subscription identifiers.
	SubscriptionIdentifiersNotSupported,
	/// The broker does not support wildcard subscriptions.
	WildcardSubscriptionsNotSupported,
}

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
		code: rumqttc::mqttbytes::v4::SubscribeReasonCode,
	) -> Option<Self> {
		use rumqttc::mqttbytes::v4::SubscribeReasonCode as V4;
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
				rumqttc::v5::mqttbytes::QoS::AtLeastOnce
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
		use rumqttc::mqttbytes::QoS;
		use rumqttc::mqttbytes::v4::SubscribeReasonCode as V4;
		assert_eq!(SubReasonCode::from_v4(V4::Success(QoS::AtMostOnce)), None);
		assert_eq!(SubReasonCode::from_v4(V4::Success(QoS::ExactlyOnce)), None);
		assert_eq!(
			SubReasonCode::from_v4(V4::Failure),
			Some(SubReasonCode::UnspecifiedError)
		);
	}
}
