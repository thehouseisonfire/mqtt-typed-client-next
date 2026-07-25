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
