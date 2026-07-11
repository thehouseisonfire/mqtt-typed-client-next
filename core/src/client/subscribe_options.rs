//! Subscribe-time MQTT 5 options (the per-filter subscription knobs).
//!
//! [`SubscribeOptions`] is the forward-proofing slot for the per-`Filter` MQTT 5
//! SUBSCRIBE options (`no_local`, `retain_as_published`, `retain_handling`). In
//! 0.4 it carries **no active setter** — the broker-facing `qos` still lives on
//! [`SubscriptionConfig`](crate::SubscriptionConfig) (it is the only subscribe
//! knob the routing engine persists across a reconnect). The type exists so the
//! wire path is already options-aware: `build_v5_filter` maps every field, so
//! turning a knob on later is a pure additive builder method, never a struct or
//! signature break.
//!
//! Packet-level SUBSCRIBE knobs (subscription identifier, `$share/…` groups,
//! user properties) are deliberately absent: they map to `SubscribeProperties` /
//! a path rewrite, not the `Filter` built here, so they will be added together
//! with that wiring and its reader. Adding a private field to this type is
//! non-breaking, so nothing is lost by deferring them.

use mqtt_topic_engine::QoS;
use rumqttc::v5::mqttbytes::v5::{Filter, RetainForwardRule};

/// MQTT 5 per-`Filter` subscription options.
///
/// All fields are RESERVED in 0.4 (no builder setter ships yet) — the broker
/// still receives only `qos` until the merge/conflict rules for these knobs are
/// specified. Constructed via [`Default`] and threaded through the subscribe
/// path so the v5 [`Filter`] is already built from options.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SubscribeOptions {
	/// Do not receive our own publications on this subscription (MQTT 5).
	pub(crate) no_local: bool,
	/// Keep the RETAIN flag as the publisher set it, rather than clearing it on
	/// forwarded messages (MQTT 5).
	pub(crate) retain_as_published: bool,
	/// When retained messages are delivered for this subscription (MQTT 5).
	pub(crate) retain_handling: RetainHandling,
}

impl SubscribeOptions {
	/// Whether any MQTT 5 subscribe option is set (i.e. the options differ from
	/// the all-default state).
	///
	/// The single source of truth for the v4 capability check — the
	/// subscribe-side analogue of `PublishPropsWire::v5.is_some()`. Derived from
	/// the data (`!= Self::default()`) rather than a parallel field list, so a
	/// future field cannot silently bypass the check.
	pub(crate) fn requires_v5(&self) -> bool {
		*self != Self::default()
	}

	/// Build the v5 [`Filter`] for `topic` at `qos`, applying the per-filter
	/// options. In 0.4 every option is default, so this is equivalent to
	/// `Filter::new(topic, qos)` — the mapping exists so a future setter flows to
	/// the wire without touching the subscribe path (FOUNDATION §6c).
	pub(crate) fn build_v5_filter(&self, topic: &str, qos: QoS) -> Filter {
		Filter {
			path: topic.to_string(),
			qos: qos.to_rumqttc_v5(),
			nolocal: self.no_local,
			preserve_retain: self.retain_as_published,
			retain_forward_rule: self.retain_handling.to_rumqttc(),
		}
	}
}

/// When the broker forwards retained messages for a new subscription (MQTT 5).
/// Maps 1:1 to `rumqttc::v5::RetainForwardRule`.
///
/// `#[non_exhaustive]`: the MQTT 5 spec fixes these three today, but the enum is
/// kept open so a future protocol revision is additive.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RetainHandling {
	/// Send retained messages on every matching subscribe.
	#[default]
	OnEverySubscribe,
	/// Send retained messages only if the subscription did not already exist.
	OnNewSubscribe,
	/// Never send retained messages at subscribe time.
	Never,
}

impl RetainHandling {
	/// Map to the backend's retain-forward rule at the rumqttc boundary.
	pub(crate) fn to_rumqttc(self) -> RetainForwardRule {
		match self {
			| RetainHandling::OnEverySubscribe => {
				RetainForwardRule::OnEverySubscribe
			}
			| RetainHandling::OnNewSubscribe => {
				RetainForwardRule::OnNewSubscribe
			}
			| RetainHandling::Never => RetainForwardRule::Never,
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn retain_handling_maps_one_to_one() {
		assert_eq!(
			RetainHandling::OnEverySubscribe.to_rumqttc(),
			RetainForwardRule::OnEverySubscribe
		);
		assert_eq!(
			RetainHandling::OnNewSubscribe.to_rumqttc(),
			RetainForwardRule::OnNewSubscribe
		);
		assert_eq!(
			RetainHandling::Never.to_rumqttc(),
			RetainForwardRule::Never
		);
	}

	#[test]
	fn default_options_build_a_plain_filter() {
		// 0.4 guarantee: with no knob set, the built filter equals the QoS-only
		// filter the pre-options path produced.
		let opts = SubscribeOptions::default();
		let built = opts.build_v5_filter("sensors/+/temp", QoS::AtLeastOnce);
		let plain =
			Filter::new("sensors/+/temp", QoS::AtLeastOnce.to_rumqttc_v5());
		assert_eq!(built, plain);
	}

	#[test]
	fn retain_handling_defaults_to_on_every_subscribe() {
		assert_eq!(RetainHandling::default(), RetainHandling::OnEverySubscribe);
	}

	#[test]
	fn default_options_do_not_require_v5() {
		assert!(!SubscribeOptions::default().requires_v5());
	}

	#[test]
	fn each_option_alone_requires_v5() {
		assert!(
			SubscribeOptions {
				no_local: true,
				..Default::default()
			}
			.requires_v5()
		);
		assert!(
			SubscribeOptions {
				retain_as_published: true,
				..Default::default()
			}
			.requires_v5()
		);
		assert!(
			SubscribeOptions {
				retain_handling: RetainHandling::Never,
				..Default::default()
			}
			.requires_v5()
		);
	}
}
