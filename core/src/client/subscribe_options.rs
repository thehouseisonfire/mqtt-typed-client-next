//! Subscribe-time MQTT 5 options (the per-filter subscription knobs).
//!
//! [`SubscribeOptions`] carries the per-`Filter` MQTT 5 SUBSCRIBE options
//! (`no_local`, `retain_as_published`, `retain_handling`), set through the
//! `with_no_local` / `with_retain_as_published` / `with_retain_handling`
//! builder methods on the subscription builder. The broker-facing `qos` lives
//! separately on [`SubscriptionConfig`](crate::SubscriptionConfig) — it is the
//! only subscribe knob the routing engine persists across a reconnect on its
//! own; these options are persisted by the core-side per-pattern store instead.
//! The backend builds the v5 wire filter from these fields.
//!
//! These options are **MQTT 5 only**: setting any of them and subscribing on a
//! v4 connection fails fast with `CapabilityError::RequiresV5`, never a silent
//! drop. Because one connection holds one subscription per filter, all
//! subscribers to a given filter must agree on their options (a divergent later
//! subscriber is rejected with `SubscriptionError::OptionsConflict`).
//!
//! The shared-subscription group (`$share/<group>/…`) also lives here as
//! `share_group`, even though it is a topic-path prefix rather than a `Filter`
//! flag: it is part of the filter's per-connection subscription identity (all
//! local subscribers to one filter must agree on it), it must persist across a
//! reconnect, and it gates v4 — exactly the roles this struct already plays.
//! The prefix is applied only at the wire boundary, by `wire_filter`; the
//! routing engine never sees it.
//!
//! Still absent: subscription identifiers and subscribe-time user properties —
//! they map to `SubscribeProperties`, not the `Filter`/path built here, so they
//! will be added with that wiring and its reader. Adding a private field to this
//! type is non-breaking, so nothing is lost by deferring them.

use std::borrow::Cow;

use crate::client::share_group::ShareGroup;

/// MQTT 5 per-`Filter` subscription options.
///
/// Set through the `with_no_local` / `with_retain_as_published` /
/// `with_retain_handling` builder methods; threaded through the subscribe path
/// so the v5 `Filter` is built from them. MQTT 5 only (v4 fails fast), and
/// all subscribers to one filter must agree on their options.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SubscribeOptions {
	/// Do not receive our own publications on this subscription (MQTT 5).
	pub(crate) no_local: bool,
	/// Keep the RETAIN flag as the publisher set it, rather than clearing it on
	/// forwarded messages (MQTT 5).
	pub(crate) retain_as_published: bool,
	/// When retained messages are delivered for this subscription (MQTT 5).
	pub(crate) retain_handling: RetainHandling,
	/// Shared-subscription group: when set, the broker load-balances this
	/// filter across the group instead of delivering to every subscriber. Not
	/// a `Filter` flag — a `$share/<group>/` path prefix applied at the wire
	/// boundary (`wire_filter`); the router still keys on the bare topic.
	pub(crate) share_group: Option<ShareGroup>,
}

impl SubscribeOptions {
	/// Whether any MQTT 5 subscribe option is set (i.e. the options differ from
	/// the all-default state).
	///
	/// The single source of truth for the v4 capability check — the
	/// subscribe-side analogue of `PublishPropsWire::v5.is_some()`. Derived from
	/// the data (`!= Self::default()`) rather than a parallel field list, so a
	/// future field cannot silently bypass the check.
	#[cfg_attr(
		not(any(
			feature = "backend-rumqttc",
			feature = "backend-rumqttc-next"
		)),
		allow(dead_code, reason = "no analogue on the mqtt5 backend")
	)]
	pub(crate) fn requires_v5(&self) -> bool {
		*self != Self::default()
	}

	/// Whether any per-`Filter` option (everything except the share group) is
	/// non-default. Separate from [`requires_v5`](Self::requires_v5) because the
	/// two travel on different capability axes: a backend can support shared
	/// subscriptions and not the per-filter knobs, or the reverse.
	pub(crate) fn uses_filter_options(&self) -> bool {
		Self {
			share_group: None,
			..self.clone()
		} != Self::default()
	}

	/// The `CapabilityError::RequiresV5` feature label for these options, so a
	/// v4 rejection names the specific culprit (`$share` vs the plain per-filter
	/// knobs). Only meaningful when `requires_v5()` is true.
	#[cfg_attr(
		not(any(
			feature = "backend-rumqttc",
			feature = "backend-rumqttc-next"
		)),
		allow(dead_code, reason = "no analogue on the mqtt5 backend")
	)]
	pub(crate) fn requires_v5_feature(&self) -> &'static str {
		if self.share_group.is_some() {
			"MQTT 5 shared subscriptions ($share)"
		} else {
			"MQTT 5 subscribe options"
		}
	}

	/// The broker-facing filter path for `bare`: `$share/<group>/<bare>` when a
	/// group is set, `bare` unchanged otherwise. SUBSCRIBE and UNSUBSCRIBE must
	/// use the same form — the `$share/` prefix is part of the wire identity, so
	/// unsubscribing the bare form while the broker holds the shared form is a
	/// silent no-op. The default (no group) path borrows and allocates nothing.
	pub(crate) fn wire_filter<'a>(&self, bare: &'a str) -> Cow<'a, str> {
		match &self.share_group {
			| Some(group) => {
				Cow::Owned(format!("$share/{}/{}", group.as_str(), bare))
			}
			| None => Cow::Borrowed(bare),
		}
	}
}

/// When the broker forwards retained messages for a new subscription (MQTT 5).
/// The backend maps this to its own retain-forwarding wire rule.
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

#[cfg(test)]
mod tests {
	use super::*;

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
		assert!(
			SubscribeOptions {
				share_group: Some("workers".parse().unwrap()),
				..Default::default()
			}
			.requires_v5()
		);
	}

	#[test]
	fn default_wire_filter_is_bare() {
		let opts = SubscribeOptions::default();
		let wire = opts.wire_filter("sensors/+/temp");
		assert_eq!(wire, "sensors/+/temp");
		assert!(
			matches!(wire, Cow::Borrowed(_)),
			"default path must not allocate"
		);
	}

	#[test]
	fn group_wire_filter_is_prefixed() {
		let opts = SubscribeOptions {
			share_group: Some("workers".parse().unwrap()),
			..Default::default()
		};
		assert_eq!(
			opts.wire_filter("sensors/+/temp"),
			"$share/workers/sensors/+/temp"
		);
	}
}
