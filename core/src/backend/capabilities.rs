//! What the current connection can actually do, as a narrowing lattice.
//!
//! Availability narrows monotonically through tiers; each tier can only
//! *remove* (DESIGN §4b):
//!
//! | Tier | Decided at | Evidence |
//! |---|---|---|
//! | 1 — backend | compile time | [`MqttBackend::static_capabilities`] |
//! | 2 — requested | connect time | the whole [`ConnectionOptions`] value |
//! | 3 — negotiated | CONNACK | deferred; the slot is `narrow_for_connack` |
//!
//! Tier 2 ranges over the whole options value rather than over its `protocol`
//! field, because the protocol version is a *proxy* for the real precondition,
//! not the precondition. A gate keyed on "is v5" admits a v5 connection with
//! `SessionPolicy::CleanPerConnection` — exactly the configuration a durable-ack
//! gate exists to reject.
//!
//! [`MqttBackend::static_capabilities`]: super::MqttBackend::static_capabilities

use crate::client::{
	connection_options::{ConnectionOptions, ProtocolVersion, SessionPolicy},
	error::CapabilityError,
	subscribe_options::SubscribeOptions,
};

/// Per-axis availability on the current connection.
///
/// One field per thing that can independently be absent. Not a per-backend
/// bool: protocol dependence is not uniform across axes — on the fork,
/// outbound-ack correlation is protocol-independent while deferred ack is
/// protocol-*sensitive*, so a single `supports_acks: bool` cannot express it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Capabilities {
	/// MQTT 5 publish properties (response topic, correlation data, …).
	pub publish_properties: Support,
	/// MQTT 5 per-filter subscribe options (`no_local`, retain handling, …).
	pub subscribe_options: Support,
	/// MQTT 5 shared subscriptions (`$share/<group>/…`).
	pub shared_subscriptions: Support,
	/// Correlating an outbound publish with its broker acknowledgement.
	pub outbound_ack_correlation: Support,
	/// Holding an inbound message unacknowledged until the handler is done.
	pub deferred_inbound_ack: Support,
}

/// Availability of one axis.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Support {
	/// Present with its full guarantee.
	Supported,
	/// Present, but with a weaker guarantee than the axis nominally promises.
	///
	/// Unconstructed until a backend has an axis that degrades rather than
	/// disappears — the fork's deferred ack on v4 is the first. The variant
	/// exists now because `Support` is the vocabulary every backend answers in,
	/// and a two-state answer would force that backend to lie either way.
	#[allow(dead_code)]
	Degraded {
		/// What exactly is weaker.
		limitation: Limitation,
	},
	/// Not available on this connection.
	Unsupported {
		/// The precondition that is not met.
		reason: UnsupportedReason,
	},
}

/// Why an axis is unavailable.
///
/// Data, not a message string: the error a user sees names the unmet
/// precondition, and a caller that wants to react to a specific one can match
/// on it rather than parse prose.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UnsupportedReason {
	/// The feature is not representable on MQTT 3.1.1.
	RequiresV5,
	/// The feature needs the broker to keep session state across connections.
	RequiresPersistentSession,
	/// The feature needs a non-zero inbound Receive Maximum to bound its window.
	///
	/// Unconstructed until a backend exposes the inbound window as a knob.
	#[allow(dead_code)]
	RequiresNonZeroReceiveMaximum,
	/// The active backend does not implement it at all.
	NotImplementedByBackend,
}

/// How a [`Support::Degraded`] axis is weaker than its full form.
///
/// An enum, not a `&'static str`: the whole point of this module is naming
/// preconditions as data, and swapping a message for a match later is its own
/// refactor. Unconstructed for the same reason as [`Support::Degraded`].
#[allow(dead_code)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Limitation {
	/// The mechanism works, but nothing bounds how many messages can be held
	/// unacknowledged at once (MQTT 3.1.1 has no Receive Maximum).
	UnboundedInboundWindow,
	/// The operation reports success or failure, but not the broker's reason
	/// code for it.
	ReasonCodeUnavailable,
}

impl Support {
	/// Reject unless the axis is available. `Degraded` passes: the mechanism is
	/// there, and whether a weaker guarantee is acceptable is the caller's
	/// policy, not this function's.
	pub(crate) fn check(
		self,
		feature: &'static str,
	) -> Result<(), CapabilityError> {
		match self {
			| Self::Supported | Self::Degraded { .. } => Ok(()),
			| Self::Unsupported { reason } => Err(reason.into_error(feature)),
		}
	}

	/// Narrow to `Unsupported` unless `condition` holds. Only ever removes —
	/// that is the whole invariant of the lattice.
	///
	/// An already-unsupported axis keeps its ORIGINAL reason. Overwriting it
	/// would leave availability correct but the diagnosis wrong: a backend that
	/// does not implement an axis at all would be reported as merely needing a
	/// different session policy, sending the user to fix something that cannot
	/// help.
	fn require(self, condition: bool, reason: UnsupportedReason) -> Self {
		match self {
			| Self::Unsupported { .. } => self,
			| _ if condition => self,
			| _ => Self::Unsupported { reason },
		}
	}
}

impl UnsupportedReason {
	fn into_error(self, feature: &'static str) -> CapabilityError {
		match self {
			| Self::RequiresV5 => CapabilityError::RequiresV5 { feature },
			| Self::RequiresPersistentSession => {
				CapabilityError::RequiresPersistentSession { feature }
			}
			| Self::RequiresNonZeroReceiveMaximum => {
				CapabilityError::RequiresNonZeroReceiveMaximum { feature }
			}
			| Self::NotImplementedByBackend => {
				CapabilityError::UnsupportedByBackend { feature }
			}
		}
	}
}

impl Capabilities {
	/// Every axis unavailable for the same reason. The starting point a backend
	/// builds its tier-1 answer from, so adding an axis cannot silently default
	/// to "supported".
	pub(crate) const fn none(reason: UnsupportedReason) -> Self {
		let absent = Support::Unsupported { reason };
		Self {
			publish_properties: absent,
			subscribe_options: absent,
			shared_subscriptions: absent,
			outbound_ack_correlation: absent,
			deferred_inbound_ack: absent,
		}
	}

	/// Tier 2: remove whatever the requested connection cannot support.
	///
	/// The three MQTT 5 wire axes need the v5 protocol; deferred inbound ack
	/// additionally needs a session the broker keeps, because an unacknowledged
	/// message is only redelivered if the session survives.
	pub(crate) fn narrow_for(self, options: &ConnectionOptions) -> Self {
		let is_v5 = options.protocol == ProtocolVersion::V5;
		let persistent =
			!matches!(options.session, SessionPolicy::CleanPerConnection);
		let v5 = UnsupportedReason::RequiresV5;

		Self {
			publish_properties: self.publish_properties.require(is_v5, v5),
			subscribe_options: self.subscribe_options.require(is_v5, v5),
			shared_subscriptions: self.shared_subscriptions.require(is_v5, v5),
			outbound_ack_correlation: self.outbound_ack_correlation,
			deferred_inbound_ack: self.deferred_inbound_ack.require(
				persistent,
				UnsupportedReason::RequiresPersistentSession,
			),
		}
	}

	/// The axis governing a subscribe request.
	///
	/// One `Support` verdict is not enough here: `$share` and the per-filter
	/// options are separately absent on other backends, and the error message
	/// distinguishes them. Consulting whichever axis the request actually uses
	/// keeps both the verdict and the message honest.
	pub(crate) fn for_subscribe(self, options: &SubscribeOptions) -> Support {
		if options.share_group.is_some() {
			self.shared_subscriptions
		} else {
			self.subscribe_options
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::client::share_group::ShareGroup;

	fn all_supported() -> Capabilities {
		Capabilities {
			publish_properties: Support::Supported,
			subscribe_options: Support::Supported,
			shared_subscriptions: Support::Supported,
			outbound_ack_correlation: Support::Supported,
			deferred_inbound_ack: Support::Supported,
		}
	}

	fn options(protocol: ProtocolVersion) -> ConnectionOptions {
		let mut o = ConnectionOptions::new("c", "h", 1883);
		o.protocol = protocol;
		o
	}

	#[test]
	fn v4_removes_the_mqtt5_wire_axes() {
		let caps = all_supported().narrow_for(&options(ProtocolVersion::V4));
		for axis in [
			caps.publish_properties,
			caps.subscribe_options,
			caps.shared_subscriptions,
		] {
			assert_eq!(
				axis,
				Support::Unsupported {
					reason: UnsupportedReason::RequiresV5
				}
			);
		}
	}

	#[test]
	fn v5_keeps_the_mqtt5_wire_axes() {
		let caps = all_supported().narrow_for(&options(ProtocolVersion::V5));
		assert_eq!(caps.publish_properties, Support::Supported);
		assert_eq!(caps.subscribe_options, Support::Supported);
		assert_eq!(caps.shared_subscriptions, Support::Supported);
	}

	/// The point of ranging over the whole options value: a v5 connection is
	/// not sufficient evidence for a durable ack, because a clean session
	/// discards exactly the state redelivery depends on.
	#[test]
	fn deferred_ack_needs_a_persistent_session_even_on_v5() {
		let mut opts = options(ProtocolVersion::V5);
		opts.session = SessionPolicy::CleanPerConnection;
		assert_eq!(
			all_supported().narrow_for(&opts).deferred_inbound_ack,
			Support::Unsupported {
				reason: UnsupportedReason::RequiresPersistentSession
			}
		);

		opts.session = SessionPolicy::Resume;
		assert_eq!(
			all_supported().narrow_for(&opts).deferred_inbound_ack,
			Support::Supported
		);
	}

	/// Narrowing an already-absent axis must not restate WHY it is absent: the
	/// first unmet precondition is the actionable one. Tier 2 running over a
	/// backend that implements nothing must still say "not implemented", not
	/// "needs a persistent session".
	#[test]
	fn narrowing_preserves_the_original_reason() {
		let absent =
			Capabilities::none(UnsupportedReason::NotImplementedByBackend);
		for protocol in [ProtocolVersion::V4, ProtocolVersion::V5] {
			assert_eq!(absent.narrow_for(&options(protocol)), absent);
		}
	}

	#[test]
	fn each_rejection_names_its_own_precondition() {
		let caps = all_supported().narrow_for(&options(ProtocolVersion::V4));
		assert!(matches!(
			caps.publish_properties.check("f").unwrap_err(),
			CapabilityError::RequiresV5 { feature: "f" }
		));

		let mut opts = options(ProtocolVersion::V5);
		opts.session = SessionPolicy::CleanPerConnection;
		assert!(matches!(
			all_supported()
				.narrow_for(&opts)
				.deferred_inbound_ack
				.check("f")
				.unwrap_err(),
			CapabilityError::RequiresPersistentSession { feature: "f" }
		));

		assert!(matches!(
			Capabilities::none(UnsupportedReason::NotImplementedByBackend)
				.outbound_ack_correlation
				.check("f")
				.unwrap_err(),
			CapabilityError::UnsupportedByBackend { feature: "f" }
		));
	}

	/// A shared subscription must be judged by the shared-subscription axis, not
	/// by the per-filter-options axis — otherwise a backend that supports one
	/// and not the other reports the wrong verdict and the wrong message.
	#[test]
	fn subscribe_dispatch_picks_the_axis_the_request_uses() {
		let caps = Capabilities {
			shared_subscriptions: Support::Unsupported {
				reason: UnsupportedReason::NotImplementedByBackend,
			},
			..all_supported()
		};

		let plain = SubscribeOptions::default();
		assert_eq!(caps.for_subscribe(&plain), Support::Supported);

		let shared = SubscribeOptions {
			share_group: Some(ShareGroup::try_from("g").unwrap()),
			..SubscribeOptions::default()
		};
		assert_eq!(
			caps.for_subscribe(&shared),
			Support::Unsupported {
				reason: UnsupportedReason::NotImplementedByBackend
			}
		);
	}

	/// `Degraded` is not a rejection: the mechanism is present, and whether a
	/// weaker guarantee is acceptable is the caller's policy.
	#[test]
	fn degraded_passes_the_check() {
		assert!(
			Support::Degraded {
				limitation: Limitation::UnboundedInboundWindow,
			}
			.check("f")
			.is_ok()
		);
	}
}
