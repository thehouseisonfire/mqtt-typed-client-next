//! Connection capabilities for rumqttc-next. The requested protocol and
//! session policy can further restrict what the typed API supports.

use crate::client::{
	connection_options::{ConnectionOptions, ProtocolVersion, SessionPolicy},
	error::CapabilityError,
	subscribe_options::SubscribeOptions,
};

/// Per-axis availability on the current connection.
///
/// Availability depends on the protocol and session policy.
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
	/// Not available on this connection.
	Unsupported {
		/// The precondition that is not met.
		reason: UnsupportedReason,
	},
}

/// The precondition a feature requires.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UnsupportedReason {
	/// The feature is not representable on MQTT 3.1.1.
	RequiresV5,
	/// The feature needs the broker to keep session state across connections.
	RequiresPersistentSession,
	/// The typed client does not expose this rumqttc-next operation.
	NotExposedByFacade,
}

impl Support {
	/// Reject a feature whose precondition is missing.
	pub(crate) fn check(
		self,
		feature: &'static str,
	) -> Result<(), CapabilityError> {
		match self {
			| Self::Supported => Ok(()),
			| Self::Unsupported { reason } => Err(reason.into_error(feature)),
		}
	}

	/// Preserve the first unmet precondition. A different session policy
	/// cannot enable an operation the typed client does not expose.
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
			| Self::NotExposedByFacade => {
				CapabilityError::UnsupportedByBackend { feature }
			}
		}
	}
}

impl Capabilities {
	/// Both protocol crates are available. The typed API does not yet
	/// expose publish tracking or manual acknowledgements.
	pub(crate) fn for_connection(options: &ConnectionOptions) -> Self {
		Self {
			publish_properties: Support::Supported,
			subscribe_options: Support::Supported,
			shared_subscriptions: Support::Supported,
			..Self::none(UnsupportedReason::NotExposedByFacade)
		}
		.narrow_for(options)
	}

	/// New capabilities require explicit opt-in.
	const fn none(reason: UnsupportedReason) -> Self {
		let absent = Support::Unsupported { reason };
		Self {
			publish_properties: absent,
			subscribe_options: absent,
			shared_subscriptions: absent,
			outbound_ack_correlation: absent,
			deferred_inbound_ack: absent,
		}
	}

	/// Apply the protocol and session requirements.
	///
	/// The three MQTT 5 wire axes need the v5 protocol; deferred inbound ack
	/// additionally needs a session the broker keeps, because an unacknowledged
	/// message is only redelivered if the session survives.
	fn narrow_for(self, options: &ConnectionOptions) -> Self {
		let is_v5 = options.protocol == ProtocolVersion::V5;
		// Not `!= CleanPerConnection`: `ResumeFor(ZERO)` lowers to a session
		// expiry of 0, which tells the broker to discard the session at
		// disconnect — indistinguishable from a clean session for redelivery,
		// and so not evidence of durability. The lowering rounds any non-zero
		// duration up to one second, so non-zero is exactly the boundary.
		let persistent = match options.session {
			| SessionPolicy::CleanPerConnection => false,
			| SessionPolicy::Resume => true,
			| SessionPolicy::ResumeFor(d) => !d.is_zero(),
		};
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

	/// Reject a subscribe request that needs an axis this connection lacks.
	///
	/// A request may require both shared subscriptions and filter options.
	pub(crate) fn check_subscribe(
		self,
		options: &SubscribeOptions,
	) -> Result<(), CapabilityError> {
		if options.share_group.is_some() {
			self.shared_subscriptions
				.check("MQTT 5 shared subscriptions ($share)")?;
		}
		if options.uses_filter_options() {
			self.subscribe_options.check("MQTT 5 subscribe options")?;
		}
		Ok(())
	}
}

#[cfg(test)]
mod tests {
	use std::time::Duration;

	use super::*;
	use crate::client::{
		share_group::ShareGroup, subscribe_options::RetainHandling,
	};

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

	#[test]
	fn narrowing_preserves_the_original_reason() {
		let absent = Capabilities::none(UnsupportedReason::NotExposedByFacade);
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
			Capabilities::none(UnsupportedReason::NotExposedByFacade)
				.outbound_ack_correlation
				.check("f")
				.unwrap_err(),
			CapabilityError::UnsupportedByBackend { feature: "f" }
		));
	}

	/// A request that needs both axes must be judged by both. Picking one would
	/// let `$share` + a per-filter option through on a backend that supports
	/// shared subscriptions but not the per-filter knobs.
	#[test]
	fn subscribe_checks_every_axis_the_request_uses() {
		let no_filter_options = Capabilities {
			subscribe_options: Support::Unsupported {
				reason: UnsupportedReason::NotExposedByFacade,
			},
			..all_supported()
		};

		let shared = SubscribeOptions {
			share_group: Some(ShareGroup::try_from("g").unwrap()),
			..SubscribeOptions::default()
		};
		// $share alone is fine on this backend.
		assert!(no_filter_options.check_subscribe(&shared).is_ok());

		// $share PLUS a per-filter option is not, and the message names the
		// axis that is actually missing.
		let shared_and_filtered = SubscribeOptions {
			retain_handling: RetainHandling::Never,
			..shared.clone()
		};
		assert!(matches!(
			no_filter_options
				.check_subscribe(&shared_and_filtered)
				.unwrap_err(),
			CapabilityError::UnsupportedByBackend {
				feature: "MQTT 5 subscribe options"
			}
		));
	}

	/// The share-group axis is consulted for a shared subscription even when the
	/// per-filter options are all default.
	#[test]
	fn subscribe_rejects_share_on_a_backend_without_it() {
		let no_share = Capabilities {
			shared_subscriptions: Support::Unsupported {
				reason: UnsupportedReason::NotExposedByFacade,
			},
			..all_supported()
		};
		assert!(
			no_share
				.check_subscribe(&SubscribeOptions::default())
				.is_ok()
		);
		assert!(matches!(
			no_share
				.check_subscribe(&SubscribeOptions {
					share_group: Some(ShareGroup::try_from("g").unwrap()),
					..SubscribeOptions::default()
				})
				.unwrap_err(),
			CapabilityError::UnsupportedByBackend {
				feature: "MQTT 5 shared subscriptions ($share)"
			}
		));
	}

	/// `ResumeFor(ZERO)` lowers to a session expiry of 0, which discards the
	/// session at disconnect. Treating it as persistent would report a durable
	/// ack over a connection that cannot redeliver.
	#[test]
	fn resume_for_zero_is_not_a_persistent_session() {
		let mut opts = options(ProtocolVersion::V5);

		opts.session = SessionPolicy::ResumeFor(Duration::ZERO);
		assert_eq!(
			all_supported().narrow_for(&opts).deferred_inbound_ack,
			Support::Unsupported {
				reason: UnsupportedReason::RequiresPersistentSession
			}
		);

		// Any non-zero duration rounds up to at least one second on the wire.
		opts.session = SessionPolicy::ResumeFor(Duration::from_nanos(1));
		assert_eq!(
			all_supported().narrow_for(&opts).deferred_inbound_ack,
			Support::Supported
		);
	}
}
