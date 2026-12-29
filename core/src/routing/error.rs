use arcstr::ArcStr;
use thiserror::Error;

use crate::client::share_group::ShareGroup;
use crate::client::subscribe_options::SubscribeOptions;

/// Errors when sending messages through channels
#[derive(Debug, Error)]
pub enum SendError {
	/// Channel has been closed
	#[error("Channel has been closed")]
	ChannelClosed,
}

/// Errors during subscription operations
#[derive(Debug, Clone, Error)]
#[non_exhaustive]
pub enum SubscriptionError {
	/// Communication channel closed
	#[error("Communication channel closed")]
	ChannelClosed,
	/// Response from subscription manager was lost
	#[error("Response from subscription manager was lost")]
	ResponseLost,
	/// Failed to subscribe to MQTT broker
	#[error("Failed to subscribe to MQTT broker")]
	SubscribeFailed,
	/// The broker rejected the requested filter.
	#[error("Broker rejected subscription: {reason:?}")]
	Rejected {
		/// MQTT SUBACK failure reason.
		reason: crate::SubReasonCode,
	},
	/// Subscription setup did not complete before the deadline.
	#[error("Timed out waiting for subscription readiness")]
	Timeout,
	/// Failed to resubscribe to topics after reconnect
	#[error("Failed to resubscribe after reconnect")]
	ResubscribeFailed,
	/// Another active subscriber already holds this topic filter with different
	/// MQTT 5 subscribe options. One connection carries one subscription per
	/// filter, so divergent options cannot coexist: subscribe with matching
	/// options, or use a distinct filter.
	#[error(
		"subscribe options conflict on '{pattern}': requested {requested:?}, \
		 established {established:?}"
	)]
	OptionsConflict {
		/// The topic filter (MQTT pattern) whose options collided.
		pattern: ArcStr,
		/// The options this subscribe asked for.
		requested: SubscribeOptions,
		/// The options already established by an earlier active subscriber.
		established: SubscribeOptions,
	},
	/// This topic filter is already subscribed on this connection with a
	/// different share group (or none). The broker delivers on the bare topic
	/// with no group marker, so one connection cannot carry two flavors of one
	/// filter without silently cross-delivering between groups. Join the other
	/// group from a separate client connection instead.
	#[error(
		"share-group conflict on '{pattern}': requested {requested:?}, \
		 established {established:?} — one connection cannot hold two share \
		 flavors of one filter; use a separate connection"
	)]
	ShareGroupConflict {
		/// The topic filter (MQTT pattern) whose share group collided.
		pattern: ArcStr,
		/// The share group this subscribe asked for (`None` = plain).
		requested: Option<ShareGroup>,
		/// The share group already established by an earlier active subscriber
		/// (`None` = plain).
		established: Option<ShareGroup>,
	},
	/// `no_local` was combined with a shared subscription — an MQTT 5 protocol
	/// error ([MQTT-3.8.3-4]); a compliant broker would disconnect. Rejected
	/// before any wire traffic.
	#[error(
		"`no_local` is not allowed on a shared subscription (filter \
		 '{pattern}') — MQTT 5 protocol error [MQTT-3.8.3-4]"
	)]
	NoLocalOnShared {
		/// The topic filter (MQTT pattern) the illegal combination was on.
		pattern: ArcStr,
	},
	/// The subscribe pattern's first segment is `$share`. A raw `$share/…`
	/// pattern subscribes on the wire but never matches locally (messages
	/// arrive on the bare topic), silently delivering nothing — use
	/// `.shared(group)` on the subscription builder instead.
	#[error(
		"pattern '{pattern}' starts with `$share`: use `.shared(group)` \
		 instead of a raw `$share/…` pattern"
	)]
	SharePrefixInPattern {
		/// The offending topic pattern.
		pattern: ArcStr,
	},
}
