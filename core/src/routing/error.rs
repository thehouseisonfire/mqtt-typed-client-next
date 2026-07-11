use arcstr::ArcStr;
use thiserror::Error;

use crate::client::subscribe_options::SubscribeOptions;

/// Errors when sending messages through channels
#[derive(Debug, Error)]
pub enum SendError {
	/// Channel has been closed
	#[error("Channel has been closed")]
	ChannelClosed,
}

/// Errors during subscription operations
#[derive(Debug, Error)]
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
	/// Failed to resubscribe to topics after reconnect
	#[error("Failed to resubscribe after reconnect")]
	ResubscribeFailed,
	/// Another active subscriber already holds this topic filter with different
	/// MQTT 5 subscribe options. One connection carries one subscription per
	/// filter, so divergent options cannot coexist: subscribe with matching
	/// options, or use a distinct filter.
	///
	/// Unsubscribe is processed asynchronously on a separate channel, so a
	/// just-dropped subscriber may still hold the filter for a brief window — a
	/// resubscribe with different options in that window can transiently see
	/// this error even though the caller believes the filter is free.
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
}
