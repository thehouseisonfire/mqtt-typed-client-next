//! Inbound metadata: mqtt5's `Message` onto the facade's [`RawMeta`].

use ::mqtt5::types::Message;

use super::qos::from_backend;
use crate::message_meta::{Mqtt5Meta, PayloadFormat, RawMeta};

/// Every v5 property our facade models is present on their `Message`, with two
/// gaps that are theirs, not ours:
///
/// - **`dup` is not exposed.** `Message` drops the PUBLISH duplicate flag, so we
///   report `false` unconditionally. A redelivery is therefore indistinguishable
///   from a first delivery on this backend, which matters for the at-least-once
///   story and is a candidate upstream issue.
/// - **`topic_alias` is not exposed**, which costs nothing: it is already
///   resolved into `topic`.
pub(super) fn raw_meta(message: &Message) -> RawMeta {
	let props = &message.properties;
	RawMeta {
		qos: from_backend(message.qos),
		retain: message.retain,
		dup: false,
		v5: Some(Mqtt5Meta {
			user_properties: props.user_properties.clone(),
			correlation_data: props.correlation_data.clone(),
			response_topic: props.response_topic.clone(),
			content_type: props.content_type.clone(),
			subscription_identifiers: props.subscription_identifiers.clone(),
			payload_format: PayloadFormat::from_indicator(
				props.payload_format_indicator.map(u8::from),
			),
			message_expiry: props
				.message_expiry_interval
				.map(|secs| std::time::Duration::from_secs(u64::from(secs))),
		}),
	}
}
