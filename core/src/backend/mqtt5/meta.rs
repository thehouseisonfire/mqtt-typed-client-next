//! Inbound metadata: mqtt5's `Message` onto the facade's [`RawMeta`].

use ::mqtt5::types::{Message, MessageProperties};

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
	RawMeta {
		qos: from_backend(message.qos),
		retain: message.retain,
		dup: false,
		v5: mqtt5_meta(&message.properties),
	}
}

/// `None` when the PUBLISH carried no property the facade models.
///
/// Found by an A/B run against a live broker: mqtt5's `Message` always owns a
/// `MessageProperties`, defaulted, where rumqttc hands back
/// `Option<PublishProperties>` and yields `None` for a PUBLISH with no property
/// block. Mapping their struct unconditionally to `Some` made `meta.v5.is_some()`
/// answer differently per backend for the very same message — a public field
/// diverging on a detail of how a backend represents absence. This restores the
/// facade's meaning: `Some` iff the sender actually set something.
fn mqtt5_meta(props: &MessageProperties) -> Option<Mqtt5Meta> {
	let empty = props.payload_format_indicator.is_none()
		&& props.message_expiry_interval.is_none()
		&& props.response_topic.is_none()
		&& props.correlation_data.is_none()
		&& props.user_properties.is_empty()
		&& props.subscription_identifiers.is_empty()
		&& props.content_type.is_none();
	if empty {
		return None;
	}

	Some(Mqtt5Meta {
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
	})
}
