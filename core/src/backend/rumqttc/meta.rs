//! Mapping from an inbound v5 PUBLISH's `rumqttc` properties onto [`Mqtt5Meta`].
//!
//! A free function rather than an inherent method: see `error.rs` for why the
//! facade types must not carry per-backend constructors.

use std::time::Duration;

use crate::message_meta::{Mqtt5Meta, PayloadFormat};

/// Map an inbound v5 PUBLISH's properties into the facade. `topic_alias` is
/// intentionally not surfaced (an internal transport optimization, not
/// application data).
pub(super) fn mqtt5_meta(
	props: ::rumqttc::v5::mqttbytes::v5::PublishProperties,
) -> Mqtt5Meta {
	Mqtt5Meta {
		user_properties: props.user_properties,
		correlation_data: props.correlation_data.map(|b| b.to_vec()),
		response_topic: props.response_topic,
		content_type: props.content_type,
		// MQTT 5 caps subscription identifiers at 268,435,455, so they always
		// fit in u32 — the cast never truncates a spec-conformant value.
		subscription_identifiers: props
			.subscription_identifiers
			.into_iter()
			.map(|id| id as u32)
			.collect(),
		payload_format: PayloadFormat::from_indicator(
			props.payload_format_indicator,
		),
		message_expiry: props
			.message_expiry_interval
			.map(|secs| Duration::from_secs(secs as u64)),
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn from_v5_properties_maps_all_fields() {
		use ::rumqttc::v5::mqttbytes::v5::PublishProperties;
		let props = PublishProperties {
			payload_format_indicator: Some(1),
			message_expiry_interval: Some(60),
			topic_alias: Some(7),
			response_topic: Some("resp/topic".into()),
			correlation_data: Some(bytes::Bytes::from_static(b"corr")),
			user_properties: vec![("k".into(), "v".into())],
			subscription_identifiers: vec![3, 9],
			content_type: Some("application/json".into()),
		};
		let meta = mqtt5_meta(props);

		assert_eq!(meta.payload_format, PayloadFormat::Utf8);
		assert_eq!(meta.message_expiry, Some(Duration::from_secs(60)));
		assert_eq!(meta.response_topic.as_deref(), Some("resp/topic"));
		assert_eq!(meta.correlation_data.as_deref(), Some(&b"corr"[..]));
		assert_eq!(
			meta.user_properties,
			vec![("k".to_string(), "v".to_string())]
		);
		assert_eq!(meta.subscription_identifiers, vec![3u32, 9]);
		assert_eq!(meta.content_type.as_deref(), Some("application/json"));
		// topic_alias is intentionally not surfaced.
	}
}
