//! Per-message MQTT metadata surfaced to subscribers.

use std::time::Duration;

use mqtt_topic_engine::QoS;

/// Protocol metadata attached to an incoming MQTT message.
///
/// Delivered alongside every message (as `Arc<MessageMeta>`, shared across all
/// subscribers of one publish). Read its fields; you never construct it in the
/// receive path — but [`MessageMeta::new`] is provided so you can build one in
/// your own handler tests.
#[non_exhaustive]
#[derive(Debug, Clone)]
pub struct MessageMeta {
	/// QoS of the delivered PUBLISH *packet* — NOT the subscription's granted
	/// QoS. With overlapping filters on one client the broker sends a single
	/// packet at the highest matching granted QoS, so a QoS-0 subscriber can
	/// observe a higher value here.
	pub qos: QoS,
	/// The broker delivered this as a retained message.
	pub retain: bool,
	/// The `dup` flag was set (a redelivery of a QoS > 0 packet).
	pub dup: bool,
	/// MQTT 5 properties. Always `None` on MQTT 3.1.1 (the only wire protocol in
	/// 0.3); reserved so v5 support lands additively.
	pub v5: Option<Mqtt5Meta>,
}

impl MessageMeta {
	/// Build metadata for an MQTT 3.1.1 message (`v5 == None`).
	///
	/// The library uses this on the receive path; it is public so downstream
	/// code can construct a `MessageMeta` in tests (the type is
	/// `#[non_exhaustive]`, so a struct literal is not available off-crate).
	pub fn new(qos: QoS, retain: bool, dup: bool) -> Self {
		Self {
			qos,
			retain,
			dup,
			v5: None,
		}
	}

	/// Build metadata carrying optional MQTT 5 properties.
	///
	/// Additive companion to [`new`](Self::new) (which is the `v5 == None`
	/// shorthand); used on the receive path when the packet carried v5
	/// properties, and available to downstream tests.
	pub fn with_v5(
		qos: QoS,
		retain: bool,
		dup: bool,
		v5: Option<Mqtt5Meta>,
	) -> Self {
		Self {
			qos,
			retain,
			dup,
			v5,
		}
	}
}

/// How an MQTT 5 PUBLISH payload is meant to be interpreted (the Payload Format
/// Indicator). Shared by the receive-side [`Mqtt5Meta`] and the publish options.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PayloadFormat {
	/// Unspecified bytes (indicator `0` or absent).
	#[default]
	Unspecified,
	/// UTF-8 encoded character data (indicator `1`).
	Utf8,
}

impl PayloadFormat {
	fn from_indicator(indicator: Option<u8>) -> Self {
		match indicator {
			// Only 0 and 1 are defined; anything else is treated as unspecified.
			| Some(1) => PayloadFormat::Utf8,
			| _ => PayloadFormat::Unspecified,
		}
	}

	/// The Payload Format Indicator wire value: `Some(1)` for UTF-8, `None` when
	/// unspecified (the send-side inverse of [`from_indicator`](Self::from_indicator)).
	pub(crate) fn to_indicator(self) -> Option<u8> {
		match self {
			| PayloadFormat::Utf8 => Some(1),
			| PayloadFormat::Unspecified => None,
		}
	}
}

/// MQTT 5 message properties, attached to an incoming message via
/// [`MessageMeta::v5`]. Always `None` on MQTT 3.1.1.
///
/// `#[non_exhaustive]`: further v5 properties can be surfaced additively.
#[non_exhaustive]
#[derive(Debug, Clone, Default)]
pub struct Mqtt5Meta {
	/// User properties (ordered, duplicate keys allowed), as sent by the peer.
	pub user_properties: Vec<(String, String)>,
	/// Correlation data, echoed back on RPC-style responses.
	pub correlation_data: Option<Vec<u8>>,
	/// Topic a response should be published to (RPC request/response).
	pub response_topic: Option<String>,
	/// MIME-style content type describing the payload.
	pub content_type: Option<String>,
	/// Subscription identifiers of the matching subscriptions.
	pub subscription_identifiers: Vec<u32>,
	/// Declared payload format (bytes vs UTF-8).
	pub payload_format: PayloadFormat,
	/// Message expiry, if the broker forwarded a remaining interval.
	pub message_expiry: Option<Duration>,
}

impl Mqtt5Meta {
	/// Map an inbound v5 PUBLISH's properties into the facade. `topic_alias` is
	/// intentionally not surfaced (an internal transport optimization, not
	/// application data).
	pub(crate) fn from_v5_properties(
		props: rumqttc::v5::mqttbytes::v5::PublishProperties,
	) -> Self {
		Self {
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
}

/// Raw per-message metadata carried from the event loop to the routing actor,
/// before it is promoted to a shared `Arc<MessageMeta>` in `handle_send`.
///
/// No longer `Copy`: the optional v5 properties carry owned `Vec`/`String` data.
#[derive(Debug, Clone)]
pub(crate) struct RawMeta {
	pub qos: QoS,
	pub retain: bool,
	pub dup: bool,
	pub v5: Option<Mqtt5Meta>,
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn from_v5_properties_maps_all_fields() {
		use rumqttc::v5::mqttbytes::v5::PublishProperties;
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
		let meta = Mqtt5Meta::from_v5_properties(props);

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

	#[test]
	fn payload_format_indicator_mapping() {
		assert_eq!(
			PayloadFormat::from_indicator(None),
			PayloadFormat::Unspecified
		);
		assert_eq!(
			PayloadFormat::from_indicator(Some(0)),
			PayloadFormat::Unspecified
		);
		assert_eq!(PayloadFormat::from_indicator(Some(1)), PayloadFormat::Utf8);
		// Undefined indicator values fall back to unspecified.
		assert_eq!(
			PayloadFormat::from_indicator(Some(9)),
			PayloadFormat::Unspecified
		);
	}

	#[test]
	fn payload_format_to_indicator_is_send_side_inverse() {
		assert_eq!(PayloadFormat::Utf8.to_indicator(), Some(1));
		assert_eq!(PayloadFormat::Unspecified.to_indicator(), None);
	}
}
