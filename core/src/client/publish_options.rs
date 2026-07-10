//! Publish-time options: QoS, retain, and the MQTT 5 PUBLISH properties.
//!
//! [`PublishOptions`] is the public, builder-constructed surface passed to
//! [`MqttPublisher::publish_with`](crate::MqttPublisher::publish_with). Its
//! fields are private so every future property is an additive builder method
//! rather than a breaking struct change. The crate-internal [`PublishPropsWire`]
//! is the resolved form handed to the backend: QoS/retain flattened against the
//! publisher's defaults, plus the v5 property block (built only when a v5 field
//! is actually set, so a v4 connection never trips the capability check for a
//! plain qos/retain publish).

use std::time::Duration;

use bytes::Bytes;
use mqtt_topic_engine::QoS;
use rumqttc::v5::mqttbytes::v5::PublishProperties;

use crate::message_meta::PayloadFormat;

/// Per-publish options for [`MqttPublisher::publish_with`].
///
/// Construct via [`PublishOptions::builder`]. An unset `qos`/`retain` falls back
/// to the publisher's configured default; the remaining fields are MQTT 5
/// PUBLISH properties and, on a v4 connection, are rejected with a typed
/// [`CapabilityError`](crate::errors::CapabilityError) — never silently dropped.
#[derive(Clone, Debug, Default)]
pub struct PublishOptions {
	qos: Option<QoS>,
	retain: Option<bool>,
	message_expiry: Option<Duration>,
	user_properties: Vec<(String, String)>,
	content_type: Option<String>,
	payload_format: PayloadFormat,
	response_topic: Option<String>,
	correlation_data: Option<Vec<u8>>,
	// RESERVED (§2): topic alias is a per-connection transport optimization the
	// broker negotiates; exposing it needs alias-registry bookkeeping, so no
	// builder setter ships in 0.4. The field exists so the wire mapping and the
	// capability check are already alias-aware.
	topic_alias: Option<u16>,
}

impl PublishOptions {
	/// Start building a set of publish options.
	pub fn builder() -> PublishOptionsBuilder {
		PublishOptionsBuilder::default()
	}

	/// Resolve into the backend wire form, flattening `qos`/`retain` against the
	/// publisher's defaults and building the v5 property block only if a v5
	/// property was actually set.
	pub(crate) fn into_wire(
		self,
		default_qos: QoS,
		default_retain: bool,
	) -> PublishPropsWire {
		let qos = self.qos.unwrap_or(default_qos);
		let retain = self.retain.unwrap_or(default_retain);

		// `qos`/`retain` are PUBLISH-header fields, not v5 properties, so they
		// never count here — a qos/retain-only publish stays v4-legal (M6b).
		let has_v5 = self.message_expiry.is_some()
			|| !self.user_properties.is_empty()
			|| self.content_type.is_some()
			|| self.payload_format != PayloadFormat::Unspecified
			|| self.response_topic.is_some()
			|| self.correlation_data.is_some()
			|| self.topic_alias.is_some();

		let v5 = has_v5.then(|| PublishProperties {
			payload_format_indicator: match self.payload_format {
				| PayloadFormat::Utf8 => Some(1),
				| PayloadFormat::Unspecified => None,
			},
			message_expiry_interval: self.message_expiry.map(duration_to_secs),
			topic_alias: self.topic_alias,
			response_topic: self.response_topic,
			correlation_data: self.correlation_data.map(Bytes::from),
			user_properties: self.user_properties,
			// A publish never carries subscription identifiers — those are
			// broker→client only.
			subscription_identifiers: Vec::new(),
			content_type: self.content_type,
		});

		PublishPropsWire { qos, retain, v5 }
	}
}

/// Round a `Duration` up to whole seconds and saturate at `u32::MAX`, so a
/// sub-second expiry never collapses to `0` ("no expiry" on most brokers).
fn duration_to_secs(d: Duration) -> u32 {
	let secs = d.as_secs().saturating_add((d.subsec_nanos() > 0) as u64);
	secs.min(u32::MAX as u64) as u32
}

/// Builder for [`PublishOptions`]. Only the fields with a setter here are ACTIVE
/// in 0.4; `topic_alias` is reserved (no setter).
#[derive(Clone, Debug, Default)]
pub struct PublishOptionsBuilder {
	opts: PublishOptions,
}

impl PublishOptionsBuilder {
	/// Override the publisher's QoS for this publish.
	pub fn qos(mut self, qos: QoS) -> Self {
		self.opts.qos = Some(qos);
		self
	}

	/// Override the publisher's retain flag for this publish.
	pub fn retain(mut self, retain: bool) -> Self {
		self.opts.retain = Some(retain);
		self
	}

	/// Set the message-expiry interval (MQTT 5). Rounded up to whole seconds.
	pub fn message_expiry(mut self, expiry: Duration) -> Self {
		self.opts.message_expiry = Some(expiry);
		self
	}

	/// Append a user property (MQTT 5). Order is preserved and duplicate keys
	/// are allowed, per the spec.
	pub fn user_property(
		mut self,
		key: impl Into<String>,
		value: impl Into<String>,
	) -> Self {
		self.opts.user_properties.push((key.into(), value.into()));
		self
	}

	/// Set the payload content type (MQTT 5), e.g. `application/json`.
	pub fn content_type(mut self, content_type: impl Into<String>) -> Self {
		self.opts.content_type = Some(content_type.into());
		self
	}

	/// Declare the payload format indicator (MQTT 5).
	pub fn payload_format(mut self, format: PayloadFormat) -> Self {
		self.opts.payload_format = format;
		self
	}

	/// Set the response topic (MQTT 5 request/response).
	pub fn response_topic(mut self, topic: impl Into<String>) -> Self {
		self.opts.response_topic = Some(topic.into());
		self
	}

	/// Set the correlation data (MQTT 5 request/response), echoed back by the
	/// responder.
	pub fn correlation_data(mut self, data: impl Into<Vec<u8>>) -> Self {
		self.opts.correlation_data = Some(data.into());
		self
	}

	/// Finish building.
	pub fn build(self) -> PublishOptions {
		self.opts
	}
}

/// Backend-facing resolved publish parameters: QoS/retain flattened against the
/// publisher defaults, plus the v5 property block. `v5` is `Some` iff at least
/// one MQTT 5 property was set — which is exactly the capability-check predicate.
pub(crate) struct PublishPropsWire {
	pub(crate) qos: QoS,
	pub(crate) retain: bool,
	v5: Option<PublishProperties>,
}

impl PublishPropsWire {
	/// A plain qos/retain publish with no v5 properties (the `publish`/
	/// `publish_retain`/`publish_normal`/`clear_retained` path).
	pub(crate) fn plain(qos: QoS, retain: bool) -> Self {
		Self {
			qos,
			retain,
			v5: None,
		}
	}

	/// Whether this publish carries any MQTT 5 property (drives the v4
	/// capability check).
	pub(crate) fn has_v5_fields(&self) -> bool {
		self.v5.is_some()
	}

	/// Consume into `(qos, retain, v5_properties)` for backend dispatch.
	pub(crate) fn into_parts(self) -> (QoS, bool, Option<PublishProperties>) {
		(self.qos, self.retain, self.v5)
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn plain_options_carry_no_v5_fields() {
		// M6b false-positive guard: qos/retain are header fields, not v5 props.
		let wire = PublishOptions::builder()
			.qos(QoS::AtLeastOnce)
			.retain(true)
			.build()
			.into_wire(QoS::AtMostOnce, false);
		assert!(!wire.has_v5_fields());
		assert_eq!(wire.qos, QoS::AtLeastOnce);
		assert!(wire.retain);
	}

	#[test]
	fn defaults_fall_back_to_publisher() {
		let wire = PublishOptions::default().into_wire(QoS::ExactlyOnce, true);
		assert_eq!(wire.qos, QoS::ExactlyOnce);
		assert!(wire.retain);
		assert!(!wire.has_v5_fields());
	}

	#[test]
	fn builder_maps_every_active_v5_field() {
		let opts = PublishOptions::builder()
			.message_expiry(Duration::from_secs(60))
			.user_property("k", "v")
			.content_type("application/json")
			.payload_format(PayloadFormat::Utf8)
			.response_topic("resp/topic")
			.correlation_data(b"corr".to_vec())
			.build();
		let wire = opts.into_wire(QoS::AtMostOnce, false);
		assert!(wire.has_v5_fields());

		let (_, _, v5) = wire.into_parts();
		let props = v5.expect("v5 properties present");
		assert_eq!(props.payload_format_indicator, Some(1));
		assert_eq!(props.message_expiry_interval, Some(60));
		assert_eq!(props.response_topic.as_deref(), Some("resp/topic"));
		assert_eq!(props.correlation_data.as_deref(), Some(&b"corr"[..]));
		assert_eq!(props.content_type.as_deref(), Some("application/json"));
		assert_eq!(
			props.user_properties,
			vec![("k".to_string(), "v".to_string())]
		);
		assert!(props.subscription_identifiers.is_empty());
	}

	#[test]
	fn each_v5_field_alone_trips_has_v5_fields() {
		let base = || PublishOptions::builder();
		assert!(
			base()
				.message_expiry(Duration::from_secs(1))
				.build()
				.into_wire(QoS::AtMostOnce, false)
				.has_v5_fields()
		);
		assert!(
			base()
				.content_type("x")
				.build()
				.into_wire(QoS::AtMostOnce, false)
				.has_v5_fields()
		);
		assert!(
			base()
				.response_topic("x")
				.build()
				.into_wire(QoS::AtMostOnce, false)
				.has_v5_fields()
		);
		assert!(
			base()
				.correlation_data(vec![1u8])
				.build()
				.into_wire(QoS::AtMostOnce, false)
				.has_v5_fields()
		);
		assert!(
			base()
				.payload_format(PayloadFormat::Utf8)
				.build()
				.into_wire(QoS::AtMostOnce, false)
				.has_v5_fields()
		);
	}

	#[test]
	fn message_expiry_rounds_up_sub_second() {
		let wire = PublishOptions::builder()
			.message_expiry(Duration::from_millis(1))
			.build()
			.into_wire(QoS::AtMostOnce, false);
		let (_, _, v5) = wire.into_parts();
		assert_eq!(v5.unwrap().message_expiry_interval, Some(1));
	}
}
