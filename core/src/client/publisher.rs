use std::marker::PhantomData;

use arcstr::ArcStr;
use bytes::Bytes;
use mqtt_topic_engine::QoS;

use super::error::MqttClientError;
use super::publish_options::{PublishOptions, PublishPropsWire};
use super::receipt::{PublishOutcome, PublishReceipt};
use crate::backend::{ActiveClient, MqttBackend};
use crate::message_serializer::MessageSerializer;

/// Typed MQTT publisher for a specific topic.
///
/// Created via `MqttClient::get_publisher()`. Supports QoS and retain configuration.
pub struct MqttPublisher<T, F> {
	client: ActiveClient,
	topic: ArcStr,
	qos: QoS,
	retain: bool,
	serializer: F,
	_phantom: PhantomData<T>,
}

impl<T, F> MqttPublisher<T, F>
where
	F: MessageSerializer<T>,
{
	/// Internal constructor. Use MqttClient::get_publisher() instead.
	pub(crate) fn new(
		client: ActiveClient,
		serializer: F,
		topic: impl Into<ArcStr>,
	) -> Self {
		Self {
			client,
			topic: topic.into(),
			qos: QoS::AtLeastOnce,
			retain: false,
			serializer,
			_phantom: PhantomData,
		}
	}
	/// Sets Quality of Service level for published messages.
	pub fn with_qos(mut self, qos: QoS) -> Self {
		self.qos = qos;
		self
	}

	/// Sets retain flag for published messages.
	pub fn with_retain(mut self, retain: bool) -> Self {
		self.retain = retain;
		self
	}

	/// Get the topic this publisher is configured for.
	pub fn topic(&self) -> &ArcStr {
		&self.topic
	}

	/// Get qos level for this publisher.
	pub fn qos(&self) -> QoS {
		self.qos
	}

	/// Get retain flag for this publisher.
	pub fn retain(&self) -> bool {
		self.retain
	}

	/// Publishes data to the configured topic.
	pub async fn publish(
		&self,
		data: &T,
	) -> Result<PublishReceipt, MqttClientError> {
		self.publish_with_retain_override(data, self.retain).await
	}

	/// Publishes data with retain flag explicitly set to true.
	pub async fn publish_retain(
		&self,
		data: &T,
	) -> Result<PublishReceipt, MqttClientError> {
		self.publish_with_retain_override(data, true).await
	}

	/// Publishes data with retain flag explicitly set to false.
	pub async fn publish_normal(
		&self,
		data: &T,
	) -> Result<PublishReceipt, MqttClientError> {
		self.publish_with_retain_override(data, false).await
	}

	/// Publishes data with per-publish [`PublishOptions`] (QoS/retain overrides
	/// and MQTT 5 properties).
	///
	/// Options left unset fall back to this publisher's configured QoS/retain.
	/// On a v4 connection a publish that sets any MQTT 5 property is rejected
	/// with a typed [`CapabilityError`](crate::errors::CapabilityError).
	pub async fn publish_with(
		&self,
		data: &T,
		opts: PublishOptions,
	) -> Result<PublishReceipt, MqttClientError> {
		let payload = self.serialize(data)?;
		self.publish_wire(payload, opts.into_wire(self.qos, self.retain))
			.await
	}

	fn serialize(&self, data: &T) -> Result<Vec<u8>, MqttClientError> {
		self.serializer
			.serialize(data)
			.map_err(|e| MqttClientError::Serialization(format!("{e:?}")))
	}

	/// Enqueue an already-serialized payload with the given wire options and
	/// return its receipt. In 0.4 the enqueue result is the whole outcome
	/// (`Success`); Track B threads a real ack through here.
	// The `map_err` below is a no-op while the active backend's error type IS
	// `MqttClientError`, which is what clippy objects to. It is load-bearing for
	// any backend whose error type merely converts into it, i.e. the whole point
	// of the `MqttBackend::Error: Into<MqttClientError>` bound.
	#[allow(clippy::useless_conversion)]
	async fn publish_wire(
		&self,
		payload: Vec<u8>,
		wire: PublishPropsWire,
	) -> Result<PublishReceipt, MqttClientError> {
		self.client
			.publish_raw(self.topic.as_str(), Bytes::from(payload), wire)
			.await
			.map_err(Into::<MqttClientError>::into)?;
		Ok(PublishReceipt::immediate(PublishOutcome::success()))
	}

	/// Internal helper to avoid code duplication
	async fn publish_with_retain_override(
		&self,
		data: &T,
		retain: bool,
	) -> Result<PublishReceipt, MqttClientError> {
		let payload = self.serialize(data)?;
		self.publish_wire(payload, PublishPropsWire::plain(self.qos, retain))
			.await
	}

	/// Clear retained message for this topic
	///
	/// Sends an empty payload with retain=true to remove any retained message.
	/// Uses the same QoS level as configured for this publisher.
	// See `publish_wire` for why the conversion stays.
	#[allow(clippy::useless_conversion)]
	pub async fn clear_retained(&self) -> Result<(), MqttClientError> {
		self.client
			.publish_raw(
				self.topic.as_str(),
				Bytes::new(),
				PublishPropsWire::plain(self.qos, true),
			)
			.await
			.map_err(Into::<MqttClientError>::into)
	}
}
