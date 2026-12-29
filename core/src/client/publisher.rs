use std::marker::PhantomData;

use arcstr::ArcStr;
use bytes::Bytes;
use mqtt_topic_engine::QoS;
use tokio::time::Instant;

use super::error::MqttClientError;
use super::publish_options::{PublishOptions, PublishPropsWire};
use super::receipt::{PublishOutcome, PublishReceipt};
use crate::backend::{PublishSender, Support};
use crate::message_serializer::MessageSerializer;

/// Typed MQTT publisher for a specific topic.
///
/// Created via `MqttClient::get_publisher()`. Supports QoS and retain configuration.
pub struct MqttPublisher<T, F> {
	publishes: PublishSender,
	publish_properties: Support,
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
		publishes: PublishSender,
		publish_properties: Support,
		serializer: F,
		topic: impl Into<ArcStr>,
	) -> Self {
		Self {
			publishes,
			publish_properties,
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

	/// Enqueue a publish. During reconnect, wait for subscription restoration.
	/// A successful enqueue does not guarantee broker acknowledgement.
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
	/// On MQTT 3.1.1, setting any MQTT 5 property returns
	/// [`CapabilityError::RequiresV5`](crate::errors::CapabilityError::RequiresV5)
	/// before serialization or waiting for queue space.
	pub async fn publish_with(
		&self,
		data: &T,
		opts: PublishOptions,
	) -> Result<PublishReceipt, MqttClientError> {
		self.prepare_publish(data, opts, None)?.await
	}

	/// Serialize before waiting for capacity so an RPC can check its remaining
	/// budget after a potentially expensive serializer returns.
	pub(crate) fn prepare_publish(
		&self,
		data: &T,
		opts: PublishOptions,
		deadline: Option<Instant>,
	) -> Result<
		impl Future<Output = Result<PublishReceipt, MqttClientError>> + '_,
		MqttClientError,
	> {
		let wire = opts.into_wire(self.qos, self.retain);
		if wire.v5.is_some() {
			self.publish_properties.check("MQTT 5 publish properties")?;
		}
		Ok(self.publish_wire(self.serialize(data)?, wire, deadline))
	}

	fn serialize(&self, data: &T) -> Result<Vec<u8>, MqttClientError> {
		self.serializer
			.serialize(data)
			.map_err(|e| MqttClientError::Serialization(format!("{e:?}")))
	}

	/// Return a receipt on enqueue. The connection tracks delivery separately.
	async fn publish_wire(
		&self,
		payload: Vec<u8>,
		wire: PublishPropsWire,
		deadline: Option<Instant>,
	) -> Result<PublishReceipt, MqttClientError> {
		self.publishes
			.publish(self.topic.clone(), Bytes::from(payload), wire, deadline)
			.await?;
		Ok(PublishReceipt::immediate(PublishOutcome::success()))
	}

	/// Internal helper to avoid code duplication
	async fn publish_with_retain_override(
		&self,
		data: &T,
		retain: bool,
	) -> Result<PublishReceipt, MqttClientError> {
		let payload = self.serialize(data)?;
		self.publish_wire(
			payload,
			PublishPropsWire::plain(self.qos, retain),
			None,
		)
		.await
	}

	/// Clear retained message for this topic
	///
	/// Sends an empty payload with retain=true to remove any retained message.
	/// Uses the same QoS level as configured for this publisher.
	pub async fn clear_retained(&self) -> Result<(), MqttClientError> {
		self.publish_wire(
			Vec::new(),
			PublishPropsWire::plain(self.qos, true),
			None,
		)
		.await
		.map(drop)
	}
}
