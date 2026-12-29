use std::marker::PhantomData;
use std::num::NonZeroUsize;
use std::time::Duration;

use arcstr::ArcStr;

use crate::{
	MessageSerializer, MqttClient, MqttClientError, MqttTopicSubscriber,
	ShareGroup, SubscriptionConfig, TopicPatternError, TopicPatternPath,
	structured::FromMqttMessage,
};

/// Immutable builder for configuring MQTT subscriptions.
///
/// # Overlapping subscriptions on one client
///
/// On a single connection, avoid holding a broad pattern and a narrower one that
/// overlaps it at the same time (for example a wildcard `home/+/light/+/state`
/// plus a filtered `home/+/light/1/state`). The broker delivers one copy per
/// matching filter, and the router fans each copy to every matching subscriber,
/// so a message matching both patterns is delivered to each subscriber more than
/// once. Subscribing to the *identical* pattern twice is fine (the subscribers
/// share one broker filter); it is the *overlap* that duplicates. Put a broad
/// observer on a separate connection, or deduplicate downstream. MQTT 5
/// subscription identifiers can remove this on v5 connections; tracked in
/// [issue #9](https://github.com/holovskyi/mqtt-typed-client/issues/9).
#[derive(Debug)]
pub struct SubscriptionBuilder<MessageType, F: Clone> {
	client: MqttClient<F>,
	pattern: TopicPatternPath,
	config: SubscriptionConfig,
	_phantom: PhantomData<MessageType>,
}

impl<MessageType, F> Clone for SubscriptionBuilder<MessageType, F>
where
	F: Clone,
{
	fn clone(&self) -> Self {
		Self {
			pattern: self.pattern.clone(),
			config: self.config.clone(),
			client: self.client.clone(),
			_phantom: PhantomData,
		}
	}
}

impl<MessageType, F> SubscriptionBuilder<MessageType, F>
where
	F: Clone,
{
	/// Create new builder with default pattern
	pub fn new(
		client: MqttClient<F>,
		default_pattern: TopicPatternPath,
	) -> Self {
		Self {
			client,
			pattern: default_pattern,
			config: SubscriptionConfig::default(),
			_phantom: PhantomData,
		}
	}

	/// Add value for topic wildcard parameter
	#[doc(hidden)]
	pub fn bind_parameter(
		mut self,
		param_name: impl Into<ArcStr>,
		value: impl Into<ArcStr>,
	) -> Result<Self, TopicPatternError> {
		self.pattern = self.pattern.bind_parameter(param_name, value)?;
		Ok(self)
	}

	/// Enable LRU cache for topic parsing optimization.
	///
	/// When the same MQTT topic paths are received repeatedly, caching the parsing results
	/// can significantly improve performance by avoiding redundant topic pattern matching.
	///
	/// # Parameters
	/// * `capacity` - Maximum number of topic parsing results to cache (LRU eviction)
	///   Set to 0 to disable caching entirely
	///
	/// # Performance Impact
	/// - **Memory**: ~50-200 bytes per cached topic (depending on topic complexity)
	/// - **CPU**: Reduces topic parsing overhead for repeated patterns
	/// - **Use case**: Most beneficial when same topics repeat frequently
	///
	/// # Examples
	/// ```rust,ignore
	/// // Cache last 100 topic parsing results
	/// let subscriber = client.my_topic()
	///     .subscription()
	///     .with_cache(100)
	///     .subscribe().await?;
	///
	/// // Disable caching for memory-constrained environments
	/// let subscriber = client.my_topic()
	///     .subscription()
	///     .with_cache(0)
	///     .subscribe().await?;
	/// ```
	pub fn with_cache(self, capacity: usize) -> Self {
		Self {
			pattern: self
				.pattern
				.with_cache_strategy(crate::CacheStrategy::new(capacity)),
			..self
		}
	}

	/// Set QoS level
	pub fn with_qos(mut self, qos: crate::QoS) -> Self {
		self.config.qos = qos;
		self
	}

	/// Do not receive this client's own publications on this subscription
	/// (MQTT 5 *No Local*).
	///
	/// **Requires an MQTT 5 connection:** subscribing on a v4 connection with
	/// this set fails fast with
	/// [`CapabilityError::RequiresV5`](crate::errors::CapabilityError).
	///
	/// **All subscribers to the same topic filter must agree on their subscribe
	/// options** — one connection carries one subscription per filter, so a later
	/// subscriber whose options differ is rejected with
	/// [`SubscriptionError::OptionsConflict`](crate::errors::SubscriptionError).
	pub fn with_no_local(mut self, no_local: bool) -> Self {
		self.config.subscribe_options.no_local = no_local;
		self
	}

	/// Keep the RETAIN flag as the publisher set it, instead of having the broker
	/// clear it on messages forwarded to this subscription (MQTT 5 *Retain As
	/// Published*).
	///
	/// Requires an MQTT 5 connection (fails fast on v4). Same same-filter
	/// agreement rule as [`with_no_local`](Self::with_no_local).
	///
	/// On a shared subscription ([`shared`](Self::shared)) the broker never
	/// *replays* retained messages (spec §4.8.2), but this flag still governs
	/// the RETAIN bit on live forwarded messages (spec §3.8.3.1) — so it is not
	/// inert there, unlike [`with_retain_handling`](Self::with_retain_handling).
	pub fn with_retain_as_published(
		mut self,
		retain_as_published: bool,
	) -> Self {
		self.config.subscribe_options.retain_as_published = retain_as_published;
		self
	}

	/// Control when the broker delivers retained messages for this subscription
	/// (MQTT 5 *Retain Handling*).
	///
	/// Requires an MQTT 5 connection (fails fast on v4). Same same-filter
	/// agreement rule as [`with_no_local`](Self::with_no_local).
	///
	/// Note: a reconnect resubscribes on the wire, so retained-message replay
	/// then follows this setting against the broker's session state
	/// (`OnNewSubscribe` replays only if the session did not already hold the
	/// subscription).
	///
	/// Inert on a shared subscription ([`shared`](Self::shared)): the broker
	/// never replays retained messages to shared subscriptions at subscribe
	/// time (spec §4.8.2), which is exactly what this setting controls.
	pub fn with_retain_handling(
		mut self,
		retain_handling: crate::RetainHandling,
	) -> Self {
		self.config.subscribe_options.retain_handling = retain_handling;
		self
	}

	/// Join a shared-subscription group (MQTT 5 `$share/<group>/…`): the broker
	/// delivers each matching message to exactly **one** member of the group,
	/// load-balancing across every subscriber that joined it — across any number
	/// of clients. The MQTT-native consumer group: N worker processes each
	/// `.shared("workers")` on the same filter, and the broker splits the load.
	///
	/// The group is a runtime value (deployment configuration, like a Kafka
	/// consumer-group id), so it is parsed and validated here; pass a `&str`, a
	/// `String`, or a pre-parsed [`ShareGroup`].
	///
	/// **Requires an MQTT 5 connection:** subscribing on a v4 connection with a
	/// group set fails fast with
	/// [`CapabilityError::RequiresV5`](crate::errors::CapabilityError).
	///
	/// **The group is part of this filter's subscription identity on this
	/// connection.** One connection carries one subscription per filter, and an
	/// incoming message arrives on the bare topic with no marker of which group
	/// matched — so one connection cannot hold two share flavors of one filter
	/// without cross-delivering between groups. A divergent later subscriber is
	/// rejected with
	/// [`SubscriptionError::ShareGroupConflict`](crate::errors::SubscriptionError);
	/// to run several groups (or a shared worker plus a plain observer) on one
	/// filter, use a separate client connection for each.
	///
	/// **Not combinable with [`with_no_local`](Self::with_no_local)** — that is
	/// an MQTT 5 protocol error ([MQTT-3.8.3-4]) and is rejected before any wire
	/// traffic with
	/// [`SubscriptionError::NoLocalOnShared`](crate::errors::SubscriptionError).
	/// Retained messages are never replayed to shared subscriptions (spec
	/// §4.8.2), so [`with_retain_handling`](Self::with_retain_handling) is inert
	/// here; [`with_retain_as_published`](Self::with_retain_as_published) still
	/// governs the RETAIN flag on live forwarded messages.
	///
	/// On a reconnect this client rejoins the group; messages that arrived while
	/// it was down went to the surviving members — that is the point of the
	/// feature. Queueing for an offline member is broker-defined; no promise
	/// either way.
	///
	/// # Errors
	/// Returns [`MqttClientError`] if the group name is not a valid MQTT
	/// ShareName (empty, or containing `/`, `+`, `#`).
	pub fn shared(
		mut self,
		group: impl TryInto<ShareGroup, Error: Into<MqttClientError>>,
	) -> Result<Self, MqttClientError> {
		self.config.subscribe_options.share_group =
			Some(group.try_into().map_err(Into::into)?);
		Ok(self)
	}

	/// Set the subscriber's delivery-channel capacity (buffered messages before
	/// backpressure kicks in). See [`SubscriptionConfig`] for the full
	/// buffer → grace → drop policy. Default: 500.
	///
	/// # Panics
	/// Panics if `capacity` is 0.
	pub fn with_channel_capacity(mut self, capacity: usize) -> Self {
		self.config.channel_capacity =
			NonZeroUsize::new(capacity).expect("channel_capacity must be > 0");
		self
	}

	/// Set how long a message may wait for a slow consumer before it is dropped
	/// (the grace period). See [`SubscriptionConfig`]. Default: 2s.
	pub fn with_slow_send_timeout(mut self, timeout: Duration) -> Self {
		self.config.slow_send_timeout = timeout;
		self
	}

	/// Set how many messages may queue behind an in-flight slow send before the
	/// newest incoming message is dropped. See [`SubscriptionConfig`].
	/// Default: 100.
	pub fn with_max_parked_messages(mut self, max: usize) -> Self {
		self.config.max_parked_messages = max;
		self
	}

	/// Override the default topic pattern with a custom one.
	///
	/// This allows using a different MQTT topic pattern than the one defined in the
	/// `#[mqtt_topic]` macro, while ensuring the parameter structure remains compatible.
	/// The new pattern must have the same parameter names and types as the original.
	///
	/// # Parameters
	/// * `custom_pattern` - New topic pattern string (e.g., "sensors/{location}/data/{sensor_id}")
	///
	/// # Compatibility Requirements
	/// - Same parameter names: `{location}`, `{sensor_id}`, etc.
	/// - Same parameter order and count
	/// - Parameter types must match the struct fields
	///
	/// # Use Cases
	/// - **Environment-specific patterns**: Different topic structures for dev/prod
	/// - **Multi-tenant systems**: Adding tenant prefixes to topics
	/// - **Legacy compatibility**: Supporting old topic formats
	/// - **A/B testing**: Different topic patterns for the same data structure
	///
	/// # Examples
	/// ```rust,ignore
	/// // Original pattern from macro: "sensors/{location}/{sensor_id}"
	/// // Override with environment-specific pattern:
	/// let subscriber = client.sensor_topic()
	///     .subscription()
	///     .with_pattern("prod/sensors/{location}/device/{sensor_id}")?  // ✅ Compatible
	///     .subscribe().await?;
	///
	/// // Multi-tenant pattern:
	/// let subscriber = client.sensor_topic()
	///     .subscription()
	///     .with_pattern("tenant_123/sensors/{location}/{sensor_id}")?  // ✅ Compatible
	///     .subscribe().await?;
	///
	/// // ❌ This would fail - different parameter names:
	/// // .with_pattern("sensors/{room}/{device_id}")  // Error: parameter mismatch
	/// ```
	///
	/// # Errors
	/// Returns `MqttClientError` if:
	/// - Pattern syntax is invalid
	/// - Parameter names don't match the original pattern
	/// - Parameter count differs from the original pattern
	pub fn with_pattern(
		self,
		custom_pattern: impl TryInto<TopicPatternPath, Error: Into<MqttClientError>>,
	) -> Result<Self, MqttClientError> {
		let new_pattern = custom_pattern.try_into().map_err(Into::into)?;
		let validated_pattern =
			self.pattern.check_pattern_compatibility(new_pattern)?;

		Ok(Self {
			pattern: validated_pattern,
			..self
		})
	}

	/// Subscribe using configured parameters
	pub async fn subscribe<PayloadType>(
		self,
	) -> Result<MqttTopicSubscriber<MessageType, PayloadType, F>, MqttClientError>
	where
		MessageType: FromMqttMessage<PayloadType, F::DeserializeError>,
		PayloadType: Send + Sync + 'static,
		F: Default + Clone + Send + Sync + MessageSerializer<PayloadType>,
	{
		let subscriber = self
			.client
			.subscribe_with_config(self.pattern, self.config)
			.await?;
		Ok(MqttTopicSubscriber::new(subscriber))
	}
}
