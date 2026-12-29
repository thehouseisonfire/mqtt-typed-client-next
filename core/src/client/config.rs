//! Configuration for MQTT client initialization

use std::marker::PhantomData;
use std::time::Duration;

use super::connection_options::{ConnectionOptions, LastWillMessage};
use super::error::UrlParseError;
use crate::{MessageSerializer, MqttClientError, TypedLastWill};

/// Client-level performance and behavior settings for the MQTT typed client.
///
/// These settings control internal resource allocation, performance characteristics,
/// and operational behavior of the MQTT client. Proper tuning can significantly
/// impact memory usage, throughput, and responsiveness under different workloads.
///
/// # Performance Tuning Guide
///
/// ## Low-Resource Environments (IoT devices, embedded systems):
/// ```rust
/// use mqtt_typed_client_core::ClientSettings;
///
/// ClientSettings {
///     topic_cache_size: 20,           // Minimal cache for memory conservation
///     event_loop_capacity: 5,         // Small buffer for low throughput
///     command_channel_capacity: 20,   // Reduced command queue
///     unsubscribe_channel_capacity: 5, // Minimal unsubscribe queue
///     connection_timeout_millis: 10000, // Longer timeout for slower networks
/// };
/// ```
///
/// ## High-Throughput Applications (real-time data processing):
/// ```rust
/// use mqtt_typed_client_core::ClientSettings;
///
/// ClientSettings {
///     topic_cache_size: 1000,         // Large cache for performance
///     event_loop_capacity: 100,       // Large buffer for message bursts
///     command_channel_capacity: 500,  // High command throughput
///     unsubscribe_channel_capacity: 50, // Handle dynamic subscriptions
///     connection_timeout_millis: 3000, // Fast timeout for responsive systems
/// };
/// ```
///
/// ## Balanced General Use (recommended defaults):
/// ```rust
/// use mqtt_typed_client_core::ClientSettings;
///
/// ClientSettings::default(); // Uses conservative but performant settings
/// ```
#[derive(Debug, Clone)]
pub struct ClientSettings {
	/// **Topic Path Cache Size** - LRU cache for parsed topic structures.
	///
	/// Caches `TopicPath` objects created from incoming MQTT topic strings to avoid
	/// repeated string parsing overhead. Each cache entry stores ~50-150 bytes.
	///
	/// **Impact:**
	/// - **Memory**: ~50-150 bytes × cache_size
	/// - **CPU**: Reduces topic string parsing for repeated topics
	/// - **Latency**: Faster message routing for cached topics
	///
	/// **Tuning Guidelines:**
	/// - **Low traffic** (< 100 unique topics): 50-100
	/// - **Medium traffic** (100-1000 unique topics): 200-500  
	/// - **High traffic** (1000+ unique topics): 500-2000
	/// - **Memory constrained**: 10-50
	///
	/// **Note:** Must be > 0. Cache uses LRU eviction policy.
	///
	/// **Default:** 100 (suitable for most applications)
	pub topic_cache_size: usize,

	/// Capacity of the backend request channels and the bounded queue
	/// for publishers waiting for admission. A publish returns a receipt
	/// only after the backend accepts it. Larger queues can absorb bigger
	/// bursts at the cost of more memory and longer waits under load.
	///
	/// Defaults to 10. Zero selects a rendezvous with the backend and a
	/// single waiting slot in the publisher queue.
	pub event_loop_capacity: usize,

	/// Capacity of each of the two bounded queues feeding the subscription
	/// manager. One carries subscription commands, the other incoming messages.
	/// Separate queues allow routing to continue during subscription setup.
	///
	/// Defaults to 100 entries per queue.
	pub command_channel_capacity: usize,

	/// Capacity of the queue for unsubscribe notifications. If it fills,
	/// the manager scans for closed subscribers to collect missed drops.
	/// Increasing the capacity can reduce scans during bursts of removals.
	///
	/// Defaults to 10 entries.
	pub unsubscribe_channel_capacity: usize,

	/// **Connection Timeout** - Maximum time to wait for initial MQTT connection.
	///
	/// Controls how long `MqttClient::connect()` will wait for the broker to
	/// respond with a successful ConnAck packet before timing out.
	///
	/// **Impact:**
	/// - **Startup time**: Longer timeout = slower failure detection
	/// - **Network resilience**: Shorter timeout = less tolerance for slow networks
	/// - **User experience**: Affects perceived application responsiveness
	///
	/// **Tuning Guidelines:**
	/// - **Local broker** (localhost): 1000-3000ms
	/// - **LAN broker** (same network): 3000-5000ms  
	/// - **Internet broker** (remote): 5000-15000ms
	/// - **Unreliable networks**: 10000-30000ms
	/// - **Fast-fail applications**: 1000-3000ms
	///
	/// **Trade-offs:**
	/// - **Shorter timeout**: Faster error feedback, may fail on slow networks
	/// - **Longer timeout**: More network tolerance, slower startup failures
	///
	/// **Default:** 5000ms (5 seconds, balanced for most network conditions)
	pub connection_timeout_millis: u64,
}

impl Default for ClientSettings {
	fn default() -> Self {
		Self {
			topic_cache_size: 100,
			event_loop_capacity: 10,
			command_channel_capacity: 100,
			unsubscribe_channel_capacity: 10,
			connection_timeout_millis: 5000,
		}
	}
}

/// Configuration for MQTT client creation
#[derive(Debug, Clone)]
pub struct MqttClientConfig<S> {
	/// Protocol-neutral MQTT connection options
	pub connection: ConnectionOptions,
	/// Client-level performance and behavior settings
	pub settings: ClientSettings,
	pub(crate) subscription_timeout: Duration,
	_serializer: PhantomData<S>,
}

impl<S> MqttClientConfig<S> {
	const DEFAULT_SUBSCRIPTION_TIMEOUT: Duration = Duration::from_secs(5);

	/// Create config with default settings
	pub fn new(client_id: &str, host: &str, port: u16) -> Self {
		Self {
			connection: ConnectionOptions::new(client_id, host, port),
			settings: ClientSettings::default(),
			subscription_timeout: Self::DEFAULT_SUBSCRIPTION_TIMEOUT,
			_serializer: PhantomData,
		}
	}

	/// Parse configuration from MQTT URL
	///
	/// Supports: tcp://, mqtt://, ssl://, mqtts://, ws://, wss://
	/// (see [`ConnectionOptions::from_url`] for the full grammar)
	pub fn from_url(url: &str) -> Result<Self, UrlParseError> {
		Ok(Self {
			connection: ConnectionOptions::from_url(url)?,
			settings: ClientSettings::default(),
			subscription_timeout: Self::DEFAULT_SUBSCRIPTION_TIMEOUT,
			_serializer: PhantomData,
		})
	}

	/// Create config for localhost:1883
	pub fn localhost(client_id: &str) -> Self {
		Self::new(client_id, "localhost", 1883)
	}

	/// Set the deadline for subscription setup, including SUBACK (default 5s).
	/// This applies to typed subscriptions, RPC and reconnects.
	pub fn with_subscription_timeout(
		&mut self,
		timeout: Duration,
	) -> &mut Self {
		self.subscription_timeout = timeout;
		self
	}

	/// Configure Last Will and Testament message
	///
	/// The Last Will message will be published by the broker if this client
	/// disconnects unexpectedly. Payload is serialized immediately using the
	/// configured serializer type.
	///
	/// # Example
	/// ```rust
	/// # use mqtt_typed_client_core::{MqttClientConfig, TextSerializer, TypedLastWill};
	/// # use mqtt_typed_client_core::QoS;
	/// let mut config = MqttClientConfig::<TextSerializer>::new("client", "broker", 1883);
	///
	/// // Create last will manually (in real code, use generated methods from #[mqtt_topic])
	/// let last_will = TypedLastWill {
	///     topic: "devices/123/status".to_string(),
	///     payload: "offline".to_string(),
	///     qos: QoS::AtLeastOnce,
	///     retain: true,
	/// };
	///
	/// config.with_last_will(last_will)?;
	/// # Ok::<(), mqtt_typed_client_core::MqttClientError>(())
	/// ```
	///
	/// # Errors
	/// Returns `MqttClientError::Serialization` if payload serialization fails.
	pub fn with_last_will<T>(
		&mut self,
		last_will: TypedLastWill<T>,
	) -> Result<&mut Self, MqttClientError>
	where
		S: MessageSerializer<T>,
	{
		let serializer = S::default();
		let payload = serializer
			.serialize(&last_will.payload)
			.map_err(|e| MqttClientError::Serialization(format!("{e:?}")))?;

		self.connection.last_will = Some(LastWillMessage {
			topic: last_will.topic,
			payload,
			qos: last_will.qos,
			retain: last_will.retain,
		});

		Ok(self)
	}
}
