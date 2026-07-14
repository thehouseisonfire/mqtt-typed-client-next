use std::time::Duration;

use arcstr::ArcStr;
use bytes::Bytes;
use tokio::sync::watch;
use tokio::time;
use tracing::{debug, error, info, warn};

use super::config::MqttClientConfig;
use super::connection_options::ProtocolVersion;
use super::error::MqttClientError;
use super::protocol::{
	BackendClient, BackendEvent, BackendEventLoop, DisconnectInitiator,
};
use super::publisher::MqttPublisher;
use super::rpc::{MqttRpcCaller, RpcOptions};
use super::subscriber::MqttSubscriber;
use crate::client::error::ConnectionEstablishmentError;
use crate::connection::MqttConnection;
use crate::connection_state::{ConnectionState, DisconnectReason};
use crate::message_serializer::MessageSerializer;
use crate::routing::subscription_manager::SubscriptionConfig;
use crate::routing::{SubscriptionManagerActor, SubscriptionManagerHandler};
use crate::topic::{TopicError, TopicPatternPath};

/// Type-safe MQTT client with automatic subscription management.
///
/// Provides typed publishers and subscribers with automatic serialization.
/// Connection lifecycle is managed separately via `MqttConnection`.
#[derive(Clone, Debug)]
pub struct MqttClient<F> {
	client: BackendClient,
	subscription_manager_handler: SubscriptionManagerHandler<Bytes>,
	serializer: F,
	/// Seed handle for the connection-state watch channel. This handle is NEVER
	/// polled (`changed()`/`borrow_and_update()`), so it stays frozen at the
	/// initial watch version: every `connection_state()` clone inherits that
	/// frozen version, so a task subscribing AFTER a terminal transition still
	/// observes `Disconnected` on its first read. Advancing this handle would
	/// make late subscribers miss the terminal state.
	state_rx: watch::Receiver<ConnectionState>,
}

/// A successfully bootstrapped connection: the polled event loop plus the
/// `session_present` flag from its CONNACK (used to seed the initial
/// `ConnectionState::Connected`).
struct Established {
	event_loop: BackendEventLoop,
	session_present: bool,
}

impl<F> MqttClient<F>
where F: Default + Clone + Send + Sync + 'static
{
	/// Create MQTT client with default configuration.
	///
	/// Returns both client and connection handle. Keep connection alive
	/// for the session duration, call `connection.shutdown()` when done.
	pub async fn connect(
		url: &str,
	) -> Result<(Self, MqttConnection), MqttClientError> {
		let config = MqttClientConfig::<F>::from_url(url)?;
		Self::connect_with_config(config).await
	}

	/// Create a new MQTT client with custom configuration
	pub async fn connect_with_config(
		config: MqttClientConfig<F>,
	) -> Result<(Self, MqttConnection), MqttClientError> {
		let topic_path_cache_capacity =
			std::num::NonZeroUsize::new(config.settings.topic_cache_size)
				.ok_or_else(|| {
					MqttClientError::ConfigurationValue(
						"topic_cache_size must be greater than 0".to_string(),
					)
				})?;
		// These feed `tokio::sync::mpsc::channel`, which panics on 0. Reject 0
		// here (a clean pre-connect error) instead of panicking after CONNACK.
		// `event_loop_capacity` is deliberately not guarded: it feeds rumqttc's
		// `flume::bounded`, where 0 is a valid rendezvous channel.
		for (name, value) in [
			(
				"command_channel_capacity",
				config.settings.command_channel_capacity,
			),
			(
				"unsubscribe_channel_capacity",
				config.settings.unsubscribe_channel_capacity,
			),
		] {
			if value == 0 {
				return Err(MqttClientError::ConfigurationValue(format!(
					"{name} must be greater than 0"
				)));
			}
		}
		// Single facade -> backend conversion point (validates instead of
		// inheriting rumqttc's assert-panics). The protocol chosen at connect
		// selects the v4 or v5 backend stack; both ship in the one crate.
		let capacity = config.settings.event_loop_capacity;
		let (client, new_event_loop) = match config.connection.protocol {
			| ProtocolVersion::V4 => {
				let options = config.connection.to_backend_v4()?;
				let (client, event_loop) =
					rumqttc::AsyncClient::new(options, capacity);
				(BackendClient::V4(client), BackendEventLoop::V4(event_loop))
			}
			| ProtocolVersion::V5 => {
				let options = config.connection.to_backend_v5()?;
				let (client, event_loop) =
					rumqttc::v5::AsyncClient::new(options, capacity);
				(BackendClient::V5(client), BackendEventLoop::V5(event_loop))
			}
		};

		let timeout_millis = config.settings.connection_timeout_millis;
		let connection_timeout = Duration::from_millis(timeout_millis);
		let Established {
			event_loop: connected_event_loop,
			session_present,
		} = tokio::time::timeout(
			connection_timeout,
			Self::establish_connection(new_event_loop),
		)
		.await
		.map_err(|_| ConnectionEstablishmentError::Timeout { timeout_millis })?
		.map_err(MqttClientError::ConnectionEstablishment)?;

		let (controller, handler) = SubscriptionManagerActor::spawn(
			client.clone(),
			topic_path_cache_capacity,
			config.settings.command_channel_capacity,
			config.settings.unsubscribe_channel_capacity,
		);

		// Seed the connection-state channel from the bootstrap CONNACK. `connect`
		// only returns after a successful CONNACK, so `Connected` is always the
		// correct initial state.
		let (state_tx, state_rx) =
			watch::channel(ConnectionState::Connected { session_present });

		// Spawn the event loop in a separate task to handle MQTT messages
		// The event loop will terminate when it receives a Disconnect packet
		let handler_clone = handler.clone();
		let event_loop_handle = tokio::spawn(async move {
			Self::run(connected_event_loop, handler_clone, state_tx).await;
		});
		let fresh_client = Self {
			client: client.clone(),
			subscription_manager_handler: handler.clone(),
			serializer: F::default(),
			state_rx,
		};
		let connection =
			MqttConnection::new(client, controller, event_loop_handle);
		Ok((fresh_client, connection))
	}

	async fn establish_connection(
		mut event_loop: BackendEventLoop,
	) -> Result<Established, ConnectionEstablishmentError> {
		loop {
			match event_loop.poll().await {
				| Ok(BackendEvent::Connected { session_present }) => {
					debug!("MQTT connection established successfully");
					return Ok(Established {
						event_loop,
						session_present,
					});
				}
				// A v5 broker DISCONNECT during the handshake surfaces as a
				// normalized `Disconnected` (see `BackendEventLoop::poll`); fail
				// fast with its reason code instead of looping until timeout.
				| Ok(BackendEvent::Disconnected {
					initiator: DisconnectInitiator::Broker,
					reason_code,
				}) => {
					debug!(reason_code = ?reason_code, "Broker disconnected during bootstrap");
					return Err(
						ConnectionEstablishmentError::BrokerDisconnected {
							reason_code,
						},
					);
				}
				| Ok(_) => {
					debug!("Bootstrap phase event");
				}
				// A broker rejection arrives as a poll error carrying the
				// protocol-typed connection error; `into_establishment_error`
				// recovers the CONNACK reason code (v4/v5) instead of losing it.
				| Err(poll_err) => {
					debug!(error = %poll_err, "MQTT connection error during bootstrap phase");
					return Err(poll_err.into_establishment_error());
				}
			}
		}
	}

	/// Main event loop that processes MQTT messages and handles graceful shutdown
	/// The loop terminates naturally when receiving a Disconnect packet (Incoming or Outgoing)
	async fn run(
		mut event_loop: BackendEventLoop,
		subscription_manager: SubscriptionManagerHandler<Bytes>,
		state_tx: watch::Sender<ConnectionState>,
	) {
		// Two distinct counters, deliberately NOT merged:
		//  - `error_count` drives the exponential backoff and the
		//    `MAX_CONSECUTIVE_ERRORS` termination. It resets only on real
		//    progress (a delivered message or other notification), NOT on a bare
		//    reconnect CONNACK — so a broker that keeps accepting then dropping
		//    the connection still accumulates toward termination with a growing
		//    backoff, instead of storming reconnects at the 100ms floor forever.
		//  - `reconnect_attempt` is the observable `Reconnecting { attempt }`
		//    value: consecutive poll failures since the last successful poll. It
		//    resets on ANY success (reconnect, message, or notification).
		let mut error_count = 0;
		let mut reconnect_attempt = 0;
		const MAX_CONSECUTIVE_ERRORS: u32 = 10;
		const INITIAL_RETRY_DELAY: Duration = Duration::from_millis(100);
		const MAX_RETRY_DELAY: Duration = Duration::from_secs(30);

		// Main processing loop - continues until Disconnect packet is received.
		// Each `break` yields the terminal `DisconnectReason`, published once
		// after the loop (single exit point, mirroring the single cleanup trigger).
		// State publishes are best-effort: `send` only errors once every
		// `MqttClient` (holding a receiver) is dropped.
		let reason = loop {
			match event_loop.poll().await {
				| Ok(BackendEvent::Connected {
					session_present: false,
				}) => {
					info!(
						"MQTT reconnected without session, resubscribing to \
						 all topics"
					);
					reconnect_attempt = 0;
					let _ = subscription_manager
						.resubscribe_all()
						.await
						.inspect_err(|err| {
							error!(error = ?err, "Failed to resubscribe to topics");
						});
					let _ = state_tx.send(ConnectionState::Connected {
						session_present: false,
					});
				}
				| Ok(BackendEvent::Connected {
					session_present: true,
				}) => {
					info!(
						"MQTT reconnected with session preserved, \
						 subscriptions maintained by broker"
					);
					reconnect_attempt = 0;
					let _ = state_tx.send(ConnectionState::Connected {
						session_present: true,
					});
				}
				| Ok(BackendEvent::Message {
					topic,
					payload,
					meta,
				}) => {
					// A delivered message is real progress: reset both counters.
					error_count = 0;
					reconnect_attempt = 0;

					debug!(topic = %topic, payload_size = payload.len(), "Received MQTT message");

					if let Err(err) = subscription_manager
						.dispatch_incoming_message(topic, meta, payload)
						.await
					{
						error!(error = ?err, "Failed to send data to subscription manager");
					}
				}
				| Ok(BackendEvent::Disconnected {
					initiator: DisconnectInitiator::Broker,
					reason_code,
				}) => {
					info!(reason_code = ?reason_code, "Received MQTT Disconnect packet from server");
					// Server initiated disconnect - terminate gracefully
					break DisconnectReason::BrokerDisconnected { reason_code };
				}
				| Ok(BackendEvent::Disconnected {
					initiator: DisconnectInitiator::Client,
					reason_code: _,
				}) => {
					info!("Sent MQTT Disconnect packet to server");
					// Client initiated disconnect (via shutdown()) - terminate gracefully
					break DisconnectReason::CleanShutdown;
				}
				| Ok(BackendEvent::Progress) => {
					// A successful poll: reset both counters.
					error_count = 0;
					reconnect_attempt = 0;
				}
				| Ok(BackendEvent::SubAckObserved { failures }) => {
					// A SUBACK is a successful poll: reset both counters.
					error_count = 0;
					reconnect_attempt = 0;
					// The broker rejected one or more filters. We cannot say WHICH
					// `subscribe()` they belong to (§3a: a SUBACK is not
					// correlatable to a request in 0.4), so surface an honest
					// connection-level warning rather than a per-subscriber error.
					// Fires on both the initial subscribe and the resubscribe path.
					if !failures.is_empty() {
						warn!(
							?failures,
							"broker rejected one or more subscription filters \
							 (SUBACK); not correlatable to a specific \
							 subscribe() in 0.4"
						);
					}
				}
				| Err(err) => {
					error_count += 1;
					reconnect_attempt += 1;
					error!(error_count = error_count, error = %err, "MQTT event loop error");

					if error_count >= MAX_CONSECUTIVE_ERRORS {
						error!(
							error_count = error_count,
							max_errors = MAX_CONSECUTIVE_ERRORS,
							"Too many consecutive errors, terminating event \
							 loop"
						);
						break DisconnectReason::MaxErrorsExceeded {
							errors: error_count,
						};
					}

					let _ = state_tx.send(ConnectionState::Reconnecting {
						attempt: reconnect_attempt,
					});

					// Exponential backoff with jitter
					let delay = INITIAL_RETRY_DELAY
						* 2_u32.pow((error_count - 1).min(10));
					let delay = delay.min(MAX_RETRY_DELAY);

					warn!(delay = ?delay, error_count = error_count, "Retrying MQTT connection");
					time::sleep(delay).await;
				}
			}
		};
		info!("MQTT event loop terminated gracefully");
		// Event loop naturally terminated after receiving Disconnect packet
		// This ensures all MQTT messages were properly processed before shutdown

		// Publish the terminal state BEFORE closing the message streams, so a
		// task watching `connection_state()` can react before its `receive()`
		// starts yielding `None`.
		let _ = state_tx.send(ConnectionState::Disconnected { reason });

		// Terminal death (any of the three break paths above) must close the
		// subscriber channels, otherwise every consumer parks on `receive().await`
		// forever. On explicit `MqttConnection::shutdown()` the controller already
		// tore the actor down, so this is a harmless no-op on a closed channel.
		subscription_manager.shutdown().await;
	}

	/// Create typed publisher for specific topic.
	///
	/// Topic must not contain wildcard characters (`+`, `#`).
	pub fn get_publisher<T>(
		&self,
		topic: impl Into<ArcStr>,
	) -> Result<MqttPublisher<T, F>, TopicError>
	where
		F: MessageSerializer<T>,
	{
		let topic = topic.into();
		//Add type illegal topic
		validate_mqtt_topic(topic.as_str())?;
		Ok(MqttPublisher::new(
			self.client.clone(),
			self.serializer.clone(),
			topic,
		))
	}

	/// Subscribe to topic pattern with default configuration.
	///
	/// Supports MQTT wildcards: `+` (single level), `#` (multi-level).
	pub async fn subscribe<T>(
		&self,
		topic: impl TryInto<TopicPatternPath, Error: Into<MqttClientError>>,
	) -> Result<MqttSubscriber<T, F>, MqttClientError>
	where
		T: 'static + Send + Sync,
		F: MessageSerializer<T>,
	{
		self.subscribe_with_config(topic, SubscriptionConfig::default())
			.await
	}

	/// Subscribe with custom configuration (QoS, caching strategy)
	pub async fn subscribe_with_config<T>(
		&self,
		topic: impl TryInto<TopicPatternPath, Error: Into<MqttClientError>>,
		config: SubscriptionConfig,
	) -> Result<MqttSubscriber<T, F>, MqttClientError>
	where
		T: 'static + Send + Sync,
		F: MessageSerializer<T>,
		//TP: TryInto<TopicPatternPath>,
		//TP::Error: Into<MqttClientError>
	{
		let topic_pattern = topic.try_into().map_err(Into::into)?;
		// v5 fail-fast at the single subscribe funnel: a non-default MQTT 5
		// subscribe option on a v4 connection is a typed capability error the
		// user can match on, rather than the actor-flattened `SubscribeFailed`
		// the deeper `subscribe_raw` backstop would surface. Mirrors the RPC
		// setup gate.
		if config.subscribe_options.requires_v5() && !self.is_v5() {
			return Err(crate::errors::CapabilityError::RequiresV5 {
				feature: config.subscribe_options.requires_v5_feature(),
			}
			.into());
		}
		let subscriber = self
			.subscription_manager_handler
			.create_subscription(topic_pattern, config)
			.await?;
		Ok(MqttSubscriber::new(subscriber, self.serializer.clone()))
	}

	/// Set up this client as an RPC requester with default options.
	///
	/// Subscribes to a unique response topic and starts the reply-dispatch task;
	/// the returned [`MqttRpcCaller`] is the handle every `call` goes through.
	/// **v5-only:** fails fast with
	/// [`CapabilityError::RequiresV5`](crate::CapabilityError) on a v4 connection.
	/// `Clone` the returned handle to share it; calling `rpc()` again opens a
	/// second subscription and dispatch task.
	///
	/// # Diagnosing "every call times out"
	///
	/// All calls on this caller share one response-topic subscription
	/// (`rpc/reply/{instance_id}`, or the prefix you set via [`RpcOptions`]). If
	/// the broker *rejects* that SUBSCRIBE — most often a broker ACL that forbids
	/// the `rpc/reply/*` namespace — there is no direct error here; instead **every**
	/// call subsequently times out. The only signal is the connection-level
	/// `SubAckObserved` `warn!`. So if all RPC calls start timing out at once,
	/// check the broker ACLs on the reply topic (and that log line) before
	/// suspecting the responder. Addressable per-subscription ack correlation,
	/// which would surface this rejection directly, is roadmap "Track B".
	pub async fn rpc(&self) -> Result<MqttRpcCaller<F>, MqttClientError> {
		self.rpc_with(RpcOptions::default()).await
	}

	/// Set up this client as an RPC requester with custom [`RpcOptions`]
	/// (response-topic prefix, default timeout, response-channel sizing).
	pub async fn rpc_with(
		&self,
		options: RpcOptions,
	) -> Result<MqttRpcCaller<F>, MqttClientError> {
		MqttRpcCaller::new(self.clone(), options).await
	}
}

// Separate impl block for serializer transformation methods
// These don't require F to have Default/Send/Sync bounds
impl<F> MqttClient<F> {
	/// Clone client with a different serializer type.
	///
	/// This creates a new client instance that shares the same underlying
	/// MQTT connection and subscription manager, but uses a different
	/// serializer for message encoding/decoding.
	///
	/// This is a lightweight operation - the underlying MQTT connection
	/// (`AsyncClient`) and subscription manager are reference-counted and
	/// shared between instances.
	///
	/// # Type Parameters
	///
	/// * `S` - The new serializer type, must implement `Default`
	///
	/// # Example
	///
	/// ```rust,no_run
	/// use mqtt_typed_client_core::{MqttClient, BincodeSerializer, JsonSerializer};
	/// use serde::{Deserialize, Serialize};
	/// use bincode::{Encode, Decode};
	///
	/// #[derive(Serialize, Deserialize, Encode, Decode)]
	/// struct LegacyData { value: f64 }
	///
	/// #[derive(Serialize, Deserialize, Encode, Decode)]
	/// struct ModernData { value: f64 }
	///
	/// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
	/// // Connect with default Bincode serializer
	/// let (client, connection) = MqttClient::<BincodeSerializer>::connect("mqtt://localhost?client_id=doc_client").await?;
	///
	/// // Use JSON serializer for legacy topics
	/// let json_client = client.clone_with_serializer::<JsonSerializer>();
	/// let legacy_sub = json_client.subscribe::<LegacyData>("legacy/sensors/+").await?;
	///
	/// // Original client with Bincode still usable
	/// let modern_sub = client.subscribe::<ModernData>("v2/sensors/+").await?;
	/// # Ok(())
	/// # }
	/// ```
	pub fn clone_with_serializer<S>(&self) -> MqttClient<S>
	where S: Default + Clone + Send + Sync + 'static {
		self.clone_with_custom_serializer(S::default())
	}

	/// Clone client with a custom-configured serializer instance.
	///
	/// Use this method when you need non-default serializer configuration,
	/// such as custom encoding settings for Bincode or other serializers
	/// that support configuration.
	///
	/// This is a lightweight operation - the underlying MQTT connection
	/// and subscription manager are shared between instances.
	///
	/// # Arguments
	///
	/// * `serializer` - A configured serializer instance
	///
	/// # Example
	///
	/// ```rust,no_run
	/// use mqtt_typed_client_core::{MqttClient, BincodeSerializer};
	/// use serde::{Deserialize, Serialize};
	/// use bincode::{Encode, Decode};
	///
	/// #[derive(Serialize, Deserialize, Encode, Decode)]
	/// struct Data { value: f64 }
	///
	/// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
	/// let (client, connection) = MqttClient::<BincodeSerializer>::connect("mqtt://localhost?client_id=doc_client").await?;
	///
	/// // Create custom Bincode configuration
	/// let custom_config = bincode::config::standard()
	///     .with_little_endian();
	/// let custom_bincode = BincodeSerializer::with_config(custom_config);
	///
	/// // Use custom-configured serializer
	/// let custom_client = client.clone_with_custom_serializer(custom_bincode);
	/// let publisher = custom_client.get_publisher::<Data>("topic/with/custom/encoding")?;
	/// # Ok(())
	/// # }
	/// ```
	pub fn clone_with_custom_serializer<S>(
		&self,
		serializer: S,
	) -> MqttClient<S>
	where
		S: Clone + Send + Sync + 'static,
	{
		MqttClient {
			client: self.client.clone(),
			subscription_manager_handler: self
				.subscription_manager_handler
				.clone(),
			serializer,
			// Serializer-swapped client shares the same connection, so it shares
			// the same connection-state channel.
			state_rx: self.state_rx.clone(),
		}
	}

	/// Watch the connection lifecycle.
	///
	/// Returns an independent [`watch::Receiver`] pre-seeded with the current
	/// [`ConnectionState`]; all clones observe the same channel. `Disconnected`
	/// is **terminal** — once observed, `changed()` never fires again, so prefer
	/// a `loop { rx.changed().await?; if matches!(*rx.borrow(),
	/// ConnectionState::Disconnected { .. }) { break } }` shape over spinning on
	/// `changed()`.
	pub fn connection_state(&self) -> watch::Receiver<ConnectionState> {
		self.state_rx.clone()
	}

	/// Whether the negotiated protocol is MQTT 5.
	///
	/// Used by v5-only features (typed RPC) to fail fast at setup with
	/// [`CapabilityError::RequiresV5`](crate::CapabilityError) instead of
	/// erroring obscurely on the first v5 property later.
	pub(crate) fn is_v5(&self) -> bool {
		self.client.is_v5()
	}

	/// The raw subscription-manager handle backing typed subscriptions.
	///
	/// The RPC caller/responder consume the `Subscriber<Bytes>` layer directly
	/// (type-erased registry; the typed path's empty-payload skip must not
	/// apply), so they need this handle that `subscribe_with_config` uses.
	pub(crate) fn subscription_handler(
		&self,
	) -> &SubscriptionManagerHandler<Bytes> {
		&self.subscription_manager_handler
	}

	/// This client's serializer instance.
	///
	/// The RPC caller re-exposes this publicly so the macro-generated `call`
	/// body can decode a reply with the client's default `F` (generated code
	/// runs in the user crate and cannot reach the private field). Topics that
	/// override the serializer decode via `S::default()` instead.
	pub(crate) fn serializer(&self) -> &F {
		&self.serializer
	}
}

fn validate_mqtt_topic(topic_str: &str) -> Result<(), TopicError> {
	//let topic_str = topic.as_ref();
	if topic_str.is_empty() || topic_str.len() > 65535 {
		return Err(crate::topic::TopicRouterError::invalid_routing_topic(
			topic_str,
			"Topic is empty or too long",
		)
		.into());
	}
	if topic_str.chars().any(|c| matches!(c, '\0' | '#' | '+')) {
		return Err(crate::topic::TopicRouterError::invalid_routing_topic(
			topic_str,
			"Topic contains illegal characters ('#', '+', or null byte)",
		)
		.into());
	}
	Ok(())
}
