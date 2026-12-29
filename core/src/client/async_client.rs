use std::time::Duration;

use arcstr::ArcStr;
use bytes::Bytes;
use tokio::sync::{oneshot, watch};
use tokio::time;
use tracing::{debug, error, info, warn};

use super::config::MqttClientConfig;
use super::error::MqttClientError;
use super::publisher::MqttPublisher;
use super::rpc::{MqttRpcCaller, RpcOptions};
use super::subscriber::MqttSubscriber;
use crate::backend::{
	Admission, BackendClient, BackendEvent, BackendEventLoop, Capabilities,
	DisconnectInitiator, Pending, PublishSender, RequestQueue,
};
use crate::client::error::ConnectionEstablishmentError;
use crate::connection::{MqttConnection, ShutdownRequest};
use crate::connection_state::{ConnectionState, DisconnectReason, transition};
use crate::message_serializer::MessageSerializer;
use crate::routing::subscription_manager::{Cleanup, SubscriptionConfig};
use crate::routing::{SubscriptionManagerActor, SubscriptionManagerHandler};
use crate::topic::{TopicError, TopicPatternPath};

/// Type-safe MQTT client with automatic subscription management.
///
/// Provides typed publishers and subscribers with automatic serialization.
/// Connection lifecycle is managed separately via `MqttConnection`.
#[derive(Clone, Debug)]
pub struct MqttClient<F> {
	publishes: PublishSender,
	/// Available operations for the requested protocol and session policy.
	capabilities: Capabilities,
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

/// Shutdown before CONNACK still needs the broker's session flag. Once
/// draining starts the actor relinquishes its filters and cannot reconnect.
enum Requests {
	Open(Box<RequestQueue>),
	WaitingForSession(ShutdownRequest, Pending),
	Draining,
}

impl<F> MqttClient<F>
where
	F: Default + Clone + Send + Sync + 'static,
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
		// `event_loop_capacity` is deliberately not guarded: it feeds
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
		let (client, new_event_loop) = BackendClient::connect(
			&config.connection,
			config.settings.event_loop_capacity,
		)?;
		let capabilities = Capabilities::for_connection(&config.connection);

		let timeout_millis = config.settings.connection_timeout_millis;
		let connection_timeout = Duration::from_millis(timeout_millis);
		let established = tokio::time::timeout(
			connection_timeout,
			Self::establish_connection(new_event_loop),
		)
		.await
		.map_err(|_| ConnectionEstablishmentError::Timeout { timeout_millis })?
		.map_err(MqttClientError::ConnectionEstablishment)?;

		// Seed the connection-state channel from the bootstrap CONNACK. `connect`
		// only returns after a successful CONNACK, so `Connected` is always the
		// correct initial state.
		let (state_tx, state_rx) = watch::channel(ConnectionState::Connected {
			session_present: established.session_present,
		});

		let (publishes, subscriptions, queue) = RequestQueue::new(
			client.clone(),
			config.settings.event_loop_capacity,
		);
		let (controller, handler) = SubscriptionManagerActor::spawn(
			subscriptions,
			topic_path_cache_capacity,
			config.settings.command_channel_capacity,
			config.settings.unsubscribe_channel_capacity,
			config.subscription_timeout,
			state_rx.clone(),
		);

		let (shutdown_tx, shutdown_rx) = oneshot::channel();
		let (abort_tx, abort_rx) = oneshot::channel();
		let handler_clone = handler.clone();
		let event_loop_handle = tokio::spawn(async move {
			let mut run = std::pin::pin!(Self::run(
				established,
				handler_clone,
				state_tx.clone(),
				config.subscription_timeout,
				queue,
				shutdown_rx,
			));
			tokio::select! {
				biased;
				reason = abort_rx => {
					let reason = reason.unwrap_or(DisconnectReason::Aborted);
					transition(&state_tx, ConnectionState::Disconnected {
						reason: reason.clone(),
					});
					reason
				}
				reason = &mut run => reason,
			}
		});
		let fresh_client = Self {
			publishes,
			capabilities,
			subscription_manager_handler: handler,
			serializer: F::default(),
			state_rx,
		};
		let connection = MqttConnection::new(
			client,
			controller,
			event_loop_handle,
			shutdown_tx,
			abort_tx,
		);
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
				// normalized `Disconnected` (see the backend's `poll`); fail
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
				// protocol-typed connection error; the `From<BackendPollError>`
				// impl recovers the CONNACK reason code (v4/v5) instead of
				// losing it.
				| Err(poll_err) => {
					debug!(error = %poll_err, "MQTT connection error during bootstrap phase");
					return Err(poll_err.into());
				}
			}
		}
	}

	/// Main event loop that processes MQTT messages and handles graceful shutdown
	/// The loop terminates naturally when receiving a Disconnect packet (Incoming or Outgoing)
	async fn run(
		established: Established,
		subscription_manager: SubscriptionManagerHandler<Bytes>,
		state_tx: watch::Sender<ConnectionState>,
		subscription_timeout: Duration,
		queue: RequestQueue,
		mut shutdown: oneshot::Receiver<ShutdownRequest>,
	) -> DisconnectReason {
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

		// A persistent session may resume mid-restoration. Keep its tracked
		// notices across transport errors, but only release publishers after
		// both a new CONNACK and all outstanding SUBACKs.
		let mut restoring = None;
		let mut deadline = None;
		let mut event_loop = established.event_loop;
		let mut session = Some(established.session_present);
		let mut requests = Requests::Open(Box::new(queue));
		let mut backoff = None;
		let mut epoch = 0;
		let reason = 'events: loop {
			let delay = backoff.take();
			let mut poll = std::pin::pin!(async {
				if let Some(delay) = delay {
					time::sleep(delay).await;
				}
				event_loop.poll().await
			});
			// Never cancel a backend poll to process shutdown or a SUBACK.
			let event = loop {
				let admission = if restoring.is_some() {
					Admission::Restoring(epoch)
				} else {
					Admission::Ready
				};
				tokio::select! {
					biased;
					Ok(reply) = &mut shutdown,
						if matches!(requests, Requests::Open(_)) => {
						restoring = None;
						deadline = None;
						if let Requests::Open(queue) = requests {
							let pending = queue.finish();
							requests = if session.is_some() {
								let cleanup = Cleanup::Unsubscribe;
								let _ = reply.send((pending, cleanup));
								Requests::Draining
							} else {
								Requests::WaitingForSession(reply, pending)
							};
						}
					}
					_ = wait_if_present(&mut deadline) => {
						break 'events DisconnectReason::ResubscribeFailed;
					}
					result = wait_if_present(&mut restoring), if session.is_some() => {
						if let Err(err) = result {
							error!(?err, "Failed to restore subscriptions");
							break 'events DisconnectReason::ResubscribeFailed;
						}
						restoring = None;
						deadline = None;
						transition(&state_tx, ConnectionState::Connected {
							session_present: session.expect("received CONNACK"),
						});
					}
					event = async {
						match &mut requests {
							Requests::Open(queue) if session.is_some() => {
								queue.drive(poll.as_mut(), admission).await
							}
							_ => poll.as_mut().await,
						}
					} => break event,
				}
			};
			match event {
				| Ok(BackendEvent::Connected { session_present }) => {
					reconnect_attempt = 0;
					session = Some(session_present);
					if let Requests::WaitingForSession(reply, pending) =
						requests
					{
						let cleanup = if session_present {
							Cleanup::Unsubscribe
						} else {
							Cleanup::Local
						};
						let _ = reply.send((pending, cleanup));
						requests = Requests::Draining;
						continue;
					}
					if !session_present {
						epoch += 1;
						deadline.get_or_insert_with(|| {
							Box::pin(time::sleep(subscription_timeout))
						});
						restoring = Some(Box::pin(
							subscription_manager.resubscribe_all(epoch),
						));
					} else if restoring.is_none() {
						transition(
							&state_tx,
							ConnectionState::Connected { session_present },
						);
					}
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

					let dispatch = subscription_manager
						.dispatch_incoming_message(topic, meta, payload);
					tokio::select! {
						_ = wait_if_present(&mut deadline) => {
							break DisconnectReason::ResubscribeFailed;
						}
						result = dispatch => if let Err(err) = result {
							debug!(%err, "Subscription manager closed");
						}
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
					if !failures.is_empty() {
						warn!(
							?failures,
							"Broker rejected subscription filters"
						);
					}
				}
				| Err(err) if err.is_disconnect_timeout() => {
					break DisconnectReason::ShutdownTimeout;
				}
				| Err(err) if matches!(requests, Requests::Draining) => {
					// rumqttc-next clears the disconnect barrier on transport
					// loss. A replacement socket cannot complete that drain.
					warn!(%err, "Connection lost during graceful shutdown");
					break DisconnectReason::ShutdownInterrupted;
				}
				| Err(err) => {
					session = None;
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

					transition(
						&state_tx,
						ConnectionState::Reconnecting {
							attempt: reconnect_attempt,
						},
					);

					// Exponential backoff with jitter
					let delay = INITIAL_RETRY_DELAY
						* 2_u32.pow((error_count - 1).min(10));
					let delay = delay.min(MAX_RETRY_DELAY);

					warn!(delay = ?delay, error_count = error_count, "Retrying MQTT connection");
					backoff = Some(delay);
				}
			}
		};
		info!(?reason, "MQTT event loop terminated");
		transition(
			&state_tx,
			ConnectionState::Disconnected {
				reason: reason.clone(),
			},
		);
		// Close request channels before asking the actor to clean up. It
		// may itself be waiting for space in the control queue.
		drop(requests);
		drop(event_loop);
		subscription_manager.shutdown().await;
		reason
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
			self.publishes.clone(),
			self.capabilities.publish_properties,
			self.serializer.clone(),
			topic,
		))
	}

	/// Subscribe and wait for broker acceptance before returning.
	/// Subscribers sharing a filter share its acknowledgement.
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
		// Surface a typed capability error before queueing the subscription.
		self.capabilities
			.check_subscribe(&config.subscribe_options)?;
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
	/// [`CapabilityError::RequiresV5`](crate::errors::CapabilityError) on a v4 connection.
	/// `Clone` the returned handle to share it; calling `rpc()` again opens a
	/// second subscription and dispatch task.
	///
	/// Returns after the broker accepts the response subscription. A
	/// rejected SUBACK or subscription timeout fails setup directly.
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
	/// # #[cfg(all(feature = "wincode-serializer", feature = "json"))]
	/// # {
	/// use mqtt_typed_client_core::{MqttClient, WincodeSerializer, JsonSerializer};
	/// use serde::{Deserialize, Serialize};
	/// use wincode::{SchemaWrite, SchemaRead};
	///
	/// #[derive(Serialize, Deserialize)]
	/// struct LegacyData { value: f64 }
	///
	/// #[derive(SchemaWrite, SchemaRead)]
	/// struct ModernData { value: f64 }
	///
	/// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
	/// // Connect with default Wincode serializer
	/// let (client, connection) = MqttClient::<WincodeSerializer>::connect("mqtt://localhost?client_id=doc_client").await?;
	///
	/// // Use JSON serializer for legacy topics
	/// let json_client = client.clone_with_serializer::<JsonSerializer>();
	/// let legacy_sub = json_client.subscribe::<LegacyData>("legacy/sensors/+").await?;
	///
	/// // Original client with Wincode still usable
	/// let modern_sub = client.subscribe::<ModernData>("v2/sensors/+").await?;
	/// # Ok(())
	/// # }
	/// # }
	/// ```
	pub fn clone_with_serializer<S>(&self) -> MqttClient<S>
	where
		S: Default + Clone + Send + Sync + 'static,
	{
		self.clone_with_custom_serializer(S::default())
	}

	/// Clone client with a custom-configured serializer instance.
	///
	/// Use this method when you need non-default serializer configuration,
	/// such as custom encoding settings for Wincode or other serializers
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
	/// # #[cfg(feature = "wincode-serializer")]
	/// # {
	/// use mqtt_typed_client_core::{MqttClient, WincodeSerializer};
	/// use wincode::{SchemaRead, SchemaWrite};
	///
	/// #[derive(SchemaWrite, SchemaRead)]
	/// struct Data { value: f64 }
	///
	/// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
	/// let (client, connection) = MqttClient::<WincodeSerializer>::connect("mqtt://localhost?client_id=doc_client").await?;
	///
	/// // Create custom Wincode configuration
	/// let custom_config = wincode::config::DefaultConfig::default()
	///     .with_varint_encoding();
	/// let custom_wincode = WincodeSerializer::with_config(custom_config);
	///
	/// // Use custom-configured serializer
	/// let custom_client = client.clone_with_custom_serializer(custom_wincode);
	/// let publisher = custom_client.get_publisher::<Data>("topic/with/custom/encoding")?;
	/// # Ok(())
	/// # }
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
			publishes: self.publishes.clone(),
			// Same connection, so the same capabilities.
			capabilities: self.capabilities,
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

	/// What this connection can do. Used by feature setup paths to fail fast
	/// with a typed [`CapabilityError`](crate::errors::CapabilityError) naming the unmet
	/// precondition, instead of erroring obscurely on the first wire operation.
	pub(crate) fn capabilities(&self) -> Capabilities {
		self.capabilities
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

/// Disable a select branch while its timer or restoration is absent.
async fn wait_if_present<F: Future + Unpin>(
	future: &mut Option<F>,
) -> F::Output {
	match future {
		| Some(future) => future.await,
		| None => std::future::pending().await,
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
