//! The RPC responder: a typed subscriber over the request topic whose events
//! carry a reply-capable [`RpcRequest`].
//!
//! Unlike [`MqttSubscriber`](crate::MqttSubscriber), the responder sits on the
//! RAW [`Subscriber<Bytes>`] layer, for two reasons (design §6):
//!
//! 1. It applies its OWN skip — a publish to the request topic that lacks
//!    `response_topic`/`correlation_data` (a non-RPC publisher wandered in) is
//!    dropped with a `warn!`, a policy that cannot be expressed above
//!    `MqttSubscriber`.
//! 2. `MqttSubscriber` skips empty payloads, but a fieldless request type
//!    (`struct Reboot { id: String }` with no `payload`) encodes to zero bytes —
//!    skipping it would make every such call time out forever. The responder
//!    decodes empty payloads normally.

use std::future::Future;
use std::marker::PhantomData;
use std::ops::Deref;
use std::sync::Arc;

use bytes::Bytes;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tracing::{debug, warn};

use crate::client::async_client::MqttClient;
use crate::client::error::MqttClientError;
use crate::client::publish_options::PublishOptions;
use crate::client::receipt::PublishReceipt;
use crate::client::rpc::options::ServeOptions;
use crate::client::share_group::ShareGroup;
use crate::message_serializer::MessageSerializer;
use crate::routing::subscriber::{ReceiveEvent, Subscriber};
use crate::routing::subscription_manager::SubscriptionConfig;
use crate::structured::{FromMqttMessage, MessageConversionError};
use crate::topic::TopicPatternPath;

/// Event yielded by [`MqttRpcResponder::receive`]: a reply-capable
/// [`RpcRequest`] on success, reusing the shipped [`ReceiveEvent`] vocabulary so
/// `DecodeFailed` / `Lagged` flow through unchanged.
pub type RpcEvent<MessageT, PayloadT, ReplyT, F> = ReceiveEvent<
	RpcRequest<MessageT, ReplyT, F>,
	MessageConversionError<
		<F as MessageSerializer<PayloadT>>::DeserializeError,
	>,
>;

/// A typed RPC responder: subscribes to the request topic and yields
/// reply-capable requests.
///
/// Created via the macro-generated `Foo::responder(client)` /
/// `client.foo().responder()`. **v5-only**: construction fails fast with
/// [`CapabilityError::RequiresV5`](crate::errors::CapabilityError) on a v4 connection.
pub struct MqttRpcResponder<MessageT, PayloadT, ReplyT, F> {
	subscriber: Subscriber<Bytes>,
	serializer: F,
	client: MqttClient<F>,
	_phantom: PhantomData<(MessageT, PayloadT, ReplyT)>,
}

impl<MessageT, PayloadT, ReplyT, F>
	MqttRpcResponder<MessageT, PayloadT, ReplyT, F>
where
	F: Clone,
{
	/// Subscribe to the request topic (its `MQTT_PATTERN`, wildcards for unbound
	/// params) and build the responder. The low-level constructor behind the
	/// generated `Foo::responder(client)` / `client.foo().responder()`.
	///
	/// The `serializer` is cloned from the client, so a `serializer = S` topic
	/// passes a client whose `F` is already `S` (via `clone_with_serializer`),
	/// and request decode + reply encode both use `S`.
	pub async fn new(
		client: MqttClient<F>,
		topic: impl TryInto<TopicPatternPath, Error: Into<MqttClientError>>,
	) -> Result<Self, MqttClientError> {
		Self::new_with_config(client, topic, SubscriptionConfig::default())
			.await
	}

	/// Subscribe to the request topic as a member of a shared-subscription group
	/// (`$share/<group>/…`): the broker load-balances requests across every
	/// responder that joined the group, so N processes each `serve_shared(group)`
	/// form one horizontally-scaled RPC service.
	///
	/// The low-level constructor behind the generated
	/// `Foo::responder_shared(client, group)` / `client.foo().responder_shared`.
	/// **One responder per client + request topic:** the actor-layer guards
	/// reject a divergent second flavor of the same filter on one connection
	/// ([`ShareGroupConflict`](crate::errors::SubscriptionError)), but two
	/// same-group responders on ONE connection are *not* rejected and would
	/// double every request — scale across separate connections/processes.
	pub async fn new_shared(
		client: MqttClient<F>,
		topic: impl TryInto<TopicPatternPath, Error: Into<MqttClientError>>,
		group: impl TryInto<ShareGroup, Error: Into<MqttClientError>>,
	) -> Result<Self, MqttClientError> {
		let mut config = SubscriptionConfig::default();
		config.subscribe_options.share_group =
			Some(group.try_into().map_err(Into::into)?);
		Self::new_with_config(client, topic, config).await
	}

	/// Shared body of [`new`](Self::new) / [`new_shared`](Self::new_shared): v5
	/// fail-fast, subscribe with the given config, build the responder.
	async fn new_with_config(
		client: MqttClient<F>,
		topic: impl TryInto<TopicPatternPath, Error: Into<MqttClientError>>,
		config: SubscriptionConfig,
	) -> Result<Self, MqttClientError> {
		// Typed RPC rides the v5 publish properties (response topic +
		// correlation data), so that is the axis to consult.
		client
			.capabilities()
			.publish_properties
			.check("typed RPC (request/response)")?;
		let topic_pattern = topic.try_into().map_err(Into::into)?;
		let subscriber = client
			.subscription_handler()
			.create_subscription(topic_pattern, config)
			.await?;
		let serializer = client.serializer().clone();
		Ok(Self {
			subscriber,
			serializer,
			client,
			_phantom: PhantomData,
		})
	}
}

impl<MessageT, PayloadT, ReplyT, F>
	MqttRpcResponder<MessageT, PayloadT, ReplyT, F>
where
	MessageT: FromMqttMessage<PayloadT, F::DeserializeError>,
	PayloadT: Send + Sync + 'static,
	F: MessageSerializer<PayloadT> + Clone,
{
	/// Receive the next request.
	///
	/// Returns `None` when the subscription is closed. A publish lacking
	/// `response_topic`/`correlation_data` is skipped with a `warn!`; a
	/// payload/topic-parameter decode failure becomes `DecodeFailed`; `Lagged`
	/// is forwarded. Empty payloads are decoded normally (fieldless requests).
	pub async fn receive(
		&mut self,
	) -> Option<RpcEvent<MessageT, PayloadT, ReplyT, F>> {
		loop {
			match self.subscriber.recv().await? {
				| ReceiveEvent::Message((topic, meta, bytes)) => {
					let Some((response_topic, correlation_data)) =
						reply_address(&meta)
					else {
						warn!(
							topic = %topic.topic_path(),
							"RPC request without response_topic/correlation_data; \
							 skipping (non-RPC publisher?)"
						);
						continue;
					};

					// Decode WITHOUT the empty-payload skip: a fieldless request
					// encodes to zero bytes and must still be delivered.
					let payload = match self.serializer.deserialize(&bytes) {
						| Ok(payload) => payload,
						| Err(error) => {
							return Some(ReceiveEvent::DecodeFailed(
								MessageConversionError::PayloadDeserializationError(
									error,
								),
							));
						}
					};

					return Some(
						match MessageT::from_mqtt_message(topic, meta, payload)
						{
							| Ok(message) => {
								ReceiveEvent::Message(RpcRequest {
									message,
									reply: ReplyAddress {
										client: self.client.clone(),
										response_topic,
										correlation_data,
									},
									_reply: PhantomData,
								})
							}
							| Err(error) => ReceiveEvent::DecodeFailed(error),
						},
					);
				}
				// The low-level subscriber's error slot is `Infallible`.
				| ReceiveEvent::DecodeFailed(never) => match never {},
				| ReceiveEvent::Lagged { missed } => {
					return Some(ReceiveEvent::Lagged { missed });
				}
				// Reserved (Track B): never produced in 0.4; forwarded unchanged.
				| ReceiveEvent::SubscriptionGranted(grant) => {
					return Some(ReceiveEvent::SubscriptionGranted(grant));
				}
				| ReceiveEvent::SubscriptionLost(loss) => {
					return Some(ReceiveEvent::SubscriptionLost(loss));
				}
			}
		}
	}

	/// Cumulative dropped-message count for this responder's subscription.
	pub fn dropped_messages(&self) -> u64 {
		self.subscriber.dropped_messages()
	}
}

impl<MessageT, PayloadT, ReplyT, F>
	MqttRpcResponder<MessageT, PayloadT, ReplyT, F>
where
	// Fully-qualify: with two `MessageSerializer` bounds on `F` below, the
	// shorthand `F::DeserializeError` is E0221-ambiguous. This associated type
	// is exactly the one `receive()` expects.
	MessageT: FromMqttMessage<
			PayloadT,
			<F as MessageSerializer<PayloadT>>::DeserializeError,
		> + Send
		+ 'static,
	PayloadT: Send + Sync + 'static,
	ReplyT: Send + Sync + 'static,
	F: Default
		+ Clone
		+ Send
		+ Sync
		+ 'static
		+ MessageSerializer<PayloadT>
		+ MessageSerializer<ReplyT>,
{
	/// Drive the responder as a push-model service: loop over incoming requests,
	/// run `handler` on each, and publish its reply automatically. Consumes the
	/// responder (a responder is either pull-driven via [`receive`](Self::receive)
	/// or serve-driven, never both) and runs until the subscription closes,
	/// returning `Ok(())`.
	///
	/// The handler is a pure async function `MessageT -> ReplyT`: it receives the
	/// decoded topic struct (params + payload) and returns the reply. Domain
	/// errors are modeled by declaring `response = Result<T, E>` — the handler
	/// returns that `Result` as its value; there is no second error channel.
	///
	/// Requests are handled with bounded concurrency (default 32); see
	/// [`serve_with`](Self::serve_with) to tune it. Each handler runs on its own
	/// task, so a panicking handler is contained (logged, its caller times out)
	/// and never kills the service. Dropping the returned future aborts
	/// in-flight handlers.
	pub async fn serve<H, Fut>(self, handler: H) -> Result<(), MqttClientError>
	where
		H: Fn(MessageT) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = ReplyT> + Send + 'static,
	{
		self.serve_with(handler, ServeOptions::default()).await
	}

	/// [`serve`](Self::serve) with explicit [`ServeOptions`] (concurrency limit,
	/// reply publish options).
	pub async fn serve_with<H, Fut>(
		self,
		handler: H,
		options: ServeOptions,
	) -> Result<(), MqttClientError>
	where
		H: Fn(MessageT) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = ReplyT> + Send + 'static,
	{
		let semaphore =
			Arc::new(Semaphore::new(options.concurrency_limit.get()));
		let handler = Arc::new(handler);
		let reply_options = options.reply_options;
		let handler_timeout = options.handler_timeout;
		let mut responder = self;
		let mut tasks: JoinSet<()> = JoinSet::new();

		loop {
			tokio::select! {
				// Reap finished/panicked tasks opportunistically each active
				// iteration: JoinSet does not self-reap, so awaiting only at close
				// would leak an entry per request and defer panic logging. (While
				// parked in receive() below this arm can't run, so reaping is not
				// literally every iteration — but a task frees its permit on
				// completion regardless, so accounting stays correct; unreaped
				// completed entries are bounded by the concurrency limit.)
				Some(joined) = tasks.join_next(), if !tasks.is_empty() => {
					if let Err(join_error) = joined {
						warn!(
							?join_error,
							"RPC serve handler panicked; request dropped, caller \
							 times out"
						);
					}
				}
				// Acquire a permit BEFORE receiving: at the limit this pends, so
				// the loop stops pulling and only reaps until a task frees a slot.
				permit = semaphore.clone().acquire_owned() => {
					let permit = permit.expect("serve semaphore never closed");
					match responder.receive().await {
						| None => break,
						| Some(ReceiveEvent::Message(request)) => {
							let (message, reply_address) = request.into_parts();
							let handler = handler.clone();
							let reply_options = reply_options.clone();
							tasks.spawn(async move {
								// Permit released on task end / panic (leak-safe).
								let _permit = permit;
								let reply = match handler_timeout {
									| Some(limit) => {
										match tokio::time::timeout(
											limit,
											handler(message),
										)
										.await
										{
											| Ok(reply) => reply,
											// Elapsed: drop the task, publish no
											// reply. Caller's RPC deadline fires.
											| Err(_elapsed) => {
												warn!(
													?limit,
													"RPC serve handler exceeded \
													 timeout; dropping, caller \
													 times out"
												);
												return;
											}
										}
									}
									| None => handler(message).await,
								};
								if let Err(error) = reply_address
									.respond_with(&reply, reply_options)
									.await
								{
									warn!(
										?error,
										"RPC serve reply publish failed; caller \
										 times out"
									);
								}
							});
						}
						| Some(ReceiveEvent::DecodeFailed(error)) => warn!(
							?error,
							"RPC serve request decode failed; dropping, caller \
							 times out"
						),
						| Some(ReceiveEvent::Lagged { missed }) => warn!(
							missed,
							"RPC serve lagged; those requests' callers time out"
						),
						| Some(ReceiveEvent::SubscriptionGranted(grant)) => {
							debug!(?grant, "RPC serve subscription granted")
						}
						| Some(ReceiveEvent::SubscriptionLost(loss)) => warn!(
							?loss,
							"RPC serve subscription lost; in-flight and future \
							 requests time out"
						),
					}
				}
			}
		}
		// Clean close (`None`) and cancel (future dropped) both drop `tasks` →
		// JoinSet aborts any in-flight handlers.
		Ok(())
	}
}

/// A received RPC request, carrying the decoded topic struct and a private
/// reply address. Derefs to the topic struct `MessageT` (its topic params and
/// payload), so `request.device_id` / `request.payload` read through.
pub struct RpcRequest<MessageT, ReplyT, F> {
	message: MessageT,
	reply: ReplyAddress<F>,
	_reply: PhantomData<ReplyT>,
}

impl<MessageT, ReplyT, F> Deref for RpcRequest<MessageT, ReplyT, F> {
	type Target = MessageT;

	fn deref(&self) -> &Self::Target {
		&self.message
	}
}

impl<MessageT, ReplyT, F> RpcRequest<MessageT, ReplyT, F> {
	/// Split the request into its decoded topic struct and its reply address.
	///
	/// The [`ReplyAddress`] retains the exactly-one-reply guarantee (its
	/// `respond`/`respond_with` consume it by move); `serve` uses this to hand a
	/// handler the plain message while keeping the reply capability internally.
	/// No bounds: destructuring the (`Drop`-free) request is always sound.
	pub fn into_parts(self) -> (MessageT, ReplyAddress<F>) {
		(self.message, self.reply)
	}
}

impl<MessageT, ReplyT, F> RpcRequest<MessageT, ReplyT, F>
where
	F: Default + Clone + Send + Sync + 'static + MessageSerializer<ReplyT>,
{
	/// Publish the reply to the requester's response topic, echoing its
	/// correlation token. Takes `self`: one reply per request, enforced by move.
	///
	/// A hostile or malformed peer `response_topic` is caught here —
	/// `get_publisher` applies the usual wildcard/empty-topic validation, so a
	/// bad address fails cleanly rather than mis-routing.
	pub async fn respond(
		self,
		reply: &ReplyT,
	) -> Result<PublishReceipt, MqttClientError> {
		let (_message, reply_address) = self.into_parts();
		reply_address.respond(reply).await
	}

	/// Publish the reply with custom [`PublishOptions`] (QoS, user properties).
	/// The correlation token is always echoed, overriding any correlation set on
	/// `options`.
	pub async fn respond_with(
		self,
		reply: &ReplyT,
		options: PublishOptions,
	) -> Result<PublishReceipt, MqttClientError> {
		let (_message, reply_address) = self.into_parts();
		reply_address.respond_with(reply, options).await
	}
}

/// The private reply address of an RPC request: the requester's response topic
/// and correlation token, plus the client to publish through.
///
/// Split off [`RpcRequest`] so `serve` can hand a handler the decoded message
/// (via [`RpcRequest::into_parts`]) while retaining the reply capability. Its
/// `respond`/`respond_with` take `self` by move — one reply per request.
pub struct ReplyAddress<F> {
	client: MqttClient<F>,
	response_topic: String,
	correlation_data: Vec<u8>,
}

impl<F> ReplyAddress<F> {
	/// Publish the reply to the requester's response topic, echoing its
	/// correlation token. Takes `self`: one reply per request, enforced by move.
	///
	/// A hostile or malformed peer `response_topic` is caught here —
	/// `get_publisher` applies the usual wildcard/empty-topic validation, so a
	/// bad address fails cleanly rather than mis-routing.
	pub async fn respond<ReplyT>(
		self,
		reply: &ReplyT,
	) -> Result<PublishReceipt, MqttClientError>
	where
		F: Default + Clone + Send + Sync + 'static + MessageSerializer<ReplyT>,
	{
		self.respond_with(reply, PublishOptions::default()).await
	}

	/// Publish the reply with custom [`PublishOptions`] (QoS, user properties).
	/// The correlation token is always echoed, overriding any correlation set on
	/// `options`.
	pub async fn respond_with<ReplyT>(
		self,
		reply: &ReplyT,
		mut options: PublishOptions,
	) -> Result<PublishReceipt, MqttClientError>
	where
		F: Default + Clone + Send + Sync + 'static + MessageSerializer<ReplyT>,
	{
		options.set_correlation_data(self.correlation_data);
		self.client
			.get_publisher::<ReplyT>(self.response_topic.as_str())?
			.publish_with(reply, options)
			.await
	}
}

/// Extract the reply address (response topic + correlation token) from a
/// request's v5 metadata, or `None` if either is absent.
fn reply_address(
	meta: &crate::message_meta::MessageMeta,
) -> Option<(String, Vec<u8>)> {
	let v5 = meta.v5.as_ref()?;
	let response_topic = v5.response_topic.clone()?;
	let correlation_data = v5.correlation_data.clone()?;
	Some((response_topic, correlation_data))
}
