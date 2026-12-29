//! The RPC requester: correlation registry, reply-dispatch task, and the
//! [`MqttRpcCaller`] handle returned by [`MqttClient::rpc`].
//!
//! # Ownership (why the registry is its own `Arc`)
//!
//! The reply-dispatch task must reach the registry, but it must NOT keep the
//! caller alive — otherwise it would pin `CallerInner`, whose `Drop` is the
//! only thing that `abort()`s the task, and the subscription/task/`Subscriber`
//! would leak forever. So the registry is a standalone `Arc<Mutex<..>>` held by
//! three parties, and the dispatch task holds ONLY that Arc:
//!
//! ```text
//! MqttRpcCaller<F> = Arc<CallerInner<F>>            (Clone = clone the Arc)
//! CallerInner<F>   { client, response_topic, registry, next_token,
//!                    default_timeout, dispatch: JoinHandle (aborted in Drop) }
//! dispatch task    holds: registry (Arc) ONLY  +  Subscriber<Bytes>
//! PendingReply<F>  holds: Arc<CallerInner<F>> (keeps inner alive while a call
//!                         is in flight; reaches the registry through it)
//!                         + token + Receiver
//! ```
//!
//! Because every in-flight [`PendingReply`] pins `CallerInner`, the task is
//! aborted only once the registry is empty — so aborting without draining loses
//! no waiter. Connection shutdown is the other exit: the dispatch loop sees the
//! stream close, drops every pending sender, and each caller observes
//! [`RequestError::CallerClosed`].

use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tracing::{debug, warn};

use crate::client::async_client::MqttClient;
use crate::client::error::MqttClientError;
use crate::client::publish_options::PublishOptions;
use crate::client::publisher::MqttPublisher;
use crate::client::rpc::error::RequestError;
use crate::client::rpc::options::RpcOptions;
use crate::message_meta::MessageMeta;
use crate::message_serializer::MessageSerializer;
use crate::routing::subscriber::{ReceiveEvent, Subscriber};
use crate::routing::subscription_manager::{MessageType, SubscriptionConfig};
use crate::topic::TopicPatternPath;

/// The raw reply payload the dispatch task hands to the awaiting caller.
/// Type-erased (`Arc<Bytes>`): the concrete response type is decoded on the
/// caller's own task, so one registry serves every endpoint on the client.
type Registry = Arc<Mutex<HashMap<u64, oneshot::Sender<Arc<Bytes>>>>>;

/// Process-wide counter, mixed into each caller's instance id so two callers in
/// one process never collide even if the entropy source repeats.
static CALLER_SEQUENCE: AtomicU64 = AtomicU64::new(0);

struct CallerInner<F> {
	client: MqttClient<F>,
	response_topic: String,
	registry: Registry,
	next_token: AtomicU64,
	default_timeout: Duration,
	dispatch: JoinHandle<()>,
}

impl<F> Drop for CallerInner<F> {
	fn drop(&mut self) {
		// No pending call can exist here (each PendingReply pins this Arc), so
		// there is nothing to drain — just stop the dispatch task, which drops
		// its Subscriber and best-effort UNSUBSCRIBEs.
		self.dispatch.abort();
	}
}

/// A client set up as an RPC requester: it owns a unique response-topic
/// subscription and the in-flight-request registry.
///
/// Created with [`MqttClient::rpc`] / [`MqttClient::rpc_with`]. `Clone` is cheap
/// (an `Arc` bump) and every clone shares one response topic, one registry, and
/// one dispatch task — clone the handle to share it across tasks; calling
/// `client.rpc()` again instead would open a second subscription and task.
pub struct MqttRpcCaller<F> {
	inner: Arc<CallerInner<F>>,
}

impl<F> Clone for MqttRpcCaller<F> {
	fn clone(&self) -> Self {
		Self {
			inner: Arc::clone(&self.inner),
		}
	}
}

impl<F> MqttRpcCaller<F> {
	/// Set up the caller: v5 check, validate the prefix, subscribe to the unique
	/// response topic, and spawn the reply-dispatch task.
	pub(crate) async fn new(
		client: MqttClient<F>,
		options: RpcOptions,
	) -> Result<Self, MqttClientError> {
		// Typed RPC rides the v5 publish properties (response topic +
		// correlation data), so that is the axis to consult.
		client
			.capabilities()
			.publish_properties
			.check("typed RPC (request/response)")?;
		validate_response_topic_prefix(&options.response_topic_prefix)?;

		let response_topic = format!(
			"{}/{}",
			options.response_topic_prefix,
			generate_instance_id()
		);
		let topic_pattern = TopicPatternPath::try_from(response_topic.clone())
			.map_err(MqttClientError::from)?;

		let config = SubscriptionConfig {
			qos: options.response_qos,
			channel_capacity: options.response_channel_capacity,
			..SubscriptionConfig::default()
		};
		// A successful SUBACK must precede the first request. The backend
		// can schedule queued publishes ahead of control packets.
		let subscriber = client
			.subscription_handler()
			.create_subscription(topic_pattern, config)
			.await?;

		let registry: Registry = Arc::new(Mutex::new(HashMap::new()));
		let dispatch =
			tokio::spawn(dispatch_loop(subscriber, Arc::clone(&registry)));

		Ok(Self {
			inner: Arc::new(CallerInner {
				client,
				response_topic,
				registry,
				next_token: AtomicU64::new(0),
				default_timeout: options.default_timeout,
				dispatch,
			}),
		})
	}

	/// Register a fresh in-flight call, returning a guard that carries its
	/// correlation token and awaits the matching reply. Used by the generated
	/// `call` body; the guard removes its registry entry on drop (completed,
	/// timed out, or cancelled), so the map cannot leak.
	pub fn register(&self) -> PendingReply<F> {
		let started = Instant::now();
		let token = self.inner.next_token.fetch_add(1, Ordering::Relaxed);
		let (sender, receiver) = oneshot::channel();
		self.inner
			.registry
			.lock()
			.expect("RPC registry mutex poisoned")
			.insert(token, sender);
		PendingReply {
			started,
			inner: Arc::clone(&self.inner),
			token,
			receiver: Some(receiver),
		}
	}

	/// This caller's unique response topic (goes into each request's
	/// `response_topic` property).
	pub fn response_topic(&self) -> &str {
		&self.inner.response_topic
	}

	/// The underlying client, used by the generated body to publish the request.
	pub fn client(&self) -> &MqttClient<F> {
		&self.inner.client
	}

	/// Default per-call deadline for this caller.
	pub fn default_timeout(&self) -> Duration {
		self.inner.default_timeout
	}

	/// The client's serializer, so the generated `call` body can decode a reply
	/// on a default-serializer topic (topics that override the serializer decode
	/// via `S::default()` instead).
	pub fn serializer(&self) -> &F {
		self.inner.client.serializer()
	}
}

/// An in-flight RPC call: its correlation token plus the channel that resolves
/// when the reply arrives. Dropping it (on completion, timeout, or
/// cancellation) removes its registry entry.
pub struct PendingReply<F> {
	started: Instant,
	inner: Arc<CallerInner<F>>,
	token: u64,
	// `Option` so `await_reply` can move the receiver out of a type that has a
	// `Drop` impl (fields of a `Drop` type cannot be moved directly).
	receiver: Option<oneshot::Receiver<Arc<Bytes>>>,
}

impl<F> PendingReply<F> {
	/// The 8-byte big-endian correlation token to put in the request's
	/// `correlation_data`.
	pub fn token_bytes(&self) -> [u8; 8] {
		self.token.to_be_bytes()
	}

	/// Run the generated request under a single deadline from registration.
	/// Dropping the future also drops this guard and removes the token.
	#[doc(hidden)]
	pub async fn publish_and_wait<T, S: MessageSerializer<T>>(
		self,
		timeout: Duration,
		publisher: &MqttPublisher<T, S>,
		data: &T,
		options: PublishOptions,
	) -> Result<Arc<Bytes>, RequestError<Infallible>> {
		let deadline = self.started.checked_add(timeout);
		let publish = publisher.prepare_publish(data, options, deadline)?;
		let expired = || RequestError::Timeout { elapsed: timeout };
		let Some(deadline) = deadline else {
			// A timeout beyond the representable clock range cannot expire.
			let _receipt = publish.await?;
			return self.receive().await;
		};
		if Instant::now() >= deadline {
			return Err(expired());
		}
		tokio::select! {
			biased;
			_ = tokio::time::sleep_until(deadline) => Err(expired()),
			reply = async {
				let result = publish.await;
				// The event loop drops an expired request, which can wake
				// us before the timer driver has observed the deadline.
				if Instant::now() >= deadline {
					return Err(expired());
				}
				let _receipt = result?;
				self.receive().await
			} => reply,
		}
	}

	/// Await the reply up to `timeout`. The error's decode slot is
	/// [`Infallible`] — decoding happens in the caller after this resolves;
	/// widen it with [`RequestError::widen`].
	pub async fn await_reply(
		self,
		timeout: Duration,
	) -> Result<Arc<Bytes>, RequestError<Infallible>> {
		tokio::time::timeout(timeout, self.receive())
			.await
			.map_err(|_| RequestError::Timeout { elapsed: timeout })?
	}

	async fn receive(mut self) -> Result<Arc<Bytes>, RequestError<Infallible>> {
		self.receiver
			.take()
			.expect("reply awaited once")
			.await
			.map_err(|_| RequestError::CallerClosed)
	}
}

impl<F> Drop for PendingReply<F> {
	fn drop(&mut self) {
		// Tolerate a poisoned mutex here: panicking inside Drop during an unwind
		// would abort the process, and the entry is stale regardless.
		if let Ok(mut registry) = self.inner.registry.lock() {
			registry.remove(&self.token);
		}
	}
}

/// The reply-dispatch task: route each reply's correlation token back to its
/// waiting caller. Holds only the registry `Arc` (never the caller), so the
/// caller can drop and abort it.
async fn dispatch_loop(mut subscriber: Subscriber<Bytes>, registry: Registry) {
	loop {
		match subscriber.recv().await {
			| Some(ReceiveEvent::Message(message)) => {
				let (_topic, meta, payload): MessageType<Bytes> = message;
				let Some(token) = correlation_token(&meta) else {
					debug!(
						"RPC reply without a valid correlation token; dropping"
					);
					continue;
				};
				let sender = registry
					.lock()
					.expect("RPC registry mutex poisoned")
					.remove(&token);
				match sender {
					// Send failure == caller already timed out / was dropped.
					| Some(sender) => {
						let _ = sender.send(payload);
					}
					| None => debug!(
						token,
						"RPC reply with unknown token (late reply?); dropping"
					),
				}
			}
			| Some(ReceiveEvent::Lagged { missed }) => warn!(
				missed,
				"RPC response subscription lagged; those replies are lost and \
				 their callers will time out"
			),
			// Reserved (Track B): if a future backend ever reports the response
			// subscription lost, every pending call would silently time out —
			// surface it. `SubscriptionGranted` and the unreachable
			// `DecodeFailed(Infallible)` are benign.
			| Some(ReceiveEvent::SubscriptionLost(loss)) => warn!(
				?loss,
				"RPC response subscription lost; in-flight and future calls \
				 on this caller will time out"
			),
			| Some(_) => {}
			| None => {
				// Stream closed (connection shutdown). Dropping every pending
				// sender wakes its caller with RecvError -> CallerClosed.
				registry
					.lock()
					.expect("RPC registry mutex poisoned")
					.clear();
				debug!("RPC dispatch loop closed; pending calls drained");
				return;
			}
		}
	}
}

/// Parse the 8-byte big-endian correlation token from a reply's v5 metadata.
fn correlation_token(meta: &MessageMeta) -> Option<u64> {
	let correlation_data = meta.v5.as_ref()?.correlation_data.as_ref()?;
	let bytes: [u8; 8] = correlation_data.as_slice().try_into().ok()?;
	Some(u64::from_be_bytes(bytes))
}

/// 64-bit entropy (hashing a fresh `RandomState`) mixed with the process id and
/// a process-wide counter, hex-encoded. No `uuid`/`rand` dependency; hex avoids
/// the topic metacharacters `/ + # { }`. The process id closes the tiny
/// cross-process collision window the per-process counter alone leaves open.
fn generate_instance_id() -> String {
	use std::hash::{BuildHasher, Hasher};

	let entropy = std::collections::hash_map::RandomState::new()
		.build_hasher()
		.finish();
	let pid = std::process::id();
	let sequence = CALLER_SEQUENCE.fetch_add(1, Ordering::Relaxed);
	format!("{entropy:016x}{pid:x}{sequence:x}")
}

/// Reject a response-topic prefix that would become a wildcard/invalid
/// subscription — otherwise the SUBSCRIBE succeeds but every responder's publish
/// to it is rejected, and every call times out with no direct diagnostic.
fn validate_response_topic_prefix(prefix: &str) -> Result<(), MqttClientError> {
	let invalid = prefix.is_empty()
		|| prefix.starts_with('$')
		|| prefix.contains(['+', '#', '{', '}']);
	if invalid {
		return Err(MqttClientError::ConfigurationValue(format!(
			"invalid RPC response_topic_prefix {prefix:?}: must be non-empty, \
			 not `$`-prefixed, and free of `+` `#` `{{` `}}`"
		)));
	}
	Ok(())
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn prefix_validation_accepts_concrete_prefixes() {
		assert!(validate_response_topic_prefix("rpc/reply").is_ok());
		assert!(validate_response_topic_prefix("app/x/replies").is_ok());
	}

	#[test]
	fn prefix_validation_rejects_wildcards_and_reserved() {
		for bad in ["", "$sys/x", "a/+/b", "a/#", "dev/{id}", "a/}"] {
			assert!(
				validate_response_topic_prefix(bad).is_err(),
				"expected {bad:?} to be rejected"
			);
		}
	}

	#[test]
	fn instance_ids_are_unique_and_topic_safe() {
		let a = generate_instance_id();
		let b = generate_instance_id();
		assert_ne!(a, b, "sequential ids must differ");
		for id in [&a, &b] {
			assert!(!id.is_empty());
			assert!(
				!id.contains(['/', '+', '#', '{', '}', '$']),
				"instance id {id:?} must be topic-safe"
			);
		}
	}

	#[test]
	fn correlation_token_round_trips_8_be_bytes() {
		let token: u64 = 0x0102_0304_0506_0708;
		let bytes = token.to_be_bytes();
		let parsed: [u8; 8] =
			bytes.as_slice().try_into().expect("exactly 8 bytes");
		assert_eq!(u64::from_be_bytes(parsed), token);
	}
}
