#![allow(clippy::missing_docs_in_private_items)]
#![allow(missing_docs)]
use std::{
	borrow::Cow,
	collections::{HashMap, VecDeque},
	num::NonZeroUsize,
	sync::{
		Arc,
		atomic::{AtomicU64, Ordering},
	},
	time::Duration,
};

use arcstr::ArcStr;
use futures::StreamExt;
use futures::future::BoxFuture;
use futures::stream::FuturesUnordered;
use lru::LruCache;
use mqtt_topic_engine::QoS;
use tokio::{
	sync::{
		mpsc::{
			self as tokio_mpsc, Receiver, Sender, channel,
			error::{SendTimeoutError, TrySendError},
		},
		oneshot,
	},
	task::{JoinError, JoinHandle},
};
use tracing::{debug, error, info, warn};

use super::error::{SendError, SubscriptionError};
use super::subscriber::Subscriber;
use crate::backend::{ActiveClient, MqttBackend};
use crate::client::subscribe_options::SubscribeOptions;
use crate::message_meta::{MessageMeta, RawMeta};
use crate::topic::{
	SubscriptionId, TopicPatternPath, TopicRouter,
	topic_match::{TopicMatch, TopicPath},
};

pub type RawMessageType<T> = (String, RawMeta, T);
pub type MessageType<T> = (Arc<TopicMatch>, Arc<MessageMeta>, Arc<T>);

/// Default per-subscriber channel capacity (buffered messages before backpressure).
const DEFAULT_CHANNEL_CAPACITY: NonZeroUsize =
	NonZeroUsize::new(500).expect("500 is non-zero");
/// Default grace period a message may wait for a slow consumer before it is dropped.
const DEFAULT_SLOW_SEND_TIMEOUT: Duration = Duration::from_secs(2);
/// Default number of messages that may queue behind an in-flight slow send.
const DEFAULT_MAX_PARKED_MESSAGES: usize = 100;

type TopicRouterType<T> = TopicRouter<SubscriberEntry<T>>;

/// Per-subscription delivery configuration.
///
/// Controls both the broker-facing QoS and this client's local backpressure
/// policy. Incoming messages for one subscription are delivered to the
/// subscriber's channel in the order the broker sent them; the fields below
/// govern the **buffer → grace → drop** pipeline that protects the routing
/// actor from a slow consumer:
///
/// 1. **Buffer** — each subscriber has a bounded channel of
///    [`channel_capacity`](Self::channel_capacity) messages. Fast delivery goes
///    straight into it.
/// 2. **Grace** — when the channel is full, the next message is *parked*: a
///    single in-flight send waits up to [`slow_send_timeout`](Self::slow_send_timeout)
///    for the consumer to free capacity. Further messages for that subscriber
///    queue **behind** the parked one (up to
///    [`max_parked_messages`](Self::max_parked_messages)), preserving order.
/// 3. **Drop** — if the grace period elapses, or the parked queue overflows,
///    messages are dropped (never reordered). Every drop increments a
///    per-subscriber counter exposed via `dropped_messages()`.
///
/// **Interaction with QoS (important).** This drop is *local* and happens
/// **after** the backend has already acknowledged the message to the broker at
/// the protocol layer. So for a `QoS::AtLeastOnce` / `ExactlyOnce` subscription
/// a drop here silently weakens the end-to-end guarantee: the broker considers
/// the message delivered (it saw the PUBACK) and will not resend, yet the
/// application never observes it. Backpressure therefore trades at-least-once
/// *delivery to the application* for per-subscriber isolation and bounded
/// memory — a deliberate choice so one slow consumer cannot stall the
/// connection or exhaust memory, but one that a `QoS::AtLeastOnce` caller must
/// be aware of. Watch `dropped_messages()` and size `channel_capacity` for the
/// consumer's real throughput when this matters. True end-to-end backpressure
/// (deferring the ack until the application consumes, so the broker holds the
/// message instead of the client dropping it) is gated on the
/// pluggable-backend / ack-correlation work tracked as roadmap "Track B".
///
/// This type is `#[non_exhaustive]`: further subscription options land
/// additively. Construct it via [`SubscriptionConfig::default`] and adjust
/// fields, or use the builder methods on the subscription builder.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SubscriptionConfig {
	/// Broker-facing subscription QoS.
	pub qos: QoS,
	/// Bounded capacity of the subscriber's delivery channel.
	///
	/// Practically bounded by available memory; absurdly large values (near
	/// `usize::MAX`) exceed the channel implementation's limit and are invalid.
	pub channel_capacity: NonZeroUsize,
	/// How long a parked message waits for a slow consumer before being dropped.
	pub slow_send_timeout: Duration,
	/// How many messages may queue behind an in-flight slow send before the
	/// newest incoming message is dropped.
	pub max_parked_messages: usize,
	/// MQTT 5 per-subscription options (`no_local`, `retain_as_published`,
	/// `retain_handling`), set via the subscription builder and threaded through
	/// to the v5 `Filter`. `qos` is deliberately *not* here — it is the one
	/// subscribe knob the routing engine itself persists for reconnect; these
	/// options are persisted by the actor's per-pattern store.
	pub(crate) subscribe_options: SubscribeOptions,
}

impl Default for SubscriptionConfig {
	fn default() -> Self {
		Self {
			qos: QoS::AtLeastOnce,
			channel_capacity: DEFAULT_CHANNEL_CAPACITY,
			slow_send_timeout: DEFAULT_SLOW_SEND_TIMEOUT,
			max_parked_messages: DEFAULT_MAX_PARKED_MESSAGES,
			subscribe_options: SubscribeOptions::default(),
		}
	}
}

/// A subscribe request. Boxed inside [`Command`] so the large subscribe payload
/// does not bloat every queued `Send` (the hot per-message path).
#[derive(Debug)]
pub struct SubscribeRequest<T> {
	topic: TopicPatternPath,
	config: SubscriptionConfig,
	response_tx: oneshot::Sender<Result<Subscriber<T>, SubscriptionError>>,
}

#[derive(Debug)]
pub enum Command<T> {
	Subscribe(Box<SubscribeRequest<T>>),
	Send(RawMessageType<T>),
	ResubscribeAll(oneshot::Sender<Result<(), SubscriptionError>>),
	/// Terminal: break the actor loop and run cleanup. Sent by the event-loop
	/// task when it dies (any reason), so subscriber channels are closed and
	/// `receive()` yields `None` instead of hanging — the same cleanup the
	/// controller's `shutdown_tx` path triggers on `MqttConnection::shutdown()`.
	Shutdown,
}

/// Router payload for one subscription: the delivery channel plus the state the
/// routing actor needs to enforce the backpressure policy.
struct SubscriberEntry<T> {
	sender: Sender<MessageType<T>>,
	dropped_messages: Arc<AtomicU64>,
	slow_send_timeout: Duration,
	max_parked_messages: usize,
}

// Manual `Clone`: a derive would demand `T: Clone`, but none of the fields hold
// a bare `T` (the channel carries `Arc<T>`), so the entry is always cloneable.
impl<T> Clone for SubscriberEntry<T> {
	fn clone(&self) -> Self {
		Self {
			sender: self.sender.clone(),
			dropped_messages: Arc::clone(&self.dropped_messages),
			slow_send_timeout: self.slow_send_timeout,
			max_parked_messages: self.max_parked_messages,
		}
	}
}

impl<T> SubscriberEntry<T> {
	fn record_drop(&self, count: u64) {
		self.dropped_messages.fetch_add(count, Ordering::Relaxed);
	}
}

/// Messages waiting behind the single in-flight slow send for one subscriber.
///
/// Invariant maintained by the actor: `parked` contains an entry for a
/// subscription **if and only if** exactly one slow-send future for it is
/// in flight. The queue holds the messages that must be delivered *after* that
/// send completes, so per-subscriber order is never violated.
struct ParkedState<T> {
	queue: VecDeque<MessageType<T>>,
	entry: SubscriberEntry<T>,
}

type SlowSendResult<T> =
	(SubscriptionId, Result<(), SendTimeoutError<MessageType<T>>>);

pub struct SubscriptionManagerActor<T> {
	topic_router: TopicRouterType<T>,
	/// LRU cache for TopicPath instances to avoid repeated parsing of topic strings.
	/// Used in single-threaded actor context - no synchronization needed here.
	topic_path_cache: LruCache<ArcStr, Arc<TopicPath>>,
	client: ActiveClient,
	command_rx: Receiver<Command<T>>,
	unsubscribe_tx: Sender<SubscriptionId>,
	unsubscribe_rx: Receiver<SubscriptionId>,
	shutdown_rx: oneshot::Receiver<()>,
	/// At most one pending send per slow subscriber; the set is naturally
	/// bounded by the number of active subscriptions.
	slow_send_futures: FuturesUnordered<BoxFuture<'static, SlowSendResult<T>>>,
	/// Messages queued behind an in-flight slow send, keyed by subscription.
	parked: HashMap<SubscriptionId, ParkedState<T>>,
	/// Canonical MQTT 5 subscribe options per active broker filter, keyed by
	/// `mqtt_pattern()` (the same key the engine's dedup uses). Invariant: the
	/// key set equals the set of patterns with >= 1 active router subscription.
	/// Written on the establishing subscribe, read by the conflict check and by
	/// `handle_resubscribe_all`, removed when a pattern empties. The engine
	/// (`mqtt-topic-engine`) stays protocol-agnostic and never sees these.
	pattern_options: HashMap<ArcStr, SubscribeOptions>,
}

/// The broker-facing filter for a `bare` pattern being unsubscribed, joined
/// against its stored options so UNSUBSCRIBE uses the same `$share/<group>/`
/// form SUBSCRIBE did. A missing entry is a broken invariant (keys == active
/// patterns): log it and fall back to the bare form — best-effort, but for a
/// shared subscription unsubscribing bare is a silent no-op that leaves this
/// client a live group member draining the group's traffic into a dropped
/// subscription (DESIGN §3.3), hence `error!` not `warn!`.
fn wire_form<'a>(
	stored: Option<&SubscribeOptions>,
	bare: &'a ArcStr,
) -> Cow<'a, str> {
	match stored {
		| Some(options) => options.wire_filter(bare.as_str()),
		| None => {
			error!(
				topic_pattern = %bare,
				"BUG: no stored SubscribeOptions for an emptied pattern; \
				 unsubscribing bare (a shared subscription would leave a ghost \
				 group member draining the group's traffic)"
			);
			Cow::Borrowed(bare.as_str())
		}
	}
}

/// Send a subscribe rejection back to the caller, warning if the caller's
/// oneshot is already gone. Used by every pre-router guard in `handle_subscribe`
/// so the rejection is a typed `SubscriptionError` on the response channel — it
/// therefore surfaces typed on BOTH the typed subscribe path and the RPC
/// `create_subscription` path, never flattened to `SubscribeFailed` (DESIGN
/// §5.0).
fn send_reject<T>(
	response_tx: oneshot::Sender<Result<Subscriber<T>, SubscriptionError>>,
	pattern: &ArcStr,
	err: SubscriptionError,
) {
	if response_tx.send(Err(err)).is_err() {
		warn!(
			topic = %pattern,
			"Could not send subscribe rejection (channel full/closed)"
		);
	}
}

impl<T> SubscriptionManagerActor<T>
where T: Send + Sync + 'static
{
	pub fn spawn(
		client: ActiveClient,
		topic_path_cache_capacity: NonZeroUsize,
		command_channel_capacity: usize,
		unsubscribe_channel_capacity: usize,
	) -> (SubscriptionManagerController, SubscriptionManagerHandler<T>) {
		let (command_tx, command_rx) = channel(command_channel_capacity);
		let (unsubscribe_tx, unsubscribe_rx) =
			channel(unsubscribe_channel_capacity);
		let (shutdown_tx, shutdown_rx) = oneshot::channel();
		let actor = Self {
			topic_router: TopicRouterType::<T>::new(),
			topic_path_cache: LruCache::new(topic_path_cache_capacity),
			client,
			command_rx,
			unsubscribe_tx,
			unsubscribe_rx,
			shutdown_rx,
			slow_send_futures: FuturesUnordered::new(),
			parked: HashMap::new(),
			pattern_options: HashMap::new(),
		};
		let join_handler = tokio::spawn(async move { actor.run().await });

		let controller = SubscriptionManagerController {
			shutdown_tx,
			join_handler,
		};
		let handler = SubscriptionManagerHandler { command_tx };

		(controller, handler)
	}

	async fn run(mut self) {
		loop {
			tokio::select! {
				_ = &mut self.shutdown_rx => {
				info!("SubscriptionManagerActor: Shutdown signal received");
				break;
				}
				Some(slow_send_res) = self.slow_send_futures.next() => {
					self.handle_slow_send(slow_send_res).await;
				}
				cmd = self.command_rx.recv() => {
					if let Some(cmd) = cmd {
						match cmd {
						Command::Send(message) => self.handle_send(message).await,
						Command::Subscribe(req) => {
							let SubscribeRequest { topic, config, response_tx } = *req;
							self.handle_subscribe(topic, config, response_tx).await
						},
						Command::ResubscribeAll(response_tx) => {
							self.handle_resubscribe_all(response_tx).await;
						}
						Command::Shutdown => {
							info!("SubscriptionManagerActor: Shutdown command received");
							break;
						}
					}
					} else {
						info!("SubscriptionManagerActor: Command channel closed, exiting");
						break;
					}
				}
				subs_id = self.unsubscribe_rx.recv() => {
					if let Some(subs_id) = subs_id {
						self.handle_unsubscribe(&subs_id).await;
					} else {
						// NOTE: This should never happen since actor holds unsubscribe_tx
						// But keeping for defensive programming
						warn!("Unsubscribe channel unexpectedly closed");
					}
				}
			}
		}
		info!("SubscriptionManagerActor: Exiting run loop");
		// Cleanup remaining subscriptions
		self.cleanup_active_subscriptions().await
	}

	/// Handle completion of the single in-flight slow send for a subscriber.
	///
	/// On success or timeout the parked queue is drained in order; a closed
	/// channel tears the subscription down. A completion for a subscription that
	/// was already removed (e.g. unsubscribed while the send was in flight) is a
	/// no-op — the `parked` map is the source of truth for the invariant.
	async fn handle_slow_send(&mut self, (id, result): SlowSendResult<T>) {
		if !self.parked.contains_key(&id) {
			debug!(
				subscription_id = ?id,
				"Slow send completed for a no-longer-parked subscription; ignoring"
			);
			return;
		}
		match result {
			| Ok(()) => {}
			| Err(SendTimeoutError::Timeout(msg)) => {
				if let Some(state) = self.parked.get(&id) {
					state.entry.record_drop(1);
				}
				error!(
					subscription_id = ?id,
					topic = %msg.0,
					"Slow send timeout for subscriber. message dropped",
				);
			}
			| Err(SendTimeoutError::Closed(msg)) => {
				if let Some(state) = self.parked.remove(&id) {
					// The failed head plus everything queued behind it is lost.
					state.entry.record_drop(1 + state.queue.len() as u64);
				}
				error!(
					subscription_id = ?id,
					topic = %msg.0,
					"slow_send channel closed, message dropped. unsubscribing",
				);
				self.handle_unsubscribe(&id).await;
				return;
			}
		}
		self.drain_parked(&id).await;
	}

	/// Deliver messages queued behind a just-completed slow send, in order.
	///
	/// Stops (re-parking) at the first message the channel still cannot accept,
	/// keeping exactly one send in flight. Removes the `parked` entry once the
	/// queue is empty, restoring the fast path for that subscriber.
	async fn drain_parked(&mut self, id: &SubscriptionId) {
		// Take ownership so we can freely touch other `self` fields while
		// draining; re-insert only if the subscriber is still behind.
		let Some(mut state) = self.parked.remove(id) else {
			return;
		};
		while let Some(msg) = state.queue.pop_front() {
			match state.entry.sender.try_send(msg) {
				| Ok(()) => continue,
				| Err(TrySendError::Full(msg)) => {
					let entry = state.entry.clone();
					self.parked.insert(*id, state);
					self.push_slow_send(entry, *id, msg);
					return;
				}
				| Err(TrySendError::Closed(_)) => {
					// Dropped head + everything still queued.
					state.entry.record_drop(1 + state.queue.len() as u64);
					error!(
						subscription_id = ?id,
						"Subscriber channel closed while draining. unsubscribing",
					);
					self.handle_unsubscribe(id).await;
					return;
				}
			}
		}
		// Queue emptied: the subscriber has caught up, fast path resumes.
	}

	/// Push a bounded, grace-period send for `msg` into the slow-send set.
	///
	/// The future is not spawned as a task: it lives in `slow_send_futures` and
	/// is polled by the actor loop, so it cannot outlive the actor and its
	/// `(id, result)` outcome can never be lost to a `JoinError`.
	fn push_slow_send(
		&mut self,
		entry: SubscriberEntry<T>,
		id: SubscriptionId,
		msg: MessageType<T>,
	) {
		let fut = async move {
			let result = entry
				.sender
				.send_timeout(msg, entry.slow_send_timeout)
				.await;
			(id, result)
		};
		self.slow_send_futures.push(Box::pin(fut));
	}

	/// Cleanup all active subscriptions and resources during shutdown
	/// Order of operations is important for graceful cleanup:
	/// 1. Send unsubscribe commands to MQTT broker for all topics
	/// 2. Drop parked queues so in-flight sends stop re-parking during the grace
	/// 3. Process remaining slow sends with timeout
	/// 4. Cleanup internal data structures
	async fn cleanup_active_subscriptions(&mut self) {
		// Step 1: Send unsubscribe commands to MQTT broker for all active topics
		// This prevents new messages from being received
		let active_subscriptions =
			self.topic_router.get_topics_for_unsubscribe();

		for mqtt_topic in active_subscriptions {
			// Same wire form SUBSCRIBE used: join the bare pattern against the
			// stored options so a shared subscription unsubscribes its
			// `$share/<group>/` form rather than leaving a ghost group member.
			let wire =
				wire_form(self.pattern_options.get(&mqtt_topic), &mqtt_topic);
			if let Err(err) = self.client.unsubscribe(wire.as_ref()).await {
				error!(
					topic_pattern = %mqtt_topic,
					error = ?err,
					"Failed to unsubscribe from topic pattern"
				);
			}
		}

		// Step 2: Drop everything still queued behind slow sends. This clears
		// the `parked` invariant so the in-flight sends drained below simply
		// complete instead of re-parking fresh (doomed) sends during the grace.
		let dropped_parked: u64 =
			self.parked.drain().map(|(_, s)| s.queue.len() as u64).sum();
		if dropped_parked > 0 {
			warn!(
				dropped_messages = dropped_parked,
				"Dropping parked messages during shutdown"
			);
		}

		// Step 3: Process any remaining slow sends with a timeout
		// This ensures we don't wait indefinitely for slow subscribers
		let process_slow_sends = async {
			while let Some(slow_send_res) = self.slow_send_futures.next().await
			{
				self.handle_slow_send(slow_send_res).await;
			}
		};
		let res = tokio::time::timeout(
			Duration::from_millis(500),
			process_slow_sends,
		)
		.await;
		let _ = res.inspect_err(|_| {
			warn!(
				timeout_ms = 500,
				"SubscriptionManagerActor: Cleanup slow_send timeout"
			);
		});

		// Step 4: Cleanup internal topic router data structures
		// This closes all subscriber channels and clears state
		self.topic_router.cleanup();
		// Keep the store's "keys == active patterns" invariant trivially true at
		// rest: no pattern is active after cleanup.
		self.pattern_options.clear();
	}

	async fn handle_subscribe(
		&mut self,
		topic: TopicPatternPath,
		config: SubscriptionConfig,
		response_tx: oneshot::Sender<Result<Subscriber<T>, SubscriptionError>>,
	) {
		let topic_patern_str = topic.mqtt_pattern();
		let opts = &config.subscribe_options;

		// Cross-cutting guards, at the one point EVERY subscribe path reaches
		// (the typed path and the RPC `create_subscription` path both dispatch
		// here), BEFORE any allocation, the router, or any wire call — so the
		// rejection is a typed `SubscriptionError` on the response channel and
		// never the actor's `SubscribeFailed` flatten (DESIGN §5.0). Order is
		// pinned.

		// 1. `$share` in the (bound) pattern: subscribes on the wire but never
		//    matches locally (PUBLISHes arrive on the bare topic). Checked on the
		//    bound `mqtt_pattern()`, so a leading `{param}` bound to `$share` is
		//    caught too; the routing engine stays `$share`-illiterate (DESIGN §7).
		if topic_patern_str.split('/').next() == Some("$share") {
			send_reject(
				response_tx,
				&topic_patern_str,
				SubscriptionError::SharePrefixInPattern {
					pattern: topic_patern_str.clone(),
				},
			);
			return;
		}

		// 2. `no_local` on a shared subscription: an MQTT 5 protocol error
		//    [MQTT-3.8.3-4]; reject before any wire traffic (DESIGN §5.2).
		if opts.no_local && opts.share_group.is_some() {
			send_reject(
				response_tx,
				&topic_patern_str,
				SubscriptionError::NoLocalOnShared {
					pattern: topic_patern_str.clone(),
				},
			);
			return;
		}

		// 3. Reject-conflict: the first subscriber to a pattern establishes its
		//    canonical options; a later divergent subscriber is refused before
		//    the router is touched (no rollback path). The store's key set is
		//    exactly the active patterns, so `Some(..)` also means "already
		//    active". The share group is compared FIRST (DESIGN §4): it is
		//    subscription identity, not an "option", so a group mismatch gets the
		//    dedicated `ShareGroupConflict`; only equal-group/different-knob
		//    divergence falls through to `OptionsConflict`.
		if let Some(established) = self.pattern_options.get(&topic_patern_str) {
			if established.share_group != opts.share_group {
				send_reject(
					response_tx,
					&topic_patern_str,
					SubscriptionError::ShareGroupConflict {
						pattern: topic_patern_str.clone(),
						requested: opts.share_group.clone(),
						established: established.share_group.clone(),
					},
				);
				return;
			}
			if *established != *opts {
				send_reject(
					response_tx,
					&topic_patern_str,
					SubscriptionError::OptionsConflict {
						pattern: topic_patern_str.clone(),
						requested: opts.clone(),
						established: established.clone(),
					},
				);
				return;
			}
		}

		// Past every guard: now allocate the subscriber's delivery channel.
		let (channel_tx, channel_rx) =
			tokio_mpsc::channel(config.channel_capacity.get());
		let dropped_messages = Arc::new(AtomicU64::new(0));
		let entry = SubscriberEntry {
			sender: channel_tx,
			dropped_messages: Arc::clone(&dropped_messages),
			slow_send_timeout: config.slow_send_timeout,
			max_parked_messages: config.max_parked_messages,
		};
		let (needs_subscribe, id) =
			self.topic_router.add_subscription(topic, config.qos, entry);
		if needs_subscribe {
			let res = self
				.client
				.subscribe_raw(
					topic_patern_str.as_str(),
					config.qos,
					&config.subscribe_options,
				)
				.await;
			if let Err(err) = res {
				if let Err(unsub_err) = self.topic_router.unsubscribe(&id) {
					warn!(
						subscription_id = ?id,
						error = ?unsub_err,
						"Failed to cleanup subscription after subscribe error"
					);
				}
				error!(
					topic = %topic_patern_str,
					error = ?err,
					"Failed to subscribe to MQTT topic"
				);
				if response_tx
					.send(Err(SubscriptionError::SubscribeFailed))
					.is_err()
				{
					warn!(
						topic = %topic_patern_str,
						"Could not send subscribe error response (channel full/closed)"
					);
				}
				return;
			}
		}
		// Establish the pattern's canonical options. Written on wire success (or
		// when no subscribe was needed) and STRICTLY BEFORE the response send, so
		// the send-failure `handle_unsubscribe` below removes it on the now-empty
		// pattern instead of leaving a resurrected ghost entry. `or_insert` is a
		// no-op for followers (equal options by the conflict check) and self-heals
		// the bug-only case of an active pattern missing its entry.
		self.pattern_options
			.entry(topic_patern_str.clone())
			.or_insert_with(|| config.subscribe_options.clone());
		let subscriber = Subscriber::new(
			channel_rx,
			self.unsubscribe_tx.clone(),
			id,
			dropped_messages,
		);
		if response_tx.send(Ok(subscriber)).is_err() {
			warn!(
				subscription_id = ?id,
				"Could not send successful subscribe response (channel full/closed)"
			);
			self.handle_unsubscribe(&id).await;
		}
	}

	async fn handle_resubscribe_all(
		&mut self,
		response_tx: oneshot::Sender<Result<(), SubscriptionError>>,
	) {
		let subscriptions = self.topic_router.get_topics_for_resubscribe();
		let mut failed_topics = Vec::new();

		// The engine persists only `qos` per pattern; the per-pattern MQTT 5
		// options live in the core-side `pattern_options` store, joined here by
		// the same `mqtt_pattern()` key. A missing entry is an invariant breach
		// (the store tracks exactly the active patterns) — never fail the whole
		// reconnect over bookkeeping: warn loudly and resubscribe with defaults.
		for (mqtt_topic, qos) in subscriptions {
			let options = match self.pattern_options.get(&mqtt_topic) {
				| Some(options) => options.clone(),
				| None => {
					warn!(
						topic = %mqtt_topic,
						"BUG: no stored SubscribeOptions for an active pattern; \
						 resubscribing with defaults"
					);
					SubscribeOptions::default()
				}
			};
			match self
				.client
				.subscribe_raw(mqtt_topic.as_str(), qos, &options)
				.await
			{
				| Ok(_) => {
					debug!(topic = %mqtt_topic, qos = ?qos, "Successfully resubscribed");
				}
				| Err(err) => {
					error!(topic = %mqtt_topic, qos = ?qos, error = ?err, "Failed to resubscribe");
					failed_topics.push(mqtt_topic);
				}
			}
		}

		let result = if failed_topics.is_empty() {
			Ok(())
		} else {
			Err(SubscriptionError::ResubscribeFailed)
		};

		let _ = response_tx.send(result).inspect_err(|_| {
			warn!("Could not send resubscribe response (channel full/closed)");
		});
	}

	async fn handle_unsubscribe(&mut self, id: &SubscriptionId) {
		// Drop any messages parked for this subscription regardless of the
		// router outcome (keeps the `parked` invariant and prevents leaks).
		if let Some(state) = self.parked.remove(id) {
			if !state.queue.is_empty() {
				debug!(
					subscription_id = ?id,
					dropped_messages = state.queue.len(),
					"Dropping parked messages on unsubscribe"
				);
			}
		}
		match self.topic_router.unsubscribe(id) {
			| Ok((topic_empty, topic_pattern)) => {
				if topic_empty {
					let mqtt_pattern = topic_pattern.mqtt_pattern();
					// Drop the canonical options alongside the broker unsubscribe —
					// even if that errors, the local subscription set (the
					// invariant's ground truth) no longer holds this pattern.
					// The stored options carry the wire form: UNSUBSCRIBE must use
					// the same `$share/<group>/` prefix SUBSCRIBE did.
					let removed = self.pattern_options.remove(&mqtt_pattern);
					let wire = wire_form(removed.as_ref(), &mqtt_pattern);
					let res = self.client.unsubscribe(wire.as_ref()).await;
					if let Err(err) = res {
						error!(
							topic_pattern = %topic_pattern,
							error = ?err,
							"Failed to unsubscribe from MQTT topic pattern"
						);
					}
					debug!(topic_pattern = %topic_pattern, "Topic pattern now empty");
				}
			}
			| Err(err) => {
				error!(subscription_id = ?id, error = ?err, "Failed to unsubscribe");
			}
		}
	}

	async fn handle_send(
		&mut self,
		(topic_str, raw_meta, data): RawMessageType<T>,
	) {
		let topic_arcstr = ArcStr::from(topic_str);
		// First level cache: TopicPath creation from string (this actor's cache)
		let topic_path = match self.topic_path_cache.get(&topic_arcstr) {
			| Some(path) => path.clone(),
			| None => {
				// The topic comes off the wire from the broker, so a malformed
				// one (empty / null char) is defended against here rather than
				// panicking downstream: log and drop the message.
				let path = match TopicPath::new(topic_arcstr.clone()) {
					| Ok(path) => Arc::new(path),
					| Err(err) => {
						// A malformed inbound topic means a non-conformant broker
						// (a conformant one cannot send an empty/null topic). It is
						// not client-actionable and a stream of them would flood the
						// log — since the drop is not cached, this fires per message
						// — so log at debug rather than warn.
						debug!(
							topic = %topic_arcstr,
							error = ?err,
							"Dropping message with malformed topic"
						);
						return;
					}
				};
				self.topic_path_cache.put(topic_arcstr, path.clone());
				path
			}
		};

		// Second level cache: TopicMatch results are cached inside TopicPatternPath (per-pattern cache)

		let subscribers = self.topic_router.get_subscribers(&topic_path);
		let mut closed_subscribers = Vec::new();
		// Subscribers that just overflowed and need a fresh slow send. Collected
		// here and started after the loop, once the `topic_router` borrow ends.
		let mut new_parks: Vec<(
			SubscriptionId,
			SubscriberEntry<T>,
			MessageType<T>,
		)> = Vec::new();
		let data = Arc::new(data);
		// Built once per publish and shared (like the payload Arc) across every
		// subscriber of this topic.
		let meta = Arc::new(MessageMeta::with_v5(
			raw_meta.qos,
			raw_meta.retain,
			raw_meta.dup,
			raw_meta.v5,
		));
		for (id, (topic_patern, _qos), entry) in subscribers {
			let topic_match =
				match topic_patern.try_match(Arc::clone(&topic_path)) {
					| Ok(match_result) => match_result,
					| Err(err) => {
						error!(
							subscription_id = ?id,
							topic = %topic_path,
							error = ?err,
							"Failed to match topic pattern"
						);
						continue;
					}
				};
			let message = (topic_match, Arc::clone(&meta), Arc::clone(&data));

			// A slow send is already in flight for this subscriber: queue behind
			// it to preserve order instead of racing it via try_send.
			if let Some(state) = self.parked.get_mut(id) {
				if state.queue.len() >= entry.max_parked_messages {
					entry.record_drop(1);
					warn!(
						subscription_id = ?id,
						topic = %topic_path,
						max_parked = entry.max_parked_messages,
						"Parked queue full. Message dropped",
					);
				} else {
					state.queue.push_back(message);
				}
				continue;
			}

			match entry.sender.try_send(message) {
				| Ok(_) => (),
				| Err(TrySendError::Closed(_)) => {
					closed_subscribers.push(*id);
				}
				| Err(TrySendError::Full(msg)) => {
					new_parks.push((*id, entry.clone(), msg));
				}
			}
		}
		// `subscribers` (and the `topic_router` borrow) end here.
		for (id, entry, msg) in new_parks {
			self.parked.insert(
				id,
				ParkedState {
					queue: VecDeque::new(),
					entry: entry.clone(),
				},
			);
			self.push_slow_send(entry, id, msg);
		}
		for closed_id in closed_subscribers {
			self.handle_unsubscribe(&closed_id).await
		}
	}
}

pub struct SubscriptionManagerController {
	shutdown_tx: oneshot::Sender<()>,
	join_handler: JoinHandle<()>,
}

impl SubscriptionManagerController {
	pub async fn shutdown(self) -> Result<(), JoinError> {
		let _ = self.shutdown_tx.send(()).inspect_err(|_| {
			warn!(
				"SubscriptionManagerController: Shutdown signal already sent"
			);
		});
		self.join_handler.await.inspect_err(|e| {
			warn!(
				error = ?e,
				"SubscriptionManagerController: Actor run failed"
			);
		})
	}
}

#[derive(Clone, Debug)]
pub struct SubscriptionManagerHandler<T> {
	command_tx: Sender<Command<T>>,
}

impl<T> SubscriptionManagerHandler<T>
where T: Send + Sync + 'static
{
	pub(crate) async fn create_subscription(
		&self,
		topic: TopicPatternPath,
		config: SubscriptionConfig,
	) -> Result<Subscriber<T>, SubscriptionError> {
		let (tx, rx) = oneshot::channel();
		self.command_tx
			.send(Command::Subscribe(Box::new(SubscribeRequest {
				topic,
				config,
				response_tx: tx,
			})))
			.await
			.map_err(|_| SubscriptionError::ChannelClosed)?;
		rx.await.map_err(|_| SubscriptionError::ResponseLost)?
	}

	pub(crate) async fn resubscribe_all(
		&self,
	) -> Result<(), SubscriptionError> {
		let (tx, rx) = oneshot::channel();
		self.command_tx
			.send(Command::ResubscribeAll(tx))
			.await
			.map_err(|_| SubscriptionError::ChannelClosed)?;
		rx.await.map_err(|_| SubscriptionError::ResponseLost)?
	}

	pub(crate) async fn dispatch_incoming_message(
		&self,
		topic: String,
		meta: RawMeta,
		data: T,
	) -> Result<(), SendError> {
		self.command_tx
			.send(Command::Send((topic, meta, data)))
			.await
			.map_err(|_| SendError::ChannelClosed)
	}

	/// Tell the actor to break its loop and run subscription cleanup.
	///
	/// Best-effort: a closed command channel means the actor already exited
	/// (e.g. via the controller's `shutdown_tx` on `MqttConnection::shutdown()`),
	/// so the send error is expected and ignored. Called by the event-loop task
	/// on terminal death so consumers get `None` from `receive()`.
	pub(crate) async fn shutdown(&self) {
		let _ = self.command_tx.send(Command::Shutdown).await;
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::backend::{
		ActiveBackend, ActiveClient, ActiveEvents, MqttBackendFactory,
	};
	use crate::client::connection_options::{
		ConnectionOptions, ProtocolVersion,
	};

	const PATTERN: &str = "test/topic";

	/// Build a client/event-loop pair for `protocol` through the ACTIVE backend.
	///
	/// This is the §5 gate for the backend extraction: no test may name a
	/// backend crate's client, options or event-loop type, because doing so
	/// makes the test suite compile under exactly one backend. Everything below
	/// therefore goes through the factory and holds the result as
	/// [`ActiveClient`] / [`ActiveEvents`].
	///
	/// The event loop is returned rather than dropped wherever a test needs the
	/// client to stay usable: the loop owns the request-channel receiver, so
	/// dropping it closes the channel and every later `publish`/`subscribe`
	/// fails with `RequestChannelClosed`.
	/// The protocol for tests that do not care which one they get.
	///
	/// v4 everywhere except on the mqtt5 backend, whose v0 speaks MQTT 5 only
	/// and rejects a v4 request at lowering. Tests that DO care keep naming the
	/// version; `make_actor_v4_live` is the one that must stay v4, and it is
	/// gated off on that backend rather than quietly retargeted.
	#[cfg(not(feature = "backend-mqtt5"))]
	const ANY_PROTOCOL: ProtocolVersion = ProtocolVersion::V4;
	#[cfg(feature = "backend-mqtt5")]
	const ANY_PROTOCOL: ProtocolVersion = ProtocolVersion::V5;

	fn backend_pair(protocol: ProtocolVersion) -> (ActiveClient, ActiveEvents) {
		let mut options = ConnectionOptions::new("test", "localhost", 1883);
		options.protocol = protocol;
		ActiveBackend::connect(&options, 10)
			.expect("plain TCP test options are valid for every backend")
	}

	/// Builds an actor whose channels are inert: the command/unsubscribe/shutdown
	/// ends we don't drive are dropped, and the backend event loop is discarded
	/// (the client is never exercised by these tests). Subscriptions are wired
	/// directly through the router so no broker interaction is needed.
	fn make_actor<T: Send + Sync + 'static>() -> SubscriptionManagerActor<T> {
		let (client, _eventloop) = backend_pair(ANY_PROTOCOL);
		let (_command_tx, command_rx) = channel(10);
		let (unsubscribe_tx, unsubscribe_rx) = channel(10);
		let (_shutdown_tx, shutdown_rx) = oneshot::channel();
		SubscriptionManagerActor {
			topic_router: TopicRouterType::new(),
			topic_path_cache: LruCache::new(
				NonZeroUsize::new(10).expect("10 is non-zero"),
			),
			client,
			command_rx,
			unsubscribe_tx,
			unsubscribe_rx,
			shutdown_rx,
			slow_send_futures: FuturesUnordered::new(),
			parked: HashMap::new(),
			pattern_options: HashMap::new(),
		}
	}

	/// A V4-backed actor handed back with its LIVE event loop (kept alive by the
	/// caller, like `make_actor_v5`). Used to prove `handle_resubscribe_all`
	/// feeds the STORED options: on a v4 resubscribe a non-default stored option
	/// hits the `RequiresV5` backstop (fail), which a defaults regression — a
	/// plain v4 subscribe that enqueues on the live channel — would not.
	fn make_actor_v4_live<T: Send + Sync + 'static>()
	-> (SubscriptionManagerActor<T>, ActiveEvents) {
		let (client, eventloop) = backend_pair(ProtocolVersion::V4);
		let (_command_tx, command_rx) = channel(10);
		let (unsubscribe_tx, unsubscribe_rx) = channel(10);
		let (_shutdown_tx, shutdown_rx) = oneshot::channel();
		let actor = SubscriptionManagerActor {
			topic_router: TopicRouterType::new(),
			topic_path_cache: LruCache::new(
				NonZeroUsize::new(10).expect("10 is non-zero"),
			),
			client,
			command_rx,
			unsubscribe_tx,
			unsubscribe_rx,
			shutdown_rx,
			slow_send_futures: FuturesUnordered::new(),
			parked: HashMap::new(),
			pattern_options: HashMap::new(),
		};
		(actor, eventloop)
	}

	/// A V5-backed actor handed back with its LIVE event loop. The loop is never
	/// polled but MUST be kept alive by the caller: it owns the request-channel
	/// receiver, so dropping it closes the channel and `subscribe_raw` then fails
	/// with `RequestChannelClosed`. Unlike `make_actor` (V4, loop discarded), this
	/// lets `handle_subscribe`'s establishing wire call succeed (rumqttc enqueues
	/// the SUBSCRIBE and returns without awaiting the SUBACK), so the conflict/
	/// store success paths are exercisable without a broker.
	fn make_actor_v5<T: Send + Sync + 'static>()
	-> (SubscriptionManagerActor<T>, ActiveEvents) {
		let (client, eventloop) = backend_pair(ProtocolVersion::V5);
		let (_command_tx, command_rx) = channel(10);
		let (unsubscribe_tx, unsubscribe_rx) = channel(10);
		let (_shutdown_tx, shutdown_rx) = oneshot::channel();
		let actor = SubscriptionManagerActor {
			topic_router: TopicRouterType::new(),
			topic_path_cache: LruCache::new(
				NonZeroUsize::new(10).expect("10 is non-zero"),
			),
			client,
			command_rx,
			unsubscribe_tx,
			unsubscribe_rx,
			shutdown_rx,
			slow_send_futures: FuturesUnordered::new(),
			parked: HashMap::new(),
			pattern_options: HashMap::new(),
		};
		(actor, eventloop)
	}

	/// Like `make_actor`, but hands back the LIVE command + shutdown senders so a
	/// test can spawn the real `run()` select loop and drive it through the
	/// command channel. Keeping `shutdown_tx` alive is essential: a dropped
	/// oneshot sender makes the `&mut self.shutdown_rx` select arm fire
	/// immediately, which would exit the loop via the controller path and mask
	/// the `Command::Shutdown` path under test.
	fn make_actor_with_channels<T: Send + Sync + 'static>() -> (
		SubscriptionManagerActor<T>,
		Sender<Command<T>>,
		oneshot::Sender<()>,
	) {
		let (client, _eventloop) = backend_pair(ANY_PROTOCOL);
		let (command_tx, command_rx) = channel(10);
		let (unsubscribe_tx, unsubscribe_rx) = channel(10);
		let (shutdown_tx, shutdown_rx) = oneshot::channel();
		let actor = SubscriptionManagerActor {
			topic_router: TopicRouterType::new(),
			topic_path_cache: LruCache::new(
				NonZeroUsize::new(10).expect("10 is non-zero"),
			),
			client,
			command_rx,
			unsubscribe_tx,
			unsubscribe_rx,
			shutdown_rx,
			slow_send_futures: FuturesUnordered::new(),
			parked: HashMap::new(),
			pattern_options: HashMap::new(),
		};
		(actor, command_tx, shutdown_tx)
	}

	// The terminal `Command::Shutdown` must break the actor loop and run cleanup,
	// closing each subscriber's delivery channel so `receive()` yields `None`
	// (the zombie-consumer fix). Without cleanup the actor would run forever and
	// the consumer would park on an empty-but-open channel.
	#[tokio::test]
	async fn shutdown_command_closes_subscriber_channels() {
		let (mut actor, command_tx, _shutdown_tx) =
			make_actor_with_channels::<String>();
		let (_id, mut rx, _dropped) =
			add_sub(&mut actor, 1, Duration::from_secs(5), 10);

		let handle = tokio::spawn(actor.run());

		command_tx
			.send(Command::Shutdown)
			.await
			.expect("actor alive to receive shutdown");

		handle.await.expect("actor task joins after shutdown");
		assert!(
			rx.recv().await.is_none(),
			"delivery channel must be closed after cleanup"
		);
	}

	/// Registers a subscription directly on the router and returns its id, the
	/// receiving end of its delivery channel, and its drop counter.
	fn add_sub(
		actor: &mut SubscriptionManagerActor<String>,
		capacity: usize,
		timeout: Duration,
		max_parked: usize,
	) -> (
		SubscriptionId,
		Receiver<MessageType<String>>,
		Arc<AtomicU64>,
	) {
		let (tx, rx) = tokio_mpsc::channel(capacity);
		let dropped = Arc::new(AtomicU64::new(0));
		let entry = SubscriberEntry {
			sender: tx,
			dropped_messages: Arc::clone(&dropped),
			slow_send_timeout: timeout,
			max_parked_messages: max_parked,
		};
		let pattern =
			TopicPatternPath::try_from(PATTERN).expect("valid literal pattern");
		let (_needs, id) = actor.topic_router.add_subscription(
			pattern,
			QoS::AtLeastOnce,
			entry,
		);
		(id, rx, dropped)
	}

	async fn send(actor: &mut SubscriptionManagerActor<String>, payload: &str) {
		let meta = RawMeta {
			qos: QoS::AtLeastOnce,
			retain: false,
			dup: false,
			v5: None,
		};
		actor
			.handle_send((PATTERN.to_string(), meta, payload.to_string()))
			.await;
	}

	/// Polls the single pending slow send to completion and processes it,
	/// mirroring the actor's `run` loop for one slow-send tick.
	async fn pump_slow_send(actor: &mut SubscriptionManagerActor<String>) {
		let res = actor
			.slow_send_futures
			.next()
			.await
			.expect("a slow send is pending");
		actor.handle_slow_send(res).await;
	}

	fn payload(msg: &MessageType<String>) -> &str {
		msg.2.as_str()
	}

	// A malformed inbound topic (here: a null character) is dropped by
	// `handle_send` rather than routed — and, now that `TopicPath::new` is
	// fallible, must not panic the actor. Nothing reaches the subscriber.
	#[tokio::test]
	async fn malformed_inbound_topic_is_dropped() {
		let mut actor = make_actor::<String>();
		let (_id, mut rx, _dropped) =
			add_sub(&mut actor, 4, Duration::from_secs(5), 10);

		let meta = RawMeta {
			qos: QoS::AtLeastOnce,
			retain: false,
			dup: false,
			v5: None,
		};
		actor
			.handle_send((
				"bad\0topic".to_string(),
				meta,
				"payload".to_string(),
			))
			.await;

		assert!(
			rx.try_recv().is_err(),
			"a malformed topic must not be routed to a subscriber"
		);
	}

	// A slow consumer must never receive messages out of order, even though the
	// blocked message is handed off to an async slow-send task.
	#[tokio::test]
	async fn slow_consumer_preserves_order() {
		let mut actor = make_actor::<String>();
		let (_id, mut rx, dropped) =
			add_sub(&mut actor, 1, Duration::from_secs(5), 10);

		send(&mut actor, "A").await; // fills the capacity-1 channel
		send(&mut actor, "B").await; // channel full -> parked (slow send in flight)
		send(&mut actor, "C").await; // queues behind B

		// Free capacity by consuming A, then let B's slow send complete.
		assert_eq!(payload(&rx.recv().await.unwrap()), "A");
		pump_slow_send(&mut actor).await; // B delivered; C re-parked behind it
		assert_eq!(payload(&rx.recv().await.unwrap()), "B");
		pump_slow_send(&mut actor).await; // C delivered
		assert_eq!(payload(&rx.recv().await.unwrap()), "C");

		assert_eq!(dropped.load(Ordering::Relaxed), 0);
		assert!(actor.parked.is_empty());
	}

	// Once the parked queue is full, further incoming messages are dropped
	// (newest first) and counted; delivered messages keep their order.
	#[tokio::test]
	async fn parked_overflow_drops_newest() {
		let mut actor = make_actor::<String>();
		// capacity 1, room for 2 parked messages behind the in-flight send.
		let (_id, mut rx, dropped) =
			add_sub(&mut actor, 1, Duration::from_secs(5), 2);

		send(&mut actor, "A").await; // fills channel
		send(&mut actor, "B").await; // parked (in flight)
		send(&mut actor, "C").await; // queue[0]
		send(&mut actor, "D").await; // queue[1] (queue now full)
		send(&mut actor, "E").await; // dropped (queue full)

		assert_eq!(dropped.load(Ordering::Relaxed), 1);

		assert_eq!(payload(&rx.recv().await.unwrap()), "A");
		pump_slow_send(&mut actor).await;
		assert_eq!(payload(&rx.recv().await.unwrap()), "B");
		pump_slow_send(&mut actor).await;
		assert_eq!(payload(&rx.recv().await.unwrap()), "C");
		pump_slow_send(&mut actor).await;
		assert_eq!(payload(&rx.recv().await.unwrap()), "D");

		assert_eq!(dropped.load(Ordering::Relaxed), 1); // still just E
	}

	// A grace-period timeout drops the parked head; the rest still arrives in
	// order once the consumer catches up.
	#[tokio::test]
	async fn timeout_drops_head_preserves_rest() {
		let mut actor = make_actor::<String>();
		let (_id, mut rx, dropped) =
			add_sub(&mut actor, 1, Duration::from_millis(50), 10);

		send(&mut actor, "A").await; // fills channel, never consumed yet
		send(&mut actor, "B").await; // parked (in flight, 50ms grace)
		send(&mut actor, "C").await; // queues behind B

		// Do not consume A: B's slow send times out and is dropped, then C is
		// re-parked (channel still full of A).
		pump_slow_send(&mut actor).await;
		assert_eq!(dropped.load(Ordering::Relaxed), 1); // B dropped

		// Now drain A, let C through.
		assert_eq!(payload(&rx.recv().await.unwrap()), "A");
		pump_slow_send(&mut actor).await; // C delivered
		assert_eq!(payload(&rx.recv().await.unwrap()), "C");

		assert_eq!(dropped.load(Ordering::Relaxed), 1); // only B was lost
		assert!(actor.parked.is_empty());
	}

	// A subscriber whose channel closes while a send is parked has its whole
	// queue dropped (and counted) and is unsubscribed.
	#[tokio::test]
	async fn closed_channel_drops_queue_and_unsubscribes() {
		let mut actor = make_actor::<String>();
		let (id, rx, dropped) =
			add_sub(&mut actor, 1, Duration::from_secs(5), 10);

		send(&mut actor, "A").await; // fills channel
		send(&mut actor, "B").await; // parked (in flight)
		send(&mut actor, "C").await; // queues behind B

		drop(rx); // consumer goes away

		pump_slow_send(&mut actor).await; // B's send sees a closed channel

		// B (the in-flight head) + C (queued) are both dropped.
		assert_eq!(dropped.load(Ordering::Relaxed), 2);
		assert!(actor.parked.is_empty());
		assert!(actor.topic_router.get_topic_by_id(&id).is_err());
	}

	// With drops recorded while a message sits buffered, the low-level subscriber
	// surfaces them as a `Lagged` event ahead of that message, and advances its
	// watermark so each burst is reported exactly once (no phantom repeat).
	#[tokio::test]
	async fn subscriber_recv_surfaces_lag_before_messages() {
		use crate::ReceiveEvent;

		let mut actor = make_actor::<String>();
		let (id, rx, dropped) =
			add_sub(&mut actor, 4, Duration::from_secs(5), 10);
		let mut subscriber = Subscriber::new(
			rx,
			actor.unsubscribe_tx.clone(),
			id,
			Arc::clone(&dropped),
		);

		send(&mut actor, "A").await; // buffered, ready to deliver
		dropped.fetch_add(3, Ordering::Relaxed); // simulate 3 backpressure drops

		// Lag is reported first, before the buffered message.
		assert!(matches!(
			subscriber.recv().await,
			Some(ReceiveEvent::Lagged { missed: 3 })
		));
		match subscriber.recv().await {
			| Some(ReceiveEvent::Message((_topic, _meta, payload))) => {
				assert_eq!(payload.as_str(), "A")
			}
			| _ => panic!("expected the buffered message A"),
		}

		// A fresh burst is reported once more; the previous delta is not repeated.
		dropped.fetch_add(2, Ordering::Relaxed);
		send(&mut actor, "B").await;
		assert!(matches!(
			subscriber.recv().await,
			Some(ReceiveEvent::Lagged { missed: 2 })
		));
		match subscriber.recv().await {
			| Some(ReceiveEvent::Message((_topic, _meta, payload))) => {
				assert_eq!(payload.as_str(), "B")
			}
			| _ => panic!("expected the buffered message B"),
		}
	}

	// ---- #49: subscribe-options conflict rule + pattern_options store ----

	fn pattern_key() -> ArcStr {
		TopicPatternPath::try_from(PATTERN)
			.expect("valid literal pattern")
			.mqtt_pattern()
	}

	fn no_local_opts() -> SubscribeOptions {
		SubscribeOptions {
			no_local: true,
			..Default::default()
		}
	}

	fn share_group_opts(group: &str) -> SubscribeOptions {
		SubscribeOptions {
			share_group: Some(sg(group)),
			..Default::default()
		}
	}

	fn sg(name: &str) -> crate::client::share_group::ShareGroup {
		name.parse().expect("valid share group")
	}

	/// Drive `handle_subscribe` for an arbitrary (possibly bound) pattern — the
	/// `PATTERN`-hardcoded `subscribe_with_opts` cannot express `$share/…` or a
	/// bound `{param}` (plan-critic #3).
	async fn subscribe_pattern_with_opts(
		actor: &mut SubscriptionManagerActor<String>,
		pattern: TopicPatternPath,
		opts: SubscribeOptions,
	) -> Result<Subscriber<String>, SubscriptionError> {
		let config = SubscriptionConfig {
			subscribe_options: opts,
			..Default::default()
		};
		let (tx, rx) = oneshot::channel();
		actor.handle_subscribe(pattern, config, tx).await;
		rx.await.expect("subscribe response delivered")
	}

	/// Drive `handle_subscribe` for `PATTERN` with the given options and return
	/// the actor's response.
	async fn subscribe_with_opts(
		actor: &mut SubscriptionManagerActor<String>,
		opts: SubscribeOptions,
	) -> Result<Subscriber<String>, SubscriptionError> {
		let pattern =
			TopicPatternPath::try_from(PATTERN).expect("valid literal pattern");
		let config = SubscriptionConfig {
			subscribe_options: opts,
			..Default::default()
		};
		let (tx, rx) = oneshot::channel();
		actor.handle_subscribe(pattern, config, tx).await;
		rx.await.expect("subscribe response delivered")
	}

	// The establishing subscriber records the pattern's canonical options; a
	// second subscriber with EQUAL options coexists under a single store entry.
	#[cfg_attr(
		feature = "backend-mqtt5",
		ignore = "needs a backend that accepts subscribe while offline; mqtt5 \
		          requires a live connection"
	)]
	#[tokio::test]
	async fn establishing_subscribe_records_options_and_equal_coexists() {
		let (mut actor, _eventloop) = make_actor_v5::<String>();
		let _s1 = subscribe_with_opts(&mut actor, no_local_opts())
			.await
			.expect("first subscribe establishes");
		assert_eq!(
			actor.pattern_options.get(&pattern_key()),
			Some(&no_local_opts())
		);
		let _s2 = subscribe_with_opts(&mut actor, no_local_opts())
			.await
			.expect("equal-options follower coexists");
		assert_eq!(actor.pattern_options.len(), 1);
	}

	// A later subscriber to an active filter with DIFFERENT options is rejected
	// with `OptionsConflict`; the established options are left untouched.
	#[cfg_attr(
		feature = "backend-mqtt5",
		ignore = "needs a backend that accepts subscribe while offline; mqtt5 \
		          requires a live connection"
	)]
	#[tokio::test]
	async fn divergent_options_are_rejected() {
		let (mut actor, _eventloop) = make_actor_v5::<String>();
		let _s1 = subscribe_with_opts(&mut actor, no_local_opts())
			.await
			.expect("first subscribe establishes");
		let err = subscribe_with_opts(&mut actor, SubscribeOptions::default())
			.await
			.expect_err("divergent options must conflict");
		assert!(matches!(err, SubscriptionError::OptionsConflict { .. }));
		assert_eq!(
			actor.pattern_options.get(&pattern_key()),
			Some(&no_local_opts()),
			"the rejected subscribe must not alter the established options"
		);
		assert_eq!(actor.pattern_options.len(), 1);
	}

	// Two different share groups on one filter/one connection cannot coexist:
	// the broker delivers on the bare topic with no group marker, so the router
	// would cross-deliver (DESIGN §4). The dedicated ShareGroupConflict carries
	// both groups; the established options are untouched.
	#[cfg_attr(
		feature = "backend-mqtt5",
		ignore = "needs a backend that accepts subscribe while offline; mqtt5 \
		          requires a live connection"
	)]
	#[tokio::test]
	async fn two_groups_on_one_filter_conflict() {
		let (mut actor, _eventloop) = make_actor_v5::<String>();
		let _s1 = subscribe_with_opts(&mut actor, share_group_opts("a"))
			.await
			.expect("first shared subscribe establishes");
		let err = subscribe_with_opts(&mut actor, share_group_opts("b"))
			.await
			.expect_err("a divergent group must conflict");
		assert!(matches!(
			err,
			SubscriptionError::ShareGroupConflict {
				requested: Some(r),
				established: Some(e),
				..
			} if r == sg("b") && e == sg("a")
		));
		assert_eq!(
			actor.pattern_options.get(&pattern_key()),
			Some(&share_group_opts("a"))
		);
		assert_eq!(actor.pattern_options.len(), 1);
	}

	// Plain-vs-shared on one filter is the same wire fact, both orders.
	#[cfg_attr(
		feature = "backend-mqtt5",
		ignore = "needs a backend that accepts subscribe while offline; mqtt5 \
		          requires a live connection"
	)]
	#[tokio::test]
	async fn plain_vs_shared_on_one_filter_conflict() {
		let (mut actor, _eventloop) = make_actor_v5::<String>();
		let _s1 = subscribe_with_opts(&mut actor, SubscribeOptions::default())
			.await
			.expect("plain subscribe establishes");
		let err = subscribe_with_opts(&mut actor, share_group_opts("a"))
			.await
			.expect_err("shared over plain must conflict");
		assert!(matches!(
			err,
			SubscriptionError::ShareGroupConflict {
				requested: Some(r),
				established: None,
				..
			} if r == sg("a")
		));

		// Reverse order, fresh actor.
		let (mut actor, _eventloop) = make_actor_v5::<String>();
		let _s1 = subscribe_with_opts(&mut actor, share_group_opts("a"))
			.await
			.expect("shared subscribe establishes");
		let err = subscribe_with_opts(&mut actor, SubscribeOptions::default())
			.await
			.expect_err("plain over shared must conflict");
		assert!(matches!(
			err,
			SubscriptionError::ShareGroupConflict {
				requested: None,
				established: Some(e),
				..
			} if e == sg("a")
		));
	}

	// Same group coexists under ONE store entry (dedup coherence, DESIGN §3.3).
	#[cfg_attr(
		feature = "backend-mqtt5",
		ignore = "needs a backend that accepts subscribe while offline; mqtt5 \
		          requires a live connection"
	)]
	#[tokio::test]
	async fn same_group_coexists() {
		let (mut actor, _eventloop) = make_actor_v5::<String>();
		let _s1 = subscribe_with_opts(&mut actor, share_group_opts("workers"))
			.await
			.expect("first shared subscribe establishes");
		let _s2 = subscribe_with_opts(&mut actor, share_group_opts("workers"))
			.await
			.expect("equal-group follower coexists");
		assert_eq!(actor.pattern_options.len(), 1);
	}

	// Same group but divergent knobs is an OptionsConflict, NOT a
	// ShareGroupConflict — the check order (group first, then whole options) is
	// pinned.
	#[cfg_attr(
		feature = "backend-mqtt5",
		ignore = "needs a backend that accepts subscribe while offline; mqtt5 \
		          requires a live connection"
	)]
	#[tokio::test]
	async fn equal_group_different_knobs_is_options_conflict() {
		let (mut actor, _eventloop) = make_actor_v5::<String>();
		let established = SubscribeOptions {
			share_group: Some(sg("workers")),
			..Default::default()
		};
		let divergent = SubscribeOptions {
			share_group: Some(sg("workers")),
			retain_handling:
				crate::client::subscribe_options::RetainHandling::Never,
			..Default::default()
		};
		let _s1 = subscribe_with_opts(&mut actor, established)
			.await
			.expect("first subscribe establishes");
		let err = subscribe_with_opts(&mut actor, divergent)
			.await
			.expect_err("divergent knobs on the same group must conflict");
		assert!(
			matches!(err, SubscriptionError::OptionsConflict { .. }),
			"same group, different knobs => OptionsConflict, got {err:?}"
		);
	}

	// no_local + shared is an MQTT 5 protocol error; rejected before any wire
	// call (reachable on the dead-loop actor — the guard precedes the wire).
	#[tokio::test]
	async fn no_local_on_shared_rejected() {
		let mut actor = make_actor::<String>();
		let opts = SubscribeOptions {
			no_local: true,
			share_group: Some(sg("workers")),
			..Default::default()
		};
		let err = subscribe_with_opts(&mut actor, opts)
			.await
			.expect_err("no_local on a shared subscription must be rejected");
		assert!(matches!(err, SubscriptionError::NoLocalOnShared { .. }));
		assert!(
			actor.pattern_options.is_empty(),
			"a rejected subscribe must not touch the store"
		);
	}

	// A raw `$share/…` pattern subscribes on the wire but never matches locally;
	// reject it and point the user at `.shared(group)` (DESIGN §7).
	#[tokio::test]
	async fn share_prefix_pattern_rejected() {
		let mut actor = make_actor::<String>();
		let pattern = TopicPatternPath::try_from("$share/g/jobs/#")
			.expect("valid literal pattern");
		let err = subscribe_pattern_with_opts(
			&mut actor,
			pattern,
			SubscribeOptions::default(),
		)
		.await
		.expect_err("a raw $share pattern must be rejected");
		assert!(matches!(
			err,
			SubscriptionError::SharePrefixInPattern { .. }
		));
	}

	// A leading `{param}` bound to `$share` renders `$share` as the first
	// segment of the bound pattern — the check is on the bound pattern, so it is
	// caught too (critic finding #7).
	#[tokio::test]
	async fn bound_param_becoming_share_rejected() {
		let mut actor = make_actor::<String>();
		let pattern = TopicPatternPath::try_from("{head}/jobs")
			.expect("valid pattern")
			.bind_parameter("head", "$share")
			.expect("binding a literal segment value is allowed");
		let err = subscribe_pattern_with_opts(
			&mut actor,
			pattern,
			SubscribeOptions::default(),
		)
		.await
		.expect_err("a {param} bound to $share must be rejected");
		assert!(matches!(
			err,
			SubscriptionError::SharePrefixInPattern { .. }
		));
	}

	// DESIGN §5.0 proof: the RPC-shaped entry point (`create_subscription` on a
	// spawned real actor) surfaces the TYPED guard error, not the actor's
	// `SubscribeFailed` flatten. This is the exact path `responder_in` will use.
	#[tokio::test]
	async fn guards_cover_create_subscription_path() {
		let (client, _eventloop) = backend_pair(ProtocolVersion::V5);
		// Keep BOTH the controller (owns shutdown_tx) and the event loop alive
		// for the whole test, or the actor exits and races the command
		// (plan-critic #2).
		let (_controller, handler) = SubscriptionManagerActor::<String>::spawn(
			client,
			NonZeroUsize::new(10).expect("10 is non-zero"),
			10,
			10,
		);
		let pattern =
			TopicPatternPath::try_from(PATTERN).expect("valid pattern");
		let config = SubscriptionConfig {
			subscribe_options: SubscribeOptions {
				no_local: true,
				share_group: Some(sg("workers")),
				..Default::default()
			},
			..Default::default()
		};
		let err = handler
			.create_subscription(pattern, config)
			.await
			.expect_err("no_local+shared must be rejected on the RPC path");
		assert!(
			matches!(err, SubscriptionError::NoLocalOnShared { .. }),
			"the RPC path must see the typed guard error, not a flattened \
			 SubscribeFailed, got {err:?}"
		);
	}

	// The one load-bearing string in Step 3: UNSUBSCRIBE must reuse SUBSCRIBE's
	// wire form. The broker-side effect is not unit-observable (Step 6 broker
	// test), so pin the join's output directly.
	#[test]
	fn wire_form_prefixes_shared_and_borrows_bare() {
		let pattern = pattern_key();
		// Shared entry -> $share/<group>/<bare>.
		assert_eq!(
			wire_form(Some(&share_group_opts("workers")), &pattern),
			"$share/workers/test/topic"
		);
		// Non-shared options -> bare, borrowed (no alloc).
		let plain = wire_form(Some(&no_local_opts()), &pattern);
		assert_eq!(plain, "test/topic");
		assert!(matches!(plain, Cow::Borrowed(_)));
		// Missing entry (invariant breach) -> bare best-effort, borrowed.
		let missing = wire_form(None, &pattern);
		assert_eq!(missing, "test/topic");
		assert!(matches!(missing, Cow::Borrowed(_)));
	}

	// The `$share` prefix is a wire concern only: a shared subscription still
	// routes on the BARE topic (the broker strips the prefix, so PUBLISHes
	// arrive bare). A regression that keyed the router on the wire form would
	// drop this message.
	#[cfg_attr(
		feature = "backend-mqtt5",
		ignore = "needs a backend that accepts subscribe while offline; mqtt5 \
		          requires a live connection"
	)]
	#[tokio::test]
	async fn shared_subscription_routes_on_bare_topic() {
		use crate::ReceiveEvent;

		let (mut actor, _eventloop) = make_actor_v5::<String>();
		let mut subscriber =
			subscribe_with_opts(&mut actor, share_group_opts("workers"))
				.await
				.expect("shared subscribe establishes");
		send(&mut actor, "hello").await;
		match subscriber.recv().await {
			| Some(ReceiveEvent::Message((_topic, _meta, payload))) => {
				assert_eq!(payload.as_str(), "hello")
			}
			| _ => panic!("expected the bare-topic message to be delivered"),
		}
	}

	// The store entry persists while any subscriber remains on the pattern and
	// is removed only when the last one leaves.
	#[tokio::test]
	async fn unsubscribe_removes_store_entry_only_when_pattern_empties() {
		let mut actor = make_actor::<String>();
		let (id1, _rx1, _d1) =
			add_sub(&mut actor, 10, Duration::from_secs(5), 10);
		let (id2, _rx2, _d2) =
			add_sub(&mut actor, 10, Duration::from_secs(5), 10);
		// A shared entry: the unsubscribe join must read it (the `$share/`
		// wire form) without disturbing the remove-once semantics.
		actor
			.pattern_options
			.insert(pattern_key(), share_group_opts("workers"));

		actor.handle_unsubscribe(&id1).await;
		assert!(
			actor.pattern_options.contains_key(&pattern_key()),
			"entry must survive while another subscriber remains"
		);

		actor.handle_unsubscribe(&id2).await;
		assert!(
			!actor.pattern_options.contains_key(&pattern_key()),
			"entry must be removed once the pattern empties"
		);
	}

	// The store/router invariant can be breached only by a bug; when it is,
	// unsubscribe must still take the best-effort bare fallback path and leave
	// the store consistent, without panicking (the `error!` and the bare wire
	// call are by inspection — the dead-loop client makes the wire call error).
	#[tokio::test]
	async fn unsubscribe_missing_store_entry_stays_consistent() {
		let mut actor = make_actor::<String>();
		let (id, _rx, _d) = add_sub(&mut actor, 10, Duration::from_secs(5), 10);
		// Deliberately leave pattern_options empty (breach the invariant).
		assert!(actor.pattern_options.is_empty());

		actor.handle_unsubscribe(&id).await;
		assert!(
			!actor.pattern_options.contains_key(&pattern_key()),
			"pattern must be gone from the store after unsubscribe"
		);
	}

	// Cleanup empties the store, keeping the "keys == active patterns" invariant
	// trivially true at rest.
	#[tokio::test]
	async fn cleanup_clears_store() {
		let mut actor = make_actor::<String>();
		let (_id, _rx, _d) =
			add_sub(&mut actor, 10, Duration::from_secs(5), 10);
		// Shared entry so the cleanup join runs against a populated group.
		actor
			.pattern_options
			.insert(pattern_key(), share_group_opts("workers"));

		actor.cleanup_active_subscriptions().await;
		assert!(actor.pattern_options.is_empty());
	}

	// Reconnect joins the engine's pattern->qos view with the options store and
	// survives a missing entry. Oracle: on a v4 connection a non-default stored
	// option hits the RequiresV5 backstop -> ResubscribeFailed; a defaults
	// regression would instead enqueue on the live v4 channel and return Ok. So
	// the first assertion fails if handle_resubscribe_all ever ignores the store.
	#[cfg_attr(
		feature = "backend-mqtt5",
		ignore = "v4-specific; the mqtt5 backend v0 speaks MQTT 5 only"
	)]
	#[tokio::test]
	async fn resubscribe_feeds_stored_options_not_defaults() {
		let (mut actor, _eventloop) = make_actor_v4_live::<String>();
		let (_id, _rx, _d) =
			add_sub(&mut actor, 10, Duration::from_secs(5), 10);
		actor.pattern_options.insert(pattern_key(), no_local_opts());

		let (tx, rx) = oneshot::channel();
		actor.handle_resubscribe_all(tx).await;
		assert!(
			matches!(
				rx.await.expect("response delivered"),
				Err(SubscriptionError::ResubscribeFailed)
			),
			"a v4 resubscribe with a stored non-default option must fail via \
			 the RequiresV5 backstop — proving the store, not defaults, fed it"
		);

		// Invariant breach (entry gone) must warn-and-default: a plain v4
		// subscribe enqueues on the live channel, so the reconnect succeeds.
		actor.pattern_options.remove(&pattern_key());
		let (tx, rx) = oneshot::channel();
		actor.handle_resubscribe_all(tx).await;
		assert!(rx.await.expect("response delivered").is_ok());
	}

	// DESIGN §6 (unit half): the share group rides the pattern_options store
	// through the reconnect join. A v4-live actor resubscribing a stored shared
	// subscription hits the RequiresV5 backstop → ResubscribeFailed; a
	// regression that dropped the group would resubscribe bare-with-defaults and
	// return Ok.
	#[cfg_attr(
		feature = "backend-mqtt5",
		ignore = "v4-specific; the mqtt5 backend v0 speaks MQTT 5 only"
	)]
	#[tokio::test]
	async fn resubscribe_replays_share_group_from_store() {
		let (mut actor, _eventloop) = make_actor_v4_live::<String>();
		let (_id, _rx, _d) =
			add_sub(&mut actor, 10, Duration::from_secs(5), 10);
		actor
			.pattern_options
			.insert(pattern_key(), share_group_opts("workers"));

		let (tx, rx) = oneshot::channel();
		actor.handle_resubscribe_all(tx).await;
		assert!(
			matches!(
				rx.await.expect("response delivered"),
				Err(SubscriptionError::ResubscribeFailed)
			),
			"a v4 resubscribe with a stored share group must fail via the \
			 RequiresV5 backstop — proving the group rides the store"
		);
	}

	// Write-before-send ordering: when the response send fails (requester dropped
	// its oneshot), the establish's store entry must be removed by the
	// send-failure cleanup, not left as a resurrected ghost.
	#[tokio::test]
	async fn send_failure_cleanup_leaves_no_ghost_entry() {
		let (mut actor, _eventloop) = make_actor_v5::<String>();
		let pattern =
			TopicPatternPath::try_from(PATTERN).expect("valid literal pattern");
		let config = SubscriptionConfig {
			subscribe_options: no_local_opts(),
			..Default::default()
		};
		let (tx, rx) = oneshot::channel();
		drop(rx); // requester gone: the Ok response send will fail
		actor.handle_subscribe(pattern, config, tx).await;
		assert!(
			actor.pattern_options.is_empty(),
			"send-failure cleanup must not leave a ghost store entry"
		);
	}
}
