//! The mqtt5 backend seam: a push-to-pull adapter.
//!
//! The other two backends hand over an event loop. This one has none to hand
//! over, so the adapter manufactures the pull side: every source of events —
//! subscription callbacks, connection-state callbacks, and a liveness watchdog —
//! feeds one unbounded channel, and [`MqttEventSource::poll`] drains it.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use ::mqtt5::ConnectionEvent;
use ::mqtt5::MqttClient;
use ::mqtt5::types::{
	Message, PublishOptions, RetainHandling as BackendRetain,
	SubscribeOptions as BackendSubOpts,
};
use bytes::Bytes;
use mqtt_topic_engine::QoS;
use tokio::sync::mpsc;
use tracing::warn;

use super::error::{PollError, client_error};
use super::meta::raw_meta;
use super::options::lower;
use super::qos::to_backend;
use crate::backend::{
	BackendEvent, Capabilities, DisconnectInitiator, MqttBackend,
	MqttBackendFactory, MqttEventSource, Support, UnsupportedReason,
};
use crate::client::connection_options::ConnectionOptions;
use crate::client::error::{CapabilityError, MqttClientError};
use crate::client::publish_options::PublishPropsWire;
use crate::client::subscribe_options::{RetainHandling, SubscribeOptions};

/// How often the watchdog samples liveness. See [`BackendEvents`] for why a
/// watchdog exists at all and what this interval costs.
const LIVENESS_POLL: Duration = Duration::from_millis(250);

type EventTx = mpsc::UnboundedSender<Result<BackendEvent, PollError>>;
type EventRx = mpsc::UnboundedReceiver<Result<BackendEvent, PollError>>;

/// The connected-client half.
///
/// Holds the event sender because THIS is where subscription callbacks are
/// registered: `subscribe_raw` closes over a clone of it.
#[derive(Clone)]
pub(crate) struct BackendClient {
	client: MqttClient,
	events: EventTx,
}

// `MqttClient` is `Clone` but not `Debug`, and the trait needs both — the
// handle is a field of four types that derive `Debug`.
impl std::fmt::Debug for BackendClient {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.debug_struct("BackendClient").finish_non_exhaustive()
	}
}

/// The event-loop half: the receiving end of the channel everything feeds.
///
/// ## The disconnect problem, which is why this PoC exists
///
/// mqtt5 emits **no event** when a connection drops unexpectedly, when the
/// broker sends DISCONNECT, or when keepalive times out (upstream issue #123):
/// its reader task stores `false` into an `AtomicBool` and returns. The only
/// observable is `is_connected()`. So `Disconnected` here is *synthesized* by a
/// watchdog sampling that flag every [`LIVENESS_POLL`].
///
/// What that costs, stated plainly:
///
/// - **Latency.** Up to one poll interval between the drop and the event.
/// - **No initiator.** A broker DISCONNECT and a dead socket are the same
///   observation, so the watchdog always reports [`DisconnectInitiator::Broker`]
///   — "not us" is the only honest reading of a flag that merely went false. A
///   client-initiated disconnect does NOT come from here; `disconnect()` emits
///   it directly, before the flag flips.
/// - **No reason code, ever.** They log the broker's reason code and discard it,
///   so `reason_code` is unconditionally `None` on this backend.
/// - **A flap shorter than the interval is invisible.** Down-and-up inside one
///   period reads as continuously connected.
///
/// This is the PoC's central finding: the signal is *obtainable* but strictly
/// worse than either rumqttc backend's, and no amount of adapter cleverness
/// fixes it from outside — the information exists inside their reader task and
/// does not reach the public surface.
pub(crate) struct BackendEvents {
	rx: EventRx,
	/// `Some` until the first [`MqttEventSource::poll`] performs the CONNECT.
	pending: Option<PendingConnect>,
	/// Aborts the watchdog when the event source is dropped, so a dropped
	/// connection does not leave a task sampling a client nobody holds.
	_guard: Option<TaskGuard>,
}

/// Everything the deferred CONNECT needs.
///
/// The work is deferred to the first `poll` rather than done in
/// `Factory::connect`, and that is a correctness point, not a style one: the
/// factory method is SYNCHRONOUS, so spawning there would silently require an
/// ambient tokio runtime at a call site that promises none — every other
/// backend's `connect` is pure. `poll` is `async`, so it can do the work
/// honestly. (Found by unit tests that build options through the factory
/// outside a runtime.)
struct PendingConnect {
	client: MqttClient,
	address: String,
	events: EventTx,
	connected: Arc<AtomicBool>,
}

/// Aborts the background tasks when the event source is dropped, so a dropped
/// connection does not leave a watchdog sampling a client nobody holds.
struct TaskGuard(Vec<tokio::task::JoinHandle<()>>);

impl Drop for TaskGuard {
	fn drop(&mut self) {
		for handle in &self.0 {
			handle.abort();
		}
	}
}

impl MqttBackend for BackendClient {
	type Error = MqttClientError;

	/// v0 reports the MQTT 5 wire axes it actually forwards and nothing else.
	///
	/// Both ack axes are absent deliberately: v0 subscribes through the
	/// auto-acknowledging path. On this backend that also costs a payload copy,
	/// because zero-copy is reachable only through the deferred-ack API
	/// (upstream #108 was refused) — the one place where our two supposedly
	/// orthogonal axes are coupled.
	fn static_capabilities() -> Capabilities {
		Capabilities {
			publish_properties: Support::Supported,
			subscribe_options: Support::Supported,
			// NOT supported in v0, and this must agree with the backstop in
			// `subscribe_raw`: mqtt5 would accept a `$share/...` filter string
			// verbatim, but nothing here has proven that their matcher then
			// delivers on the bare topic, and a subscription to a literal
			// `$share/...` topic is worse than a refusal.
			shared_subscriptions: Support::Unsupported {
				reason: UnsupportedReason::NotImplementedByBackend,
			},
			..Capabilities::none(UnsupportedReason::NotImplementedByBackend)
		}
	}

	async fn publish_raw(
		&self,
		topic: &str,
		payload: Bytes,
		wire: PublishPropsWire,
	) -> Result<(), MqttClientError> {
		let PublishPropsWire { qos, retain, v5 } = wire;
		let mut options = PublishOptions {
			qos: to_backend(qos),
			retain,
			..PublishOptions::default()
		};
		if let Some(props) = v5 {
			let target = &mut options.properties;
			target.payload_format_indicator =
				props.payload_format.to_indicator().map(|byte| byte != 0);
			target.message_expiry_interval = props
				.message_expiry
				.map(|d| u32::try_from(d.as_secs()).unwrap_or(u32::MAX));
			target.response_topic = props.response_topic;
			target.correlation_data = props.correlation_data;
			target.user_properties = props.user_properties;
			target.content_type = props.content_type;
			// `topic_alias` is deliberately dropped: mqtt5 owns alias
			// assignment internally and its `PublishProperties` does not accept
			// one. An alias is a wire optimisation with no semantic effect, so
			// dropping it changes nothing observable — unlike dropping, say, a
			// correlation id, which is why this is a comment and not an error.
		}
		// `payload.to_vec()`: their publish takes `impl Into<Vec<u8>>` with no
		// `Bytes` entry point, so the outbound copy is unavoidable from here.
		self.client
			.publish_with_options(topic, payload.to_vec(), options)
			.await
			.map(|_| ())
			.map_err(client_error)
	}

	async fn subscribe_raw(
		&self,
		topic: &str,
		qos: QoS,
		options: &SubscribeOptions,
	) -> Result<(), MqttClientError> {
		if options.share_group.is_some() {
			// $share is a wire-filter prefix, which their API would accept
			// verbatim — but v0 has not proven their shared-subscription path,
			// and silently subscribing to a literal `$share/...` topic would be
			// worse than refusing.
			return Err(CapabilityError::RequiresV5 {
				feature: "shared subscriptions on the mqtt5 backend (v0)",
			}
			.into());
		}

		let backend_options = BackendSubOpts {
			qos: to_backend(qos),
			no_local: options.no_local,
			retain_as_published: options.retain_as_published,
			retain_handling: retain_handling(options.retain_handling),
			subscription_identifier: None,
		};

		// THE BRIDGE. Their callback runs on a dispatch worker task, not on the
		// reader, so a slow send here cannot stall the connection's acks — but
		// the channel is unbounded on purpose: a bounded one would need to
		// block or drop inside a `Fn`, and dropping an inbound message to
		// preserve a queue bound is the wrong trade for a client whose whole
		// promise is typed delivery.
		let events = self.events.clone();
		self.client
			.subscribe_with_options(topic, backend_options, move |message| {
				let _ = events.send(Ok(message_event(message)));
			})
			.await
			.map(|_| ())
			.map_err(client_error)
	}

	async fn unsubscribe(&self, topic: &str) -> Result<(), MqttClientError> {
		self.client.unsubscribe(topic).await.map_err(client_error)
	}

	async fn disconnect(&self) -> Result<(), MqttClientError> {
		// Emitted here rather than left to the watchdog: this is the one
		// disconnect whose initiator we know for certain, and saying so beats
		// waiting up to a poll interval to report it as the broker's doing.
		let _ = self.events.send(Ok(BackendEvent::Disconnected {
			initiator: DisconnectInitiator::Client,
			reason_code: None,
		}));
		self.client.disconnect().await.map_err(client_error)
	}
}

fn retain_handling(handling: RetainHandling) -> BackendRetain {
	match handling {
		| RetainHandling::OnEverySubscribe => BackendRetain::SendAtSubscribe,
		| RetainHandling::OnNewSubscribe => BackendRetain::SendIfNew,
		| RetainHandling::Never => BackendRetain::DontSend,
	}
}

fn message_event(message: Message) -> BackendEvent {
	let meta = raw_meta(&message);
	BackendEvent::Message {
		topic: message.topic,
		// Their `Message` owns a `Vec<u8>` (they copy it out of the packet), so
		// this is a move, not a second copy. The copy already happened upstream
		// and is only avoidable through the deferred-ack path.
		payload: Bytes::from(message.payload),
		meta,
	}
}

impl MqttEventSource for BackendEvents {
	type Error = PollError;

	async fn poll(&mut self) -> Result<BackendEvent, PollError> {
		if let Some(pending) = self.pending.take() {
			let PendingConnect {
				client,
				address,
				events,
				connected,
			} = pending;
			register_connection_events(
				&client,
				events.clone(),
				Arc::clone(&connected),
			)
			.await?;
			client.connect(&address).await.map_err(PollError::from)?;
			self._guard = Some(TaskGuard(vec![tokio::spawn(watch_liveness(
				client, events, connected,
			))]));
		}

		match self.rx.recv().await {
			| Some(event) => event,
			// Every sender is gone: the client handle, the callbacks and the
			// watchdog all dropped. Nothing further can arrive, and reporting
			// `Progress` forever would spin the run loop.
			| None => Ok(BackendEvent::Disconnected {
				initiator: DisconnectInitiator::Client,
				reason_code: None,
			}),
		}
	}
}

pub(crate) struct Factory;

impl MqttBackendFactory for Factory {
	type Client = BackendClient;
	type Events = BackendEvents;

	/// Builds both halves WITHOUT connecting, because the trait is synchronous
	/// and mqtt5's connect is not.
	///
	/// The real CONNECT runs in a spawned task whose outcome arrives as the
	/// first event: `Connected` from their connection-event callback, or an
	/// error pushed into the same channel. `establish_connection` already waits
	/// for exactly that, so the asynchrony is absorbed here rather than leaking
	/// into the seam.
	///
	/// `capacity` is ignored: their inbound path is unbounded and exposes no
	/// depth to set (DESIGN §6 #5).
	fn connect(
		options: &ConnectionOptions,
		_capacity: usize,
	) -> Result<(Self::Client, Self::Events), MqttClientError> {
		let lowered = lower(options)?;
		let client = MqttClient::with_options(lowered.options);
		let (tx, rx) = mpsc::unbounded_channel();
		let connected = Arc::new(AtomicBool::new(false));

		Ok((
			BackendClient {
				client: client.clone(),
				events: tx.clone(),
			},
			BackendEvents {
				rx,
				pending: Some(PendingConnect {
					client,
					address: lowered.address,
					events: tx,
					connected,
				}),
				_guard: None,
			},
		))
	}
}

/// Installs the connection-event callback.
///
/// Must run BEFORE the CONNECT: their `Connected` fires from inside the CONNACK
/// path, so a callback installed afterwards would miss the very event
/// `establish_connection` is waiting for.
async fn register_connection_events(
	client: &MqttClient,
	events: EventTx,
	connected: Arc<AtomicBool>,
) -> Result<(), PollError> {
	client
		.on_connection_event(move |event| match event {
			| ConnectionEvent::Connected {
				session_present, ..
			} => {
				connected.store(true, Ordering::SeqCst);
				let _ = events
					.send(Ok(BackendEvent::Connected { session_present }));
			}
			// Their `Disconnected` fires only for a client-initiated
			// `disconnect()` and one custom-TLS connect failure, neither of
			// which reaches us here: the first is emitted by our own
			// `disconnect()`, the second cannot happen without TLS. Everything
			// else — dropped socket, broker DISCONNECT, keepalive timeout — is
			// the watchdog's job.
			| _ => {}
		})
		.await
		.map_err(PollError::from)
}

/// Samples `is_connected()` and synthesizes the disconnect their API never
/// reports. See [`BackendEvents`] for what this can and cannot see.
async fn watch_liveness(
	client: MqttClient,
	events: EventTx,
	connected: Arc<AtomicBool>,
) {
	loop {
		tokio::time::sleep(LIVENESS_POLL).await;
		let live = client.is_connected().await;
		let was_live = connected.load(Ordering::SeqCst);
		if was_live && !live {
			warn!(
				"mqtt5 backend: connection lost; synthesized from a liveness \
				 poll because the backend emits no disconnect event"
			);
			connected.store(false, Ordering::SeqCst);
			let _ = events.send(Ok(BackendEvent::Disconnected {
				initiator: DisconnectInitiator::Broker,
				reason_code: None,
			}));
			return;
		}
		if events.is_closed() {
			return;
		}
	}
}
