//! Runtime backend abstraction over the two upstream `rumqttc` protocol stacks.
//!
//! Both MQTT 3.1.1 (`rumqttc`) and MQTT 5 (`rumqttc::v5`) ship in the one crate,
//! so the protocol is a plain runtime enum chosen at connect — no cargo gate, no
//! diamond dependency. The rest of the client talks to [`BackendClient`] /
//! [`BackendEvent`] and never sees a `rumqttc` type directly.

use bytes::Bytes;
use mqtt_topic_engine::QoS;
use tracing::warn;

use super::error::{ConnectionEstablishmentError, MqttClientError};
use crate::message_meta::RawMeta;

/// The connected client, dispatching each operation to whichever protocol was
/// negotiated at connect.
///
/// `Clone` + `Debug` are load-bearing: `MqttClient` derives both and
/// `get_publisher` clones the backend client; both `rumqttc` clients are cheap
/// to clone (channel handles).
#[derive(Clone, Debug)]
pub(crate) enum BackendClient {
	V4(rumqttc::AsyncClient),
	V5(rumqttc::v5::AsyncClient),
	// RESERVED (Track B): a third `Tracked(..)` arm lands behind a
	// `backend-tracked` feature, filling the addressable-ack slots — additive,
	// no semver cost on this internal enum.
}

/// The event-loop half, owned and polled by the run task.
///
/// The variants differ in size (the v4 event loop is larger), but there is
/// exactly ONE `BackendEventLoop` per connection and it is moved straight into
/// its own task — never collected — so the memory the lint guards against does
/// not apply, and boxing would add an allocation plus a deref on every poll.
#[allow(clippy::large_enum_variant)]
pub(crate) enum BackendEventLoop {
	V4(rumqttc::EventLoop),
	V5(rumqttc::v5::EventLoop),
}

/// Who initiated a terminating disconnect.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DisconnectInitiator {
	/// The broker sent a DISCONNECT. Step 2.5 (M4) widens this to carry the v5
	/// disconnect reason code.
	Broker,
	/// We sent a DISCONNECT (via `MqttConnection::shutdown`).
	Client,
}

/// A protocol-neutral event yielded by [`BackendEventLoop::poll`].
///
/// `from_v4`/`from_v5` are pure normalizers — they construct this and never log
/// or touch shared state, which keeps them unit-testable.
pub(crate) enum BackendEvent {
	/// A CONNACK carrying a success code (bootstrap or reconnect).
	Connected {
		/// Broker resumed a prior session rather than starting clean.
		session_present: bool,
	},
	/// An inbound application message.
	Message {
		topic: String,
		payload: Bytes,
		meta: RawMeta,
	},
	/// The connection is terminating.
	Disconnected { initiator: DisconnectInitiator },
	/// A poll that made progress but needs no further handling (ping, ack, a
	/// non-success CONNACK on the Ok path — impossible today, see below — or a
	/// dropped non-UTF-8 v5 message).
	Progress,
	// RESERVED (Track B): `AckNotice(..)` lands here additively with the
	// tracked-notice backend.
}

/// A poll error that PRESERVES the protocol-typed connection error, so
/// `establish_connection` can recover a broker-rejection reason code instead of
/// flattening it into an opaque `BackendError` (see PLAN_0.4 B2).
pub(crate) enum BackendPollError {
	V4(rumqttc::ConnectionError),
	V5(rumqttc::v5::ConnectionError),
}

impl BackendPollError {
	/// Classify the poll error into an establishment error, recovering the
	/// broker reason code on the `ConnectionRefused` path.
	pub(crate) fn into_establishment_error(
		self,
	) -> ConnectionEstablishmentError {
		match self {
			| BackendPollError::V4(e) => {
				ConnectionEstablishmentError::from_backend(e)
			}
			| BackendPollError::V5(e) => {
				ConnectionEstablishmentError::from_backend_v5(e)
			}
		}
	}
}

impl std::fmt::Display for BackendPollError {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self {
			| BackendPollError::V4(e) => write!(f, "{e}"),
			| BackendPollError::V5(e) => write!(f, "{e}"),
		}
	}
}

impl BackendClient {
	/// Publish raw bytes to a concrete topic.
	///
	/// Interim signature (Step 1): the v5 arm sends empty properties. Step 3
	/// widens this to carry a `PublishOptions`-derived property set plus the
	/// capability check.
	pub(crate) async fn publish_raw(
		&self,
		topic: &str,
		qos: QoS,
		retain: bool,
		payload: Bytes,
	) -> Result<(), MqttClientError> {
		match self {
			| BackendClient::V4(client) => client
				.publish(topic, qos.to_rumqttc(), retain, payload)
				.await
				.map_err(MqttClientError::from_backend_client_error),
			| BackendClient::V5(client) => client
				.publish_bytes(topic, qos.to_rumqttc_v5(), retain, payload)
				.await
				.map_err(MqttClientError::from_backend_v5_client_error),
		}
	}

	/// Subscribe to a single topic filter.
	///
	/// Interim signature (Step 1): only `qos`. Step 4 widens this to a
	/// `SubscribeOptions` so the v5 arm can set per-filter knobs. The v5 arm
	/// already routes through `subscribe_many` with a hand-built `Filter` (not
	/// `subscribe`), so turning a knob on later is a pure additive branch.
	pub(crate) async fn subscribe_raw(
		&self,
		topic: &str,
		qos: QoS,
	) -> Result<(), MqttClientError> {
		match self {
			| BackendClient::V4(client) => client
				.subscribe(topic, qos.to_rumqttc())
				.await
				.map_err(MqttClientError::from_backend_client_error),
			| BackendClient::V5(client) => {
				let filter = rumqttc::v5::mqttbytes::v5::Filter::new(
					topic.to_string(),
					qos.to_rumqttc_v5(),
				);
				client
					.subscribe_many(std::iter::once(filter))
					.await
					.map_err(MqttClientError::from_backend_v5_client_error)
			}
		}
	}

	pub(crate) async fn unsubscribe(
		&self,
		topic: &str,
	) -> Result<(), MqttClientError> {
		match self {
			| BackendClient::V4(client) => client
				.unsubscribe(topic)
				.await
				.map_err(MqttClientError::from_backend_client_error),
			| BackendClient::V5(client) => client
				.unsubscribe(topic)
				.await
				.map_err(MqttClientError::from_backend_v5_client_error),
		}
	}

	pub(crate) async fn disconnect(&self) -> Result<(), MqttClientError> {
		match self {
			| BackendClient::V4(client) => client
				.disconnect()
				.await
				.map_err(MqttClientError::from_backend_client_error),
			| BackendClient::V5(client) => client
				.disconnect()
				.await
				.map_err(MqttClientError::from_backend_v5_client_error),
		}
	}
}

impl BackendEventLoop {
	pub(crate) async fn poll(
		&mut self,
	) -> Result<BackendEvent, BackendPollError> {
		match self {
			| BackendEventLoop::V4(event_loop) => event_loop
				.poll()
				.await
				.map(BackendEvent::from_v4)
				.map_err(BackendPollError::V4),
			| BackendEventLoop::V5(event_loop) => event_loop
				.poll()
				.await
				.map(BackendEvent::from_v5)
				.map_err(BackendPollError::V5),
		}
	}
}

impl BackendEvent {
	fn from_v4(ev: rumqttc::Event) -> Self {
		use rumqttc::{ConnectReturnCode, Event, Outgoing, Packet};
		match ev {
			| Event::Incoming(Packet::ConnAck(ack))
				if ack.code == ConnectReturnCode::Success =>
			{
				BackendEvent::Connected {
					session_present: ack.session_present,
				}
			}
			| Event::Incoming(Packet::Publish(p)) => BackendEvent::Message {
				topic: p.topic,
				payload: p.payload,
				meta: RawMeta {
					qos: p.qos.into(),
					retain: p.retain,
					dup: p.dup,
				},
			},
			| Event::Incoming(Packet::Disconnect) => {
				BackendEvent::Disconnected {
					initiator: DisconnectInitiator::Broker,
				}
			}
			| Event::Outgoing(Outgoing::Disconnect) => {
				BackendEvent::Disconnected {
					initiator: DisconnectInitiator::Client,
				}
			}
			// Everything else (ping, acks, and — impossibly — a non-success
			// CONNACK on the Ok path) is progress. A real rejection arrives as a
			// poll `Err(ConnectionRefused)`, handled by `into_establishment_error`.
			| _ => BackendEvent::Progress,
		}
	}

	fn from_v5(ev: rumqttc::v5::Event) -> Self {
		use rumqttc::Outgoing;
		use rumqttc::v5::Event;
		use rumqttc::v5::mqttbytes::v5::{ConnectReturnCode, Packet};
		match ev {
			| Event::Incoming(Packet::ConnAck(ack))
				if ack.code == ConnectReturnCode::Success =>
			{
				BackendEvent::Connected {
					session_present: ack.session_present,
				}
			}
			| Event::Incoming(Packet::Publish(p)) => {
				// v5 delivers the topic as raw `Bytes`; the whole downstream
				// pipeline is `String`/`ArcStr`. Validate UTF-8 exactly once
				// here — the single v5 inbound-topic gate — and DROP + `warn!`
				// on a spec-violating broker rather than panic or corrupt.
				match String::from_utf8(p.topic.to_vec()) {
					| Ok(topic) => BackendEvent::Message {
						topic,
						payload: p.payload,
						meta: RawMeta {
							qos: p.qos.into(),
							retain: p.retain,
							dup: p.dup,
						},
						// TODO(Step 2.3): carry `p.properties` into `RawMeta.v5`.
					},
					| Err(_) => {
						warn!(
							"dropping MQTT 5 message with a non-UTF-8 topic \
							 (spec violation)"
						);
						BackendEvent::Progress
					}
				}
			}
			| Event::Incoming(Packet::Disconnect(_)) => {
				// TODO(Step 2.5, M4): carry `d.reason_code` on the initiator.
				BackendEvent::Disconnected {
					initiator: DisconnectInitiator::Broker,
				}
			}
			| Event::Outgoing(Outgoing::Disconnect) => {
				BackendEvent::Disconnected {
					initiator: DisconnectInitiator::Client,
				}
			}
			| _ => BackendEvent::Progress,
		}
	}
}
