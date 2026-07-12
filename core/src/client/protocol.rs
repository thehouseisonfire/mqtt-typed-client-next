//! Runtime backend abstraction over the two upstream `rumqttc` protocol stacks.
//!
//! Both MQTT 3.1.1 (`rumqttc`) and MQTT 5 (`rumqttc::v5`) ship in the one crate,
//! so the protocol is a plain runtime enum chosen at connect — no cargo gate, no
//! diamond dependency. The rest of the client talks to [`BackendClient`] /
//! [`BackendEvent`] and never sees a `rumqttc` type directly.

use bytes::Bytes;
use mqtt_topic_engine::QoS;
use tracing::warn;

use super::error::{
	CapabilityError, ConnectionEstablishmentError, MqttClientError,
};
use super::publish_options::PublishPropsWire;
use super::subscribe_options::SubscribeOptions;
use crate::connection_state::DisconnectReasonCode;
use crate::message_meta::{Mqtt5Meta, RawMeta};
use crate::routing::grant::SubReasonCode;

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

/// Who initiated a terminating disconnect. Any protocol-specific detail (the v5
/// reason code) rides [`BackendEvent::Disconnected`], not this enum.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DisconnectInitiator {
	/// The broker sent a DISCONNECT.
	Broker,
	/// We sent a DISCONNECT (via `MqttConnection::shutdown`).
	Client,
}

/// A protocol-neutral event yielded by [`BackendEventLoop::poll`].
///
/// `from_v4`/`from_v5` are pure normalizers — they construct this and never log
/// or touch shared state, which keeps them unit-testable.
///
/// The `Message` variant is larger than the rest (it carries the v5 metadata
/// inline), but exactly one `BackendEvent` exists at a time — it is returned by
/// value from `poll` and immediately consumed in `run`, never collected — so the
/// size disparity the lint guards against does not apply, and boxing would add a
/// per-message allocation on the hot path.
#[allow(clippy::large_enum_variant)]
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
	/// The connection is terminating. `reason_code` is `Some` only for a v5
	/// broker DISCONNECT that carried a reason code.
	Disconnected {
		initiator: DisconnectInitiator,
		reason_code: Option<DisconnectReasonCode>,
	},
	/// A poll that made progress but needs no further handling (ping, ack, a
	/// non-success CONNACK on the Ok path — impossible today, see below — or a
	/// dropped non-UTF-8 v5 message).
	Progress,
	/// A SUBACK was observed. `failures` holds the reason code for each filter
	/// the broker REJECTED (granted filters are dropped by the normalizer — a
	/// grant is not a notice), so an empty list means every filter was granted.
	///
	/// Internal-only (§3a): the SUBACK is not correlatable to the `subscribe()`
	/// that triggered it in 0.4, so this drives a `run`-loop `warn!` rather than
	/// any public per-subscriber event. QoS downgrades are NOT surfaced — that
	/// needs the requested QoS, which only correlation (Track B) can supply.
	SubAckObserved { failures: Vec<SubReasonCode> },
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
	/// Whether the negotiated protocol is MQTT 5.
	///
	/// Gates v5-only features (typed RPC) at their setup point with a typed
	/// [`CapabilityError::RequiresV5`], rather than letting them fail obscurely
	/// on the first v5 property hitting the v4 arm of `publish_raw`.
	pub(crate) fn is_v5(&self) -> bool {
		matches!(self, BackendClient::V5(_))
	}

	/// Publish raw bytes to a concrete topic.
	///
	/// `wire` carries the resolved QoS/retain plus the optional v5 property
	/// block. On a v4 connection a publish that carries any MQTT 5 property is
	/// rejected with a typed [`CapabilityError`] — never silently dropped; the
	/// v5 arm forwards the properties when present.
	pub(crate) async fn publish_raw(
		&self,
		topic: &str,
		payload: Bytes,
		wire: PublishPropsWire,
	) -> Result<(), MqttClientError> {
		let PublishPropsWire { qos, retain, v5 } = wire;
		match self {
			| BackendClient::V4(client) => {
				// A v5 property on a v4 connection is a hard capability error,
				// never a silent drop.
				if v5.is_some() {
					return Err(CapabilityError::RequiresV5 {
						feature: "MQTT 5 publish properties",
					}
					.into());
				}
				client
					.publish(topic, qos.to_rumqttc(), retain, payload)
					.await
					.map_err(MqttClientError::from_backend_client_error)
			}
			| BackendClient::V5(client) => match v5 {
				| Some(props) => client
					.publish_bytes_with_properties(
						topic,
						qos.to_rumqttc_v5(),
						retain,
						payload,
						props,
					)
					.await
					.map_err(MqttClientError::from_backend_v5_client_error),
				| None => client
					.publish_bytes(topic, qos.to_rumqttc_v5(), retain, payload)
					.await
					.map_err(MqttClientError::from_backend_v5_client_error),
			},
		}
	}

	/// Subscribe to a single topic filter.
	///
	/// The v5 arm builds its [`Filter`](rumqttc::v5::mqttbytes::v5::Filter) from
	/// `options` (FOUNDATION §6c). `qos` stays a separate argument because it is
	/// the one subscribe knob the routing engine persists for reconnect — see
	/// [`SubscribeOptions`]. On a v4 connection any non-default MQTT 5 subscribe
	/// option is a hard capability error, never a silent drop — the unbypassable
	/// backstop mirroring `publish_raw`; every subscribe path (initial,
	/// qos-raise, resubscribe) flows through here.
	pub(crate) async fn subscribe_raw(
		&self,
		topic: &str,
		qos: QoS,
		options: &SubscribeOptions,
	) -> Result<(), MqttClientError> {
		match self {
			| BackendClient::V4(client) => {
				if options.requires_v5() {
					return Err(CapabilityError::RequiresV5 {
						feature: options.requires_v5_feature(),
					}
					.into());
				}
				client
					.subscribe(topic, qos.to_rumqttc())
					.await
					.map_err(MqttClientError::from_backend_client_error)
			}
			| BackendClient::V5(client) => {
				let filter = options.build_v5_filter(topic, qos);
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
			| BackendEventLoop::V5(event_loop) => {
				match event_loop.poll().await {
					| Ok(ev) => Ok(BackendEvent::from_v5(ev)),
					// A v5 broker DISCONNECT does NOT arrive as
					// `Ok(Incoming(Disconnect))` — the state machine turns it
					// into `ServerDisconnect` on the poll ERROR path. A
					// non-recoverable reason (auth, takeover, capability, our-fault
					// protocol errors) terminates the loop gracefully with the
					// code; a recoverable one (`reason_code` is Copy, so the guard
					// doesn't consume the error) falls through to the `Err` arm so
					// `run` backs off and reconnects, as for any dropped link.
					| Err(rumqttc::v5::ConnectionError::MqttState(
						rumqttc::v5::StateError::ServerDisconnect {
							reason_code,
							..
						},
					)) if !DisconnectReasonCode::from_v5(reason_code)
						.is_recoverable() =>
					{
						Ok(BackendEvent::Disconnected {
							initiator: DisconnectInitiator::Broker,
							reason_code: Some(DisconnectReasonCode::from_v5(
								reason_code,
							)),
						})
					}
					| Err(e) => Err(BackendPollError::V5(e)),
				}
			}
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
					v5: None,
				},
			},
			| Event::Incoming(Packet::Disconnect) => {
				// v4 carries no disconnect reason code.
				BackendEvent::Disconnected {
					initiator: DisconnectInitiator::Broker,
					reason_code: None,
				}
			}
			| Event::Outgoing(Outgoing::Disconnect) => {
				BackendEvent::Disconnected {
					initiator: DisconnectInitiator::Client,
					reason_code: None,
				}
			}
			| Event::Incoming(Packet::SubAck(ack)) => {
				BackendEvent::SubAckObserved {
					failures: ack
						.return_codes
						.into_iter()
						.filter_map(SubReasonCode::from_v4)
						.collect(),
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
							v5: p.properties.map(Mqtt5Meta::from_v5_properties),
						},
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
			// A real v5 broker DISCONNECT never reaches here as an Ok event — it
			// surfaces on the poll ERROR path (handled in `poll`). An
			// `Ok(Incoming(Disconnect))` can only be a stale packet replayed from
			// the state buffer after a reconnect, so ignore it rather than tear
			// down a freshly re-established connection.
			| Event::Incoming(Packet::Disconnect(_)) => BackendEvent::Progress,
			| Event::Outgoing(Outgoing::Disconnect) => {
				BackendEvent::Disconnected {
					initiator: DisconnectInitiator::Client,
					reason_code: None,
				}
			}
			| Event::Incoming(Packet::SubAck(ack)) => {
				BackendEvent::SubAckObserved {
					failures: ack
						.return_codes
						.into_iter()
						.filter_map(SubReasonCode::from_v5)
						.collect(),
				}
			}
			| _ => BackendEvent::Progress,
		}
	}
}

#[cfg(test)]
mod tests {
	use bytes::Bytes;
	use mqtt_topic_engine::QoS;
	use rumqttc::{AsyncClient, MqttOptions};

	use super::{BackendClient, BackendEvent};
	use crate::client::error::{CapabilityError, MqttClientError};
	use crate::client::publish_options::{PublishOptions, PublishPropsWire};
	use crate::client::subscribe_options::{RetainHandling, SubscribeOptions};
	use crate::routing::grant::SubReasonCode;

	/// A v4 client paired with its event loop. The loop is never polled but MUST
	/// be kept alive by the caller: it owns the request-channel receiver, so
	/// dropping it closes the channel and every `publish` then fails with
	/// `RequestChannelClosed`.
	fn v4_client() -> (BackendClient, rumqttc::EventLoop) {
		let (client, eventloop) =
			AsyncClient::new(MqttOptions::new("test", "localhost", 1883), 10);
		(BackendClient::V4(client), eventloop)
	}

	#[tokio::test]
	async fn v4_publish_with_v5_property_is_capability_error() {
		let (client, _eventloop) = v4_client();
		let wire = PublishOptions::builder()
			.content_type("application/json")
			.build()
			.into_wire(QoS::AtMostOnce, false);
		let err = client
			.publish_raw("t", Bytes::from_static(b"x"), wire)
			.await
			.expect_err("a v5 property on a v4 connection must be rejected");
		assert!(matches!(
			err,
			MqttClientError::Capability(CapabilityError::RequiresV5 { .. })
		));
	}

	#[tokio::test]
	async fn v4_plain_publish_enqueues() {
		let (client, _eventloop) = v4_client();
		let wire = PublishPropsWire::plain(QoS::AtMostOnce, false);
		client
			.publish_raw("t", Bytes::from_static(b"x"), wire)
			.await
			.expect("a qos/retain-only publish is v4-legal and enqueues");
	}

	#[tokio::test]
	async fn v4_subscribe_with_v5_option_is_capability_error() {
		let (client, _eventloop) = v4_client();
		let options = SubscribeOptions {
			retain_handling: RetainHandling::Never,
			..Default::default()
		};
		let err = client
			.subscribe_raw("t/+", QoS::AtLeastOnce, &options)
			.await
			.expect_err(
				"a v5 subscribe option on a v4 connection must be rejected",
			);
		assert!(matches!(
			err,
			MqttClientError::Capability(CapabilityError::RequiresV5 { .. })
		));
	}

	#[tokio::test]
	async fn v4_subscribe_with_share_group_is_capability_error() {
		let (client, _eventloop) = v4_client();
		let options = SubscribeOptions {
			share_group: Some("workers".parse().unwrap()),
			..Default::default()
		};
		let err = client
			.subscribe_raw("t/+", QoS::AtLeastOnce, &options)
			.await
			.expect_err("a shared subscription on a v4 connection is rejected");
		match err {
			| MqttClientError::Capability(CapabilityError::RequiresV5 {
				feature,
			}) => assert!(
				feature.contains("$share"),
				"the feature label must name $share, got {feature:?}"
			),
			| other => panic!("expected RequiresV5, got {other:?}"),
		}
	}

	#[tokio::test]
	async fn v4_default_subscribe_enqueues() {
		let (client, _eventloop) = v4_client();
		client
			.subscribe_raw(
				"t/+",
				QoS::AtLeastOnce,
				&SubscribeOptions::default(),
			)
			.await
			.expect("a default-options subscribe is v4-legal and enqueues");
	}

	fn failures(ev: BackendEvent) -> Vec<SubReasonCode> {
		match ev {
			| BackendEvent::SubAckObserved { failures } => failures,
			| _ => panic!("expected a SubAckObserved event"),
		}
	}

	#[test]
	fn v4_suback_surfaces_only_failures() {
		use rumqttc::{Event, Packet, SubAck, SubscribeReasonCode};
		let mixed = Event::Incoming(Packet::SubAck(SubAck::new(
			1,
			vec![
				SubscribeReasonCode::Success(rumqttc::QoS::AtLeastOnce),
				SubscribeReasonCode::Failure,
			],
		)));
		assert_eq!(
			failures(BackendEvent::from_v4(mixed)),
			vec![SubReasonCode::UnspecifiedError]
		);

		let all_ok = Event::Incoming(Packet::SubAck(SubAck::new(
			2,
			vec![SubscribeReasonCode::Success(rumqttc::QoS::AtMostOnce)],
		)));
		assert!(failures(BackendEvent::from_v4(all_ok)).is_empty());
	}

	#[test]
	fn v5_suback_surfaces_only_failures() {
		use rumqttc::v5::Event;
		use rumqttc::v5::mqttbytes::v5::{Packet, SubAck, SubscribeReasonCode};
		let mixed = Event::Incoming(Packet::SubAck(SubAck {
			pkid: 1,
			return_codes: vec![
				SubscribeReasonCode::Success(
					rumqttc::v5::mqttbytes::QoS::AtMostOnce,
				),
				SubscribeReasonCode::NotAuthorized,
			],
			properties: None,
		}));
		assert_eq!(
			failures(BackendEvent::from_v5(mixed)),
			vec![SubReasonCode::NotAuthorized]
		);

		let all_ok = Event::Incoming(Packet::SubAck(SubAck {
			pkid: 2,
			return_codes: vec![SubscribeReasonCode::Success(
				rumqttc::v5::mqttbytes::QoS::ExactlyOnce,
			)],
			properties: None,
		}));
		assert!(failures(BackendEvent::from_v5(all_ok)).is_empty());
	}
}
