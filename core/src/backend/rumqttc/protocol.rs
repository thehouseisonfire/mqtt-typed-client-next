//! The upstream `rumqttc` backend: a runtime enum over the crate's two protocol
//! stacks.
//!
//! Both MQTT 3.1.1 (`::rumqttc`) and MQTT 5 (`::rumqttc::v5`) ship in the one
//! crate, so the protocol is a plain runtime enum chosen at connect — no cargo
//! gate, no diamond dependency. This module implements the
//! [`MqttBackend`]/[`MqttEventSource`]/[`MqttBackendFactory`] seam for it.

use std::time::Duration;

use bytes::Bytes;
use mqtt_topic_engine::QoS;
use rumqttc::v5::mqttbytes::v5::{
	Filter, PublishProperties, RetainForwardRule,
};
use tracing::warn;

use super::disconnect::disconnect_reason_v5;
use super::error::{
	client_error_v4, client_error_v5, establishment_error_v4,
	establishment_error_v5,
};
use super::grant::{sub_reason_v4, sub_reason_v5};
use super::meta::mqtt5_meta;
use super::options::{to_v4_options, to_v5_options};
use super::qos;
use crate::backend::{
	BackendEvent, Capabilities, DisconnectInitiator, MqttBackend,
	MqttBackendFactory, MqttEventSource, Support, UnsupportedReason,
};
use crate::client::connection_options::{ConnectionOptions, ProtocolVersion};
use crate::client::error::{
	CapabilityError, ConnectionEstablishmentError, MqttClientError,
};
use crate::client::publish_options::{PublishPropsNeutral, PublishPropsWire};
use crate::client::subscribe_options::{RetainHandling, SubscribeOptions};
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

/// A poll error that PRESERVES the protocol-typed connection error, so
/// `establish_connection` can recover a broker-rejection reason code instead of
/// flattening it into an opaque `BackendError` (see PLAN_0.4 B2).
#[derive(Debug)]
pub(crate) enum BackendPollError {
	V4(rumqttc::ConnectionError),
	V5(rumqttc::v5::ConnectionError),
}

impl From<BackendPollError> for ConnectionEstablishmentError {
	/// Classify the poll error, recovering the broker reason code on the
	/// `ConnectionRefused` path.
	fn from(err: BackendPollError) -> Self {
		match err {
			| BackendPollError::V4(e) => establishment_error_v4(e),
			| BackendPollError::V5(e) => establishment_error_v5(e),
		}
	}
}

impl std::error::Error for BackendPollError {
	fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
		match self {
			| BackendPollError::V4(e) => Some(e),
			| BackendPollError::V5(e) => Some(e),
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

impl MqttBackend for BackendClient {
	type Error = MqttClientError;

	/// Upstream rumqttc ships both protocol stacks in the one crate, so every
	/// MQTT 5 wire axis is reachable at tier 1; which one the connection
	/// actually gets is a tier-2 question (`protocol` is a field of
	/// `ConnectionOptions`).
	///
	/// Neither ack axis exists here: upstream exposes no ack correlation and no
	/// manual acknowledgement. That absence is the difference the fork backend
	/// is meant to expose.
	fn static_capabilities() -> Capabilities {
		Capabilities {
			publish_properties: Support::Supported,
			subscribe_options: Support::Supported,
			shared_subscriptions: Support::Supported,
			..Capabilities::none(UnsupportedReason::NotImplementedByBackend)
		}
	}

	/// Publish raw bytes to a concrete topic.
	///
	/// `wire` carries the resolved QoS/retain plus the optional v5 property
	/// block. On a v4 connection a publish that carries any MQTT 5 property is
	/// rejected with a typed [`CapabilityError`] — never silently dropped; the
	/// v5 arm forwards the properties when present.
	async fn publish_raw(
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
					.publish(topic, qos::to_backend_v4(qos), retain, payload)
					.await
					.map_err(client_error_v4)
			}
			| BackendClient::V5(client) => match v5 {
				| Some(props) => client
					.publish_bytes_with_properties(
						topic,
						qos::to_backend_v5(qos),
						retain,
						payload,
						build_publish_properties(props),
					)
					.await
					.map_err(client_error_v5),
				| None => client
					.publish_bytes(
						topic,
						qos::to_backend_v5(qos),
						retain,
						payload,
					)
					.await
					.map_err(client_error_v5),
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
	async fn subscribe_raw(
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
					.subscribe(topic, qos::to_backend_v4(qos))
					.await
					.map_err(client_error_v4)
			}
			| BackendClient::V5(client) => {
				let filter = build_v5_filter(topic, qos, options);
				client
					.subscribe_many(std::iter::once(filter))
					.await
					.map_err(client_error_v5)
			}
		}
	}

	async fn unsubscribe(&self, topic: &str) -> Result<(), MqttClientError> {
		match self {
			| BackendClient::V4(client) => {
				client.unsubscribe(topic).await.map_err(client_error_v4)
			}
			| BackendClient::V5(client) => {
				client.unsubscribe(topic).await.map_err(client_error_v5)
			}
		}
	}

	async fn disconnect(&self) -> Result<(), MqttClientError> {
		match self {
			| BackendClient::V4(client) => {
				client.disconnect().await.map_err(client_error_v4)
			}
			| BackendClient::V5(client) => {
				client.disconnect().await.map_err(client_error_v5)
			}
		}
	}
}

impl MqttEventSource for BackendEventLoop {
	type Error = BackendPollError;

	async fn poll(&mut self) -> Result<BackendEvent, BackendPollError> {
		match self {
			| BackendEventLoop::V4(event_loop) => event_loop
				.poll()
				.await
				.map(event_from_v4)
				.map_err(BackendPollError::V4),
			| BackendEventLoop::V5(event_loop) => {
				match event_loop.poll().await {
					| Ok(ev) => Ok(event_from_v5(ev)),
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
					)) if !disconnect_reason_v5(reason_code)
						.is_recoverable() =>
					{
						Ok(BackendEvent::Disconnected {
							initiator: DisconnectInitiator::Broker,
							reason_code: Some(disconnect_reason_v5(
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

/// Normalize a v4 backend event onto the facade's [`BackendEvent`].
fn event_from_v4(ev: rumqttc::Event) -> BackendEvent {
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
				qos: qos::from_backend_v4(p.qos),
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
		| Event::Outgoing(Outgoing::Disconnect) => BackendEvent::Disconnected {
			initiator: DisconnectInitiator::Client,
			reason_code: None,
		},
		| Event::Incoming(Packet::SubAck(ack)) => {
			BackendEvent::SubAckObserved {
				failures: ack
					.return_codes
					.into_iter()
					.filter_map(sub_reason_v4)
					.collect(),
			}
		}
		// Everything else (ping, acks, and — impossibly — a non-success
		// CONNACK on the Ok path) is progress. A real rejection arrives as a
		// poll `Err(ConnectionRefused)`, handled by the `From<BackendPollError>`
		// impl above.
		| _ => BackendEvent::Progress,
	}
}

/// Normalize a v5 backend event onto the facade's [`BackendEvent`].
fn event_from_v5(ev: rumqttc::v5::Event) -> BackendEvent {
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
						qos: qos::from_backend_v5(p.qos),
						retain: p.retain,
						dup: p.dup,
						v5: p.properties.map(mqtt5_meta),
					},
				},
				| Err(_) => {
					warn!(
						"dropping MQTT 5 message with a non-UTF-8 topic (spec \
						 violation)"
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
		| Event::Outgoing(Outgoing::Disconnect) => BackendEvent::Disconnected {
			initiator: DisconnectInitiator::Client,
			reason_code: None,
		},
		| Event::Incoming(Packet::SubAck(ack)) => {
			BackendEvent::SubAckObserved {
				failures: ack
					.return_codes
					.into_iter()
					.filter_map(sub_reason_v5)
					.collect(),
			}
		}
		| _ => BackendEvent::Progress,
	}
}

/// Round a `Duration` up to whole seconds and saturate at `u32::MAX`, so a
/// sub-second expiry never collapses to `0` ("no expiry" on most brokers).
fn duration_to_secs(d: Duration) -> u32 {
	let secs = d.as_secs().saturating_add((d.subsec_nanos() > 0) as u64);
	secs.min(u32::MAX as u64) as u32
}

/// Map the neutral retain-handling option to the rumqttc wire rule.
fn retain_forward_rule(handling: RetainHandling) -> RetainForwardRule {
	match handling {
		| RetainHandling::OnEverySubscribe => {
			RetainForwardRule::OnEverySubscribe
		}
		| RetainHandling::OnNewSubscribe => RetainForwardRule::OnNewSubscribe,
		| RetainHandling::Never => RetainForwardRule::Never,
	}
}

/// Build the v5 [`Filter`] for `topic` at `qos`, mapping each per-filter option
/// to its wire slot (`no_local` → `nolocal`, `retain_as_published` →
/// `preserve_retain`, `retain_handling` → `retain_forward_rule`) and prefixing
/// the path with `$share/<group>/` when a group is set (`wire_filter`). With
/// all-default options this equals `Filter::new(topic, qos)`.
fn build_v5_filter(
	topic: &str,
	qos: QoS,
	options: &SubscribeOptions,
) -> Filter {
	// `no_local` on a shared subscription is an MQTT 5 protocol error
	// [MQTT-3.8.3-4], rejected at the actor guard (DESIGN §5.2). This is a free
	// backstop catching any future path that skirts the actor.
	debug_assert!(
		!(options.no_local && options.share_group.is_some()),
		"no_local combined with a share group is a protocol error"
	);
	Filter {
		path: options.wire_filter(topic).into_owned(),
		qos: qos::to_backend_v5(qos),
		nolocal: options.no_local,
		preserve_retain: options.retain_as_published,
		retain_forward_rule: retain_forward_rule(options.retain_handling),
	}
}

/// Encode the neutral MQTT 5 publish property block into the rumqttc wire form.
/// A publish never carries subscription identifiers (broker→client only), so
/// that field is filled empty here.
fn build_publish_properties(props: PublishPropsNeutral) -> PublishProperties {
	PublishProperties {
		payload_format_indicator: props.payload_format.to_indicator(),
		message_expiry_interval: props.message_expiry.map(duration_to_secs),
		topic_alias: props.topic_alias,
		response_topic: props.response_topic,
		correlation_data: props.correlation_data.map(Bytes::from),
		user_properties: props.user_properties,
		subscription_identifiers: Vec::new(),
		content_type: props.content_type,
	}
}

/// Constructs the `rumqttc` client/event-loop pair. The single place either
/// protocol stack is instantiated.
///
/// Named `Factory` rather than `RumqttcFactory` so that `backend/mod.rs` can
/// name `active::protocol::Factory` once instead of a `cfg` branch per backend;
/// module scope already says which backend it is.
pub(crate) struct Factory;

impl MqttBackendFactory for Factory {
	type Client = BackendClient;
	type Events = BackendEventLoop;

	fn connect(
		options: &ConnectionOptions,
		capacity: usize,
	) -> Result<(Self::Client, Self::Events), MqttClientError> {
		// The facade -> backend conversion validates instead of inheriting
		// rumqttc's assert-panics. The protocol chosen at connect selects the v4
		// or v5 stack; both ship in the one crate.
		Ok(match options.protocol {
			| ProtocolVersion::V4 => {
				let (client, event_loop) = ::rumqttc::AsyncClient::new(
					to_v4_options(options)?,
					capacity,
				);
				(BackendClient::V4(client), BackendEventLoop::V4(event_loop))
			}
			| ProtocolVersion::V5 => {
				let (client, event_loop) = ::rumqttc::v5::AsyncClient::new(
					to_v5_options(options)?,
					capacity,
				);
				(BackendClient::V5(client), BackendEventLoop::V5(event_loop))
			}
		})
	}
}

#[cfg(test)]
mod tests {
	use std::time::Duration;

	use bytes::Bytes;
	use mqtt_topic_engine::QoS;
	use rumqttc::{AsyncClient, MqttOptions};

	use super::{
		BackendClient, BackendEvent, BackendPollError, Filter, MqttBackend,
		RetainForwardRule, build_publish_properties, build_v5_filter,
		event_from_v4, event_from_v5, qos, retain_forward_rule,
	};
	use crate::client::error::{
		CapabilityError, ConnectReasonCode, ConnectionEstablishmentError,
		MqttClientError,
	};
	use crate::client::publish_options::{PublishOptions, PublishPropsWire};
	use crate::client::subscribe_options::{RetainHandling, SubscribeOptions};
	use crate::message_meta::PayloadFormat;
	use crate::routing::grant::SubReasonCode;

	/// The reason a broker refused the connection must survive the poll-error
	/// path. `BackendPollError` exists solely to keep the protocol-typed error
	/// alive this far; flattening it into an opaque `BackendError` anywhere in
	/// between would silently degrade `BrokerRejected` to `Network`, which no
	/// other test would catch.
	#[test]
	fn connection_refused_reason_code_survives_the_establishment_mapping() {
		let v4 =
			BackendPollError::V4(rumqttc::ConnectionError::ConnectionRefused(
				rumqttc::ConnectReturnCode::NotAuthorized,
			));
		assert!(matches!(
			ConnectionEstablishmentError::from(v4),
			ConnectionEstablishmentError::BrokerRejected {
				code: ConnectReasonCode::NotAuthorized
			}
		));

		let v5 = BackendPollError::V5(
			rumqttc::v5::ConnectionError::ConnectionRefused(
				rumqttc::v5::mqttbytes::v5::ConnectReturnCode::Banned,
			),
		);
		assert!(matches!(
			ConnectionEstablishmentError::from(v5),
			ConnectionEstablishmentError::BrokerRejected {
				code: ConnectReasonCode::Banned
			}
		));

		// Anything that is not a refusal stays a network error — the mapping must
		// not over-claim a broker rejection.
		let other =
			BackendPollError::V4(rumqttc::ConnectionError::RequestsDone);
		assert!(matches!(
			ConnectionEstablishmentError::from(other),
			ConnectionEstablishmentError::Network(_)
		));
	}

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
			failures(event_from_v4(mixed)),
			vec![SubReasonCode::UnspecifiedError]
		);

		let all_ok = Event::Incoming(Packet::SubAck(SubAck::new(
			2,
			vec![SubscribeReasonCode::Success(rumqttc::QoS::AtMostOnce)],
		)));
		assert!(failures(event_from_v4(all_ok)).is_empty());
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
			failures(event_from_v5(mixed)),
			vec![SubReasonCode::NotAuthorized]
		);

		let all_ok = Event::Incoming(Packet::SubAck(SubAck {
			pkid: 2,
			return_codes: vec![SubscribeReasonCode::Success(
				rumqttc::v5::mqttbytes::QoS::ExactlyOnce,
			)],
			properties: None,
		}));
		assert!(failures(event_from_v5(all_ok)).is_empty());
	}

	#[test]
	fn retain_handling_maps_one_to_one() {
		assert_eq!(
			retain_forward_rule(RetainHandling::OnEverySubscribe),
			RetainForwardRule::OnEverySubscribe
		);
		assert_eq!(
			retain_forward_rule(RetainHandling::OnNewSubscribe),
			RetainForwardRule::OnNewSubscribe
		);
		assert_eq!(
			retain_forward_rule(RetainHandling::Never),
			RetainForwardRule::Never
		);
	}

	#[test]
	fn default_options_build_a_plain_filter() {
		// 0.4 guarantee: with no knob set, the built filter equals the QoS-only
		// filter the pre-options path produced.
		let built = build_v5_filter(
			"sensors/+/temp",
			QoS::AtLeastOnce,
			&SubscribeOptions::default(),
		);
		let plain =
			Filter::new("sensors/+/temp", qos::to_backend_v5(QoS::AtLeastOnce));
		assert_eq!(built, plain);
	}

	#[test]
	fn non_default_options_map_to_correct_wire_slots() {
		// Distinct values for no_local vs retain_as_published so a swapped
		// mapping (nolocal <-> preserve_retain) fails the assertions.
		let options = SubscribeOptions {
			no_local: true,
			retain_as_published: false,
			retain_handling: RetainHandling::OnNewSubscribe,
			share_group: None,
		};
		let filter =
			build_v5_filter("sensors/+/temp", QoS::AtLeastOnce, &options);
		assert!(filter.nolocal, "no_local -> Filter.nolocal");
		assert!(
			!filter.preserve_retain,
			"retain_as_published -> Filter.preserve_retain"
		);
		assert_eq!(
			filter.retain_forward_rule,
			RetainForwardRule::OnNewSubscribe,
			"retain_handling -> Filter.retain_forward_rule"
		);
	}

	#[test]
	fn group_reaches_v5_filter_path() {
		// Group set: only the path carries the prefix; the other slots are the
		// plain defaults.
		let options = SubscribeOptions {
			share_group: Some("workers".parse().unwrap()),
			..Default::default()
		};
		let filter =
			build_v5_filter("sensors/+/temp", QoS::AtLeastOnce, &options);
		assert_eq!(filter.path, "$share/workers/sensors/+/temp");
		assert!(!filter.nolocal);
		assert!(!filter.preserve_retain);
		assert_eq!(
			filter.retain_forward_rule,
			RetainForwardRule::OnEverySubscribe
		);

		// No group: identical to the plain QoS-only filter.
		let plain = build_v5_filter(
			"sensors/+/temp",
			QoS::AtLeastOnce,
			&SubscribeOptions::default(),
		);
		assert_eq!(
			plain,
			Filter::new("sensors/+/temp", qos::to_backend_v5(QoS::AtLeastOnce))
		);
	}

	#[test]
	fn publish_properties_map_every_active_field() {
		let props = PublishOptions::builder()
			.message_expiry(Duration::from_secs(60))
			.user_property("k", "v")
			.content_type("application/json")
			.payload_format(PayloadFormat::Utf8)
			.response_topic("resp/topic")
			.correlation_data(b"corr".to_vec())
			.build()
			.into_wire(QoS::AtMostOnce, false)
			.v5
			.expect("v5 properties present");
		let wire = build_publish_properties(props);
		assert_eq!(wire.payload_format_indicator, Some(1));
		assert_eq!(wire.message_expiry_interval, Some(60));
		assert_eq!(wire.response_topic.as_deref(), Some("resp/topic"));
		assert_eq!(wire.correlation_data.as_deref(), Some(&b"corr"[..]));
		assert_eq!(wire.content_type.as_deref(), Some("application/json"));
		assert_eq!(
			wire.user_properties,
			vec![("k".to_string(), "v".to_string())]
		);
		// A publish never carries subscription identifiers.
		assert!(wire.subscription_identifiers.is_empty());
	}

	#[test]
	fn message_expiry_rounds_up_sub_second() {
		let props = PublishOptions::builder()
			.message_expiry(Duration::from_millis(1))
			.build()
			.into_wire(QoS::AtMostOnce, false)
			.v5
			.expect("v5 properties present");
		assert_eq!(
			build_publish_properties(props).message_expiry_interval,
			Some(1)
		);
	}
}
