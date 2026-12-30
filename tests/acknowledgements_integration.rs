//! A loopback broker controls exactly when each acknowledgement arrives.
//! These tests run without external services or optional serializers.

use std::time::Duration;

use mqtt_typed_client::{
	ConnectionState, DisconnectReason, MqttClient, MqttClientConfig,
	MqttClientError, MqttConnection, MqttSubscriber, QoS, RawBytesSerializer,
	SessionPolicy, SubReasonCode, SubscriptionConfig,
	errors::{
		ClientOperationError, ConnectionEstablishmentError, SubscriptionError,
	},
};
use tokio::{
	io::{AsyncReadExt, AsyncWriteExt},
	net::{TcpListener, TcpStream},
	time::timeout,
};

type Client = MqttClient<RawBytesSerializer>;
type Subscriber = MqttSubscriber<Vec<u8>, RawBytesSerializer>;
const LIMIT: Duration = Duration::from_secs(3);

struct Broker {
	listener: TcpListener,
	socket: TcpStream,
	version: u8,
}

async fn read_packet(socket: &mut TcpStream) -> (u8, Vec<u8>) {
	let header = socket.read_u8().await.unwrap();
	let mut len = 0;
	for shift in [0, 7, 14, 21] {
		let byte = socket.read_u8().await.unwrap();
		len |= usize::from(byte & 127) << shift;
		if byte < 128 {
			let mut body = vec![0; len];
			socket.read_exact(&mut body).await.unwrap();
			return (header, body);
		}
	}
	panic!("invalid MQTT remaining length");
}

async fn accept(
	listener: &TcpListener,
	version: u8,
	receive_maximum: u8,
) -> TcpStream {
	let (mut socket, _) = listener.accept().await.unwrap();
	socket.set_nodelay(true).unwrap();
	let (header, connect) = read_packet(&mut socket).await;
	assert_eq!(header, 0x10);
	assert_eq!(connect[6], version);
	let connack: &[u8] = match version {
		| 4 => &[0x20, 2, 0, 0],
		| 5 => &[0x20, 6, 0, 0, 3, 0x21, 0, receive_maximum],
		| _ => unreachable!(),
	};
	socket.write_all(connack).await.unwrap();
	socket
}

impl Broker {
	async fn connect(version: u8) -> (Client, MqttConnection, Self) {
		Self::with_limit(version, 10).await
	}

	async fn with_limit(
		version: u8,
		receive_maximum: u8,
	) -> (Client, MqttConnection, Self) {
		Self::open(version, receive_maximum, SessionPolicy::CleanPerConnection)
			.await
	}

	async fn open(
		version: u8,
		receive_maximum: u8,
		session: SessionPolicy,
	) -> (Client, MqttConnection, Self) {
		Self::with_capacity(version, receive_maximum, session, 1).await
	}

	async fn with_capacity(
		version: u8,
		receive_maximum: u8,
		session: SessionPolicy,
		capacity: usize,
	) -> (Client, MqttConnection, Self) {
		let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
		let url = format!(
			"mqtt://{}?client_id=fixture&protocol={version}",
			listener.local_addr().unwrap()
		);
		let mut config = MqttClientConfig::from_url(&url).unwrap();
		config.with_subscription_timeout(Duration::from_millis(750));
		config.connection.session = session;
		config.settings.event_loop_capacity = capacity;
		config.settings.command_channel_capacity = 1;
		config.settings.unsubscribe_channel_capacity = 1;
		let (client, socket) = timeout(LIMIT, async {
			tokio::join!(
				Client::connect_with_config(config),
				accept(&listener, version, receive_maximum)
			)
		})
		.await
		.unwrap();
		let (client, connection) = client.unwrap();
		(
			client,
			connection,
			Self {
				listener,
				socket,
				version,
			},
		)
	}

	async fn subscribe(&mut self, client: &Client, topic: &str) -> Subscriber {
		let (result, ()) = tokio::join!(client.subscribe(topic), async {
			let request = self.packet(0x82).await;
			assert_eq!(self.filter(&request), topic);
			assert_eq!(request.last(), Some(&1));
			self.suback(&request, 1).await;
		});
		result.unwrap()
	}

	async fn assert_delivery(
		&mut self,
		sub: &mut Subscriber,
		topic: u8,
		data: u8,
	) {
		// QoS 0 PUBLISH with a one-byte topic and payload. MQTT 5 adds
		// an empty property list before the payload.
		if self.version == 4 {
			self.socket
				.write_all(&[0x30, 4, 0, 1, topic, data])
				.await
				.unwrap();
		} else {
			self.socket
				.write_all(&[0x30, 5, 0, 1, topic, 0, data])
				.await
				.unwrap();
		}
		let event = timeout(LIMIT, sub.receive()).await.unwrap().unwrap();
		assert_eq!(event.message().unwrap().payload, [data]);
	}

	async fn lose_session(&mut self, client: &Client) {
		let mut state = client.connection_state();
		self.socket.shutdown().await.unwrap();
		timeout(
			LIMIT,
			state.wait_for(|s| {
				matches!(s, ConnectionState::Reconnecting { .. })
			}),
		)
		.await
		.unwrap()
		.unwrap();
	}

	async fn reconnect(&mut self) {
		self.socket = timeout(LIMIT, accept(&self.listener, self.version, 10))
			.await
			.unwrap();
	}

	async fn resume(&mut self) {
		let (mut socket, _) = timeout(LIMIT, self.listener.accept())
			.await
			.unwrap()
			.unwrap();
		assert_eq!(
			timeout(LIMIT, read_packet(&mut socket)).await.unwrap().0,
			0x10
		);
		let resumed: &[u8] = if self.version == 4 {
			&[0x20, 2, 1, 0]
		} else {
			&[0x20, 3, 1, 0, 0]
		};
		socket.write_all(resumed).await.unwrap();
		self.socket = socket;
	}

	async fn packet(&mut self, expected: u8) -> Vec<u8> {
		let (header, body) =
			timeout(LIMIT, read_packet(&mut self.socket)).await.unwrap();
		assert_eq!(header, expected);
		body
	}

	// The fixture sends one filter and no MQTT 5 properties.
	fn filter<'a>(&self, request: &'a [u8]) -> &'a str {
		let start = if self.version == 4 { 4 } else { 5 };
		std::str::from_utf8(&request[start..request.len() - 1]).unwrap()
	}

	// A setup interrupted on the old session may also need cleanup.
	async fn accept_subscription(&mut self) -> String {
		loop {
			let (kind, request) = read_packet(&mut self.socket).await;
			if kind == 0xa2 {
				self.unsuback(&request).await;
				continue;
			}
			assert_eq!(kind, 0x82);
			self.suback(&request, 1).await;
			return self.filter(&request).to_owned();
		}
	}

	async fn suback(&mut self, subscribe: &[u8], reason: u8) {
		let [hi, lo] = [subscribe[0], subscribe[1]];
		let ack = if self.version == 5 {
			vec![0x90, 4, hi, lo, 0, reason]
		} else {
			vec![0x90, 3, hi, lo, reason]
		};
		self.socket.write_all(&ack).await.unwrap();
	}

	async fn unsuback(&mut self, unsubscribe: &[u8]) {
		let id = [unsubscribe[0], unsubscribe[1]];
		if self.version == 5 {
			self.socket
				.write_all(&[0xb0, 4, id[0], id[1], 0, 0])
				.await
				.unwrap();
		} else {
			self.ack(0xb0, id).await;
		}
	}

	async fn shutdown(&mut self, connection: MqttConnection) {
		let (result, ()) =
			tokio::join!(connection.shutdown(), self.expect_disconnect());
		result.unwrap();
	}

	async fn expect_disconnect(&mut self) {
		loop {
			let (kind, body) =
				timeout(LIMIT, read_packet(&mut self.socket)).await.unwrap();
			match kind {
				| 0xa2 => self.unsuback(&body).await,
				| 0xe0 => break,
				| _ => {
					panic!("unexpected packet {kind:#x} during shutdown")
				}
			}
		}
	}

	async fn ack(&mut self, kind: u8, id: [u8; 2]) {
		self.socket
			.write_all(&[kind, 2, id[0], id[1]])
			.await
			.unwrap();
	}
}

fn publish_id(packet: &[u8]) -> [u8; 2] {
	let offset = 2 + usize::from(u16::from_be_bytes([packet[0], packet[1]]));
	[packet[offset], packet[offset + 1]]
}

#[tokio::test]
async fn rpc_waits_for_response_subscription_before_first_publish() {
	let (client, connection, mut broker) = Broker::connect(5).await;
	let request = client
		.get_publisher::<Vec<u8>>("request")
		.unwrap()
		.with_qos(QoS::AtMostOnce);
	let mut setup = std::pin::pin!(client.rpc());
	let subscribe = tokio::select! {
		packet = broker.packet(0x82) => packet,
		_ = &mut setup => panic!("RPC returned before SUBACK"),
	};
	assert!(is_pending(setup.as_mut()).await);
	broker.suback(&subscribe, 1).await;
	let _caller = timeout(LIMIT, setup).await.unwrap().unwrap();
	let _receipt = request.publish(&vec![1]).await.unwrap();
	broker.packet(0x30).await;
	broker.shutdown(connection).await;
}

// Poll once without advancing time or relying on task scheduling.
async fn is_pending<F: Future>(mut f: std::pin::Pin<&mut F>) -> bool {
	std::future::poll_fn(|cx| {
		std::task::Poll::Ready(f.as_mut().poll(cx).is_pending())
	})
	.await
}

#[tokio::test]
async fn followers_share_suback_while_other_filters_can_progress() {
	for version in [4, 5] {
		let (client, connection, mut broker) = Broker::connect(version).await;
		let subscribe = |topic| {
			let c = client.clone();
			tokio::spawn(async move { c.subscribe::<Vec<u8>>(topic).await })
		};
		let first = subscribe("one");
		let packet = broker.packet(0x82).await;
		let second = subscribe("one");
		let other = subscribe("two");
		let next = broker.packet(0x82).await;
		broker.suback(&next, 1).await;
		let _independent =
			timeout(LIMIT, other).await.unwrap().unwrap().unwrap();
		assert!(!first.is_finished() && !second.is_finished());
		broker.suback(&packet, 1).await;
		let _a = first.await.unwrap().unwrap();
		let _b = second.await.unwrap().unwrap();
		broker.shutdown(connection).await;
	}
}

#[tokio::test]
async fn rejected_subscription_reports_reason_and_allows_retry() {
	for (version, code, reason) in [
		(4, 0x80, SubReasonCode::UnspecifiedError),
		(5, 0x87, SubReasonCode::NotAuthorized),
	] {
		let (client, connection, mut broker) = Broker::connect(version).await;
		let (result, ()) =
			tokio::join!(client.subscribe::<Vec<u8>>("retry"), async {
				let request = broker.packet(0x82).await;
				broker.suback(&request, code).await;
			});
		assert!(matches!(result, Err(MqttClientError::Subscription(
			SubscriptionError::Rejected { reason: actual }
		)) if actual == reason));
		let (result, ()) =
			tokio::join!(client.subscribe::<Vec<u8>>("retry"), async {
				let (mut kind, mut request) =
					timeout(LIMIT, read_packet(&mut broker.socket))
						.await
						.unwrap();
				if kind == 0xa2 {
					broker.unsuback(&request).await;
					request = broker.packet(0x82).await;
					kind = 0x82;
				}
				assert_eq!(kind, 0x82);
				broker.suback(&request, 1).await;
			});
		let _subscriber = result.unwrap();
		broker.shutdown(connection).await;
	}
}

#[tokio::test]
async fn missing_suback_times_out_and_late_ack_cannot_complete_rpc_setup() {
	let (client, connection, mut broker) = Broker::connect(5).await;
	let (result, request) = tokio::join!(client.rpc(), broker.packet(0x82));
	assert!(matches!(
		result,
		Err(MqttClientError::Subscription(SubscriptionError::Timeout))
	));
	broker.suback(&request, 1).await;
	let unsubscribe = broker.packet(0xa2).await;
	broker.unsuback(&unsubscribe).await;
	broker.shutdown(connection).await;
}

#[tokio::test]
async fn shutdown_drains_flow_controlled_publishes_across_clones() {
	let (client, connection, mut broker) = Broker::with_limit(5, 1).await;
	let first = client.get_publisher::<Vec<u8>>("one").unwrap();
	let second = client.clone().get_publisher::<Vec<u8>>("two").unwrap();
	let _ = first.publish(&vec![1]).await.unwrap();
	let _ = second.publish(&vec![2]).await.unwrap();
	let mut shutdown = std::pin::pin!(connection.shutdown());
	assert!(is_pending(shutdown.as_mut()).await);
	assert!(matches!(
		first.publish(&vec![3]).await,
		Err(MqttClientError::ClientOperation(
			ClientOperationError::RequestChannelClosed
		))
	));
	let (result, ()) = tokio::join!(shutdown, async {
		for payload in [1, 2] {
			let publish = broker.packet(0x32).await;
			assert_eq!(publish.last(), Some(&payload));
			broker.ack(0x40, publish_id(&publish)).await;
		}
		broker.packet(0xe0).await;
	});
	result.unwrap();
}

#[tokio::test]
async fn shutdown_flushes_qos_zero_and_waits_for_qos_two_completion() {
	for version in [4, 5] {
		let (client, connection, mut broker) = Broker::connect(version).await;
		let publisher = client
			.get_publisher::<Vec<u8>>("data")
			.unwrap()
			.with_qos(QoS::AtMostOnce);
		let _zero = publisher.publish(&vec![0]).await.unwrap();
		let _two = publisher
			.with_qos(QoS::ExactlyOnce)
			.publish(&vec![2])
			.await
			.unwrap();
		let (result, ()) = tokio::join!(connection.shutdown(), async {
			broker.packet(0x30).await;
			let id = publish_id(&broker.packet(0x34).await);
			broker.ack(0x50, id).await;
			let release = broker.packet(0x62).await;
			assert_eq!(&release[..2], &id);
			broker.ack(0x70, id).await;
			broker.packet(0xe0).await;
		});
		result.unwrap();
	}
}

#[tokio::test]
async fn withheld_puback_terminates_shutdown_and_closes_socket() {
	for version in [4, 5] {
		let (client, connection, mut broker) = Broker::connect(version).await;
		let state = client.connection_state();
		let p = client.get_publisher::<Vec<u8>>("data").unwrap();
		let _receipt = p.publish(&vec![1]).await.unwrap();
		broker.packet(0x32).await;
		let shutdown =
			connection.shutdown_with_timeout(Duration::from_millis(100));
		assert!(matches!(
			timeout(LIMIT, shutdown).await.unwrap(),
			Err(MqttClientError::ShutdownTimeout)
		));
		assert!(matches!(
			*state.borrow(),
			ConnectionState::Disconnected {
				reason: DisconnectReason::ShutdownTimeout,
				..
			}
		));
		assert_eq!(
			timeout(LIMIT, broker.socket.read(&mut [0]))
				.await
				.unwrap()
				.unwrap(),
			0
		);
		assert!(p.publish(&vec![2]).await.is_err());
	}
}

#[tokio::test]
async fn fresh_session_restores_delivery_and_tracks_lower_grants() {
	for version in [4, 5] {
		let (client, connection, mut broker) = Broker::connect(version).await;
		let mut a = broker.subscribe(&client, "a").await;
		let mut b = broker.subscribe(&client, "b").await;
		broker.assert_delivery(&mut a, b'a', 1).await;
		broker.assert_delivery(&mut b, b'b', 2).await;

		broker.lose_session(&client).await;
		broker.reconnect().await;
		let mut expected = std::collections::HashSet::from(["a", "b"]);
		for _ in 0..2 {
			let request = broker.packet(0x82).await;
			assert!(expected.remove(broker.filter(&request)));
			assert_eq!(request.last(), Some(&1));
			broker.suback(&request, 0).await;
		}
		timeout(
			LIMIT,
			client.connection_state().wait_for(|s| {
				matches!(
					s,
					ConnectionState::Connected {
						session_present: false,
						..
					}
				)
			}),
		)
		.await
		.unwrap()
		.unwrap();
		broker.assert_delivery(&mut a, b'a', 3).await;
		broker.assert_delivery(&mut b, b'b', 4).await;

		// A QoS 1 follower now needs another wire SUBSCRIBE.
		let _follower = broker.subscribe(&client, "a").await;
		broker.shutdown(connection).await;
	}
}

#[tokio::test]
async fn initial_and_resumed_sessions_do_not_duplicate_subscriptions() {
	for version in [4, 5] {
		let (client, connection, mut broker) =
			Broker::open(version, 10, SessionPolicy::Resume).await;
		let mut sub = broker.subscribe(&client, "a").await;
		let publisher = client
			.get_publisher::<Vec<u8>>("check")
			.unwrap()
			.with_qos(QoS::AtMostOnce);
		for (resumed, value) in [(false, 1), (true, 2)] {
			if resumed {
				broker.lose_session(&client).await;
				broker.resume().await;
			}
			// Use a PUBLISH as a wire barrier instead of sleeping to check
			// for an unwanted SUBSCRIBE.
			let _receipt = timeout(LIMIT, publisher.publish(&vec![value]))
				.await
				.unwrap()
				.unwrap();
			broker.packet(0x30).await;
			assert!(matches!(
				*client.connection_state().borrow(),
				ConnectionState::Connected { session_present, .. }
					if session_present == resumed
			));
			broker.assert_delivery(&mut sub, b'a', value).await;
		}
		broker.shutdown(connection).await;
	}
}

#[tokio::test]
async fn rejected_restoration_closes_every_subscriber() {
	for version in [4, 5] {
		let (client, _connection, mut broker) = Broker::connect(version).await;
		let a = broker.subscribe(&client, "a").await;
		let b = broker.subscribe(&client, "b").await;
		broker.lose_session(&client).await;
		broker.reconnect().await;
		let first = broker.packet(0x82).await;
		broker.suback(&first, 1).await;
		let second = broker.packet(0x82).await;
		broker.suback(&second, 0x80).await;

		for mut sub in [a, b] {
			assert!(timeout(LIMIT, sub.receive()).await.unwrap().is_none());
		}
		assert!(matches!(
			*client.connection_state().borrow(),
			ConnectionState::Disconnected {
				reason: DisconnectReason::ResubscribeFailed,
				..
			}
		));
	}
}

#[tokio::test]
async fn retry_exhaustion_closes_every_subscriber() {
	for version in [4, 5] {
		let (client, _connection, mut broker) = Broker::connect(version).await;
		let a = broker.subscribe(&client, "a").await;
		let b = broker.subscribe(&client, "b").await;
		let follower = client.subscribe::<Vec<u8>>("a").await.unwrap();
		let mut state = client.connection_state();

		// Wait for the socket failure before pausing time. With the
		// listener gone, all nine retries fail during virtual backoff.
		broker.lose_session(&client).await;
		drop(broker);
		tokio::time::pause();
		let terminal = state
			.wait_for(|s| matches!(s, ConnectionState::Disconnected { .. }));
		assert!(matches!(
			*timeout(Duration::from_secs(120), terminal)
				.await
				.unwrap()
				.unwrap(),
			ConnectionState::Disconnected {
				reason: DisconnectReason::MaxErrorsExceeded { errors: 10, .. },
				..
			}
		));
		for mut sub in [a, b, follower] {
			assert!(timeout(LIMIT, sub.receive()).await.unwrap().is_none());
		}
		tokio::time::resume();
	}
}

#[tokio::test]
async fn session_loss_restores_filters_before_resuming_publishes() {
	let (client, connection, mut broker) = Broker::connect(5).await;
	let mut subscribers = Vec::new();
	for topic in ["one", "two", "three"] {
		subscribers.push(broker.subscribe(&client, topic).await);
	}
	let publisher = client
		.get_publisher::<Vec<u8>>("one")
		.unwrap()
		.with_qos(QoS::AtMostOnce);
	broker.lose_session(&client).await;
	broker.reconnect().await;
	let first = broker.packet(0x82).await;
	let data = vec![1];
	let mut publish = std::pin::pin!(publisher.publish(&data));
	assert!(is_pending(publish.as_mut()).await);
	broker.suback(&first, 1).await;
	for _ in 1..subscribers.len() {
		let packet = broker.packet(0x82).await;
		broker.suback(&packet, 1).await;
	}
	let _receipt = timeout(LIMIT, publish).await.unwrap().unwrap();
	broker.packet(0x30).await;
	broker.shutdown(connection).await;
}

#[tokio::test]
async fn shutdown_reports_rejected_publish_even_after_receipt_is_dropped() {
	let (client, connection, mut broker) = Broker::connect(5).await;
	let publisher = client.get_publisher::<Vec<u8>>("data").unwrap();
	let _ = publisher.publish(&vec![1]).await.unwrap();
	let [hi, lo] = publish_id(&broker.packet(0x32).await);
	// MQTT 5 PUBACK with reason Not authorized.
	broker
		.socket
		.write_all(&[0x40, 4, hi, lo, 0x87, 0])
		.await
		.unwrap();
	let _ = publisher.publish(&vec![2]).await.unwrap();
	let (result, ()) = tokio::join!(connection.shutdown(), async {
		let id = publish_id(&broker.packet(0x32).await);
		broker.ack(0x40, id).await;
		broker.packet(0xe0).await;
	});
	assert!(matches!(result, Err(MqttClientError::Backend(_))));
}

#[tokio::test]
async fn shutdown_deadline_includes_missing_unsuback() {
	let (client, connection, mut broker) = Broker::connect(5).await;
	let _subscriber = broker.subscribe(&client, "data").await;
	let (result, _) = tokio::join!(
		timeout(
			LIMIT,
			connection.shutdown_with_timeout(Duration::from_millis(150))
		),
		broker.packet(0xa2)
	);
	assert!(matches!(
		result.unwrap(),
		Err(MqttClientError::ShutdownTimeout)
	));
	assert_eq!(
		timeout(LIMIT, broker.socket.read(&mut [0]))
			.await
			.unwrap()
			.unwrap(),
		0
	);
}

#[tokio::test]
async fn denied_restoration_ends_session_and_unblocks_waiting_publisher() {
	let (client, _connection, mut broker) = Broker::connect(5).await;
	let _subscriber = broker.subscribe(&client, "data").await;
	let publisher = client.get_publisher::<Vec<u8>>("data").unwrap();
	broker.lose_session(&client).await;
	broker.reconnect().await;
	let request = broker.packet(0x82).await;
	let data = vec![1];
	let mut publish = std::pin::pin!(publisher.publish(&data));
	assert!(is_pending(publish.as_mut()).await);
	broker.suback(&request, 0x87).await;
	assert!(timeout(LIMIT, publish).await.unwrap().is_err());
	assert!(matches!(
		*client.connection_state().borrow(),
		ConnectionState::Disconnected {
			reason: DisconnectReason::ResubscribeFailed,
			..
		}
	));
}

#[tokio::test]
async fn retained_burst_does_not_block_restoration_with_capacity_one() {
	let (client, connection, mut broker) = Broker::connect(5).await;
	let mut subscribers = std::collections::HashMap::new();
	for index in 0..500 {
		let topic = format!("filter{index}");
		let sub = broker.subscribe(&client, &topic).await;
		subscribers.insert(topic, sub);
	}
	broker.lose_session(&client).await;
	broker.reconnect().await;

	// Send a burst on the first restored filter while the actor is still
	// trying to fit the remaining SUBSCRIBEs into the control queue.
	let first = broker.packet(0x82).await;
	let topic = std::str::from_utf8(&first[5..first.len() - 1]).unwrap();
	let mut burst = Vec::new();
	for n in 0..200u8 {
		burst.extend([0x31, (topic.len() + 4) as u8, 0, topic.len() as u8]);
		burst.extend(topic.as_bytes());
		burst.extend([0, n]);
	}
	broker.socket.write_all(&burst).await.unwrap();
	broker.suback(&first, 1).await;
	for _ in 1..subscribers.len() {
		let packet = broker.packet(0x82).await;
		broker.suback(&packet, 1).await;
	}
	let sub = subscribers.get_mut(topic).unwrap();
	timeout(LIMIT, async {
		for n in 0..200u8 {
			let message = sub.receive().await.unwrap().message().unwrap();
			assert_eq!(message.payload, [n]);
		}
		client
			.connection_state()
			.wait_for(|s| matches!(s, ConnectionState::Connected { .. }))
			.await
			.unwrap();
	})
	.await
	.unwrap();
	broker.shutdown(connection).await;
}

#[tokio::test]
async fn resumed_session_waits_for_replayed_suback() {
	for (version, code) in [(4, 0x80), (5, 0x80), (4, 1), (5, 1)] {
		let (client, connection, mut broker) =
			Broker::open(version, 10, SessionPolicy::Resume).await;
		let _subscriber = broker.subscribe(&client, "data").await;
		broker.lose_session(&client).await;
		broker.reconnect().await;
		let request = broker.packet(0x82).await;
		broker.socket.shutdown().await.unwrap();
		broker.resume().await;
		let replay = broker.packet(0x82).await;
		assert_eq!(request, replay);
		let mut state = client.connection_state();
		assert!(matches!(
			*state.borrow(),
			ConnectionState::Reconnecting { .. }
		));
		broker.suback(&replay, code).await;
		if code == 1 {
			timeout(
				LIMIT,
				state.wait_for(|s| {
					matches!(
						s,
						ConnectionState::Connected {
							session_present: true,
							..
						}
					)
				}),
			)
			.await
			.unwrap()
			.unwrap();
			broker.shutdown(connection).await;
			continue;
		}
		timeout(
			LIMIT,
			state.wait_for(|s| {
				matches!(s, ConnectionState::Disconnected { .. })
			}),
		)
		.await
		.unwrap()
		.unwrap();
		drop(connection);
		assert!(matches!(
			*state.borrow(),
			ConnectionState::Disconnected {
				reason: DisconnectReason::ResubscribeFailed,
				..
			}
		));
	}
}

#[tokio::test]
async fn rejected_upgrade_preserves_the_accepted_subscription() {
	for version in [4, 5] {
		let (client, connection, mut broker) = Broker::connect(version).await;
		let _original = broker.subscribe(&client, "one").await;
		let mut config = SubscriptionConfig::default();
		config.qos = QoS::ExactlyOnce;
		let (result, ()) = tokio::join!(
			client.subscribe_with_config::<Vec<u8>>("one", config.clone()),
			async {
				let request = broker.packet(0x82).await;
				assert_eq!(request.last(), Some(&2));
				broker.suback(&request, 0x80).await;
			}
		);
		assert!(matches!(
			result,
			Err(MqttClientError::Subscription(
				SubscriptionError::Rejected { .. }
			))
		));
		config.qos = QoS::AtMostOnce;
		// A second wire SUBSCRIBE here could downgrade the first subscriber.
		let _follower = client
			.subscribe_with_config::<Vec<u8>>("one", config)
			.await
			.unwrap();
		broker.shutdown(connection).await;
	}
}

#[tokio::test]
async fn rejected_followers_are_removed_even_when_cleanup_queue_is_full() {
	let (client, connection, mut broker) = Broker::connect(5).await;
	let sub = || client.subscribe::<Vec<u8>>("denied");
	// The independent filter confirms the actor has registered all three
	// followers before the single shared rejection wakes them together.
	let acknowledge = async {
		let failed = broker.packet(0x82).await;
		let accepted = broker.packet(0x82).await;
		assert!(accepted.ends_with(b"live\x01"));
		broker.suback(&accepted, 1).await;
		broker.suback(&failed, 0x87).await;
	};
	let (a, b, c, live, ()) = tokio::join!(
		biased;
		sub(), sub(), sub(), client.subscribe::<Vec<u8>>("live"), acknowledge
	);
	for result in [a, b, c] {
		assert!(matches!(
			result,
			Err(MqttClientError::Subscription(
				SubscriptionError::Rejected { .. }
			))
		));
	}
	let _live = live.unwrap();
	let removed = broker.packet(0xa2).await;
	assert!(removed.ends_with(b"denied"));
	broker.unsuback(&removed).await;
	broker.lose_session(&client).await;
	broker.reconnect().await;
	let request = broker.packet(0x82).await;
	assert!(request.ends_with(b"live\x01"));
	broker.suback(&request, 1).await;
	timeout(
		LIMIT,
		client
			.connection_state()
			.wait_for(|s| matches!(s, ConnectionState::Connected { .. })),
	)
	.await
	.unwrap()
	.unwrap();
	broker.shutdown(connection).await;
}

#[tokio::test]
async fn follower_during_reconnect_cannot_use_previous_session_grant() {
	let (client, _connection, mut broker) = Broker::connect(5).await;
	let _original = broker.subscribe(&client, "one").await;
	broker.lose_session(&client).await;
	let mut follower = std::pin::pin!(client.subscribe::<Vec<u8>>("one"));
	tokio::select! {
		_ = &mut follower => panic!("subscription completed before reconnect"),
		() = broker.reconnect() => {}
	}
	let request = broker.packet(0x82).await;
	assert!(is_pending(follower.as_mut()).await);
	broker.suback(&request, 0x87).await;
	assert!(matches!(
		timeout(LIMIT, follower).await.unwrap(),
		Err(MqttClientError::Subscription(
			SubscriptionError::ResubscribeFailed
		))
	));
}

#[cfg(feature = "macros")]
#[allow(dead_code)]
#[mqtt_typed_client_macros::mqtt_topic("probe/{id}", response = Vec<u8>)]
struct Probe {
	id: String,
	payload: Vec<u8>,
}

#[cfg(feature = "macros")]
#[tokio::test]
async fn rpc_timeout_during_reconnect_prevents_a_late_publish() {
	use mqtt_typed_client::{CallOptions, RequestError};
	let (client, connection, mut broker) = Broker::connect(5).await;
	let (caller, ()) = tokio::join!(client.rpc(), async {
		let request = broker.packet(0x82).await;
		broker.suback(&request, 1).await;
	});
	let caller = caller.unwrap();
	broker.lose_session(&client).await;
	let limit = Duration::from_millis(25);
	let result = timeout(
		Duration::from_millis(500),
		Probe::call_with(
			&caller,
			"one",
			&vec![1],
			CallOptions::with_timeout(limit),
		),
	)
	.await
	.unwrap();
	assert!(
		matches!(result, Err(RequestError::Timeout { elapsed }) if elapsed == limit)
	);
	broker.reconnect().await;
	let request = broker.packet(0x82).await;
	broker.suback(&request, 1).await;
	timeout(
		LIMIT,
		client
			.connection_state()
			.wait_for(|s| matches!(s, ConnectionState::Connected { .. })),
	)
	.await
	.unwrap()
	.unwrap();
	// The fixture rejects any PUBLISH before DISCONNECT.
	broker.shutdown(connection).await;
}

#[tokio::test]
async fn dropping_connection_or_cancelling_shutdown_reports_aborted() {
	for cancel_shutdown in [false, true] {
		let (client, connection, mut broker) = Broker::connect(5).await;
		let state = client.connection_state();
		if cancel_shutdown {
			let publisher = client.get_publisher::<Vec<u8>>("data").unwrap();
			let _receipt = publisher.publish(&vec![1]).await.unwrap();
			broker.packet(0x32).await;
			let mut shutdown = Box::pin(connection.shutdown());
			assert!(is_pending(shutdown.as_mut()).await);
			drop(shutdown);
		} else {
			drop(connection);
		}
		assert_eq!(
			timeout(LIMIT, broker.socket.read(&mut [0]))
				.await
				.unwrap()
				.unwrap(),
			0
		);
		assert!(matches!(
			*state.borrow(),
			ConnectionState::Disconnected {
				reason: DisconnectReason::Aborted,
				..
			}
		));
	}
}

#[tokio::test]
async fn cancelled_upgrade_does_not_capture_a_retry() {
	let (client, connection, mut broker) = Broker::connect(5).await;
	let _original = broker.subscribe(&client, "one").await;
	let mut config = SubscriptionConfig::default();
	config.qos = QoS::ExactlyOnce;
	let upgrade =
		|| client.subscribe_with_config::<Vec<u8>>("one", config.clone());
	let mut pending = Box::pin(upgrade());
	let cancelled = tokio::select! {
		_ = &mut pending => panic!("upgrade completed before SUBACK"),
		request = broker.packet(0x82) => request,
	};
	drop(pending);
	let (result, ()) = tokio::join!(upgrade(), async {
		let retry = broker.packet(0x82).await;
		assert_ne!(&cancelled[..2], &retry[..2]);
		broker.suback(&cancelled, 0x87).await;
		broker.suback(&retry, 2).await;
	});
	let _upgraded = result.unwrap();
	broker.shutdown(connection).await;
}

#[tokio::test]
async fn restoration_deadline_includes_subsequent_connection_attempts() {
	let (client, _connection, mut broker) =
		Broker::open(5, 10, SessionPolicy::Resume).await;
	let _original = broker.subscribe(&client, "data").await;
	broker.lose_session(&client).await;
	broker.reconnect().await;
	broker.packet(0x82).await;
	broker.socket.shutdown().await.unwrap();
	// Accept the transport but never send the second CONNACK.
	let (_socket, _) = timeout(LIMIT, broker.listener.accept())
		.await
		.unwrap()
		.unwrap();
	timeout(
		LIMIT,
		client.connection_state().wait_for(|s| {
			matches!(
				s,
				ConnectionState::Disconnected {
					reason: DisconnectReason::ResubscribeFailed,
					..
				}
			)
		}),
	)
	.await
	.unwrap()
	.unwrap();
}

#[tokio::test]
async fn mqtt5_rejects_broker_only_resume_during_connect() {
	for session in [
		SessionPolicy::Resume,
		SessionPolicy::ResumeFor(Duration::from_secs(30)),
	] {
		let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
		let url = format!(
			"mqtt://{}?client_id=fixture&protocol=5",
			listener.local_addr().unwrap()
		);
		let mut config = MqttClientConfig::from_url(&url).unwrap();
		config.connection.session = session;
		let (result, _socket) =
			tokio::join!(Client::connect_with_config(config), async {
				let (mut socket, _) = listener.accept().await.unwrap();
				assert_eq!(read_packet(&mut socket).await.0, 0x10);
				socket.write_all(&[0x20, 3, 1, 0, 0]).await.unwrap();
				socket
			});
		assert!(matches!(
			result,
			Err(MqttClientError::ConnectionEstablishment(
				ConnectionEstablishmentError::MissingSessionState
			))
		));
	}
}

#[tokio::test]
async fn dropping_connection_while_borrowing_state_does_not_block() {
	let (client, connection, _broker) = Broker::connect(5).await;
	let mut state = client.connection_state();
	let borrowed = state.clone();
	// A synchronous deadlock would also prevent Tokio's timer from firing.
	let (tx, rx) = std::sync::mpsc::channel();
	let thread = std::thread::spawn(move || {
		let guard = borrowed.borrow();
		drop(connection);
		drop(guard);
		tx.send(()).unwrap();
	});
	rx.recv_timeout(LIMIT).unwrap();
	thread.join().unwrap();
	timeout(
		LIMIT,
		state.wait_for(|s| {
			matches!(
				s,
				ConnectionState::Disconnected {
					reason: DisconnectReason::Aborted,
					..
				}
			)
		}),
	)
	.await
	.unwrap()
	.unwrap();
}

#[tokio::test]
async fn lower_suback_grant_requires_a_wire_upgrade() {
	for version in [4, 5] {
		let (client, connection, mut broker) = Broker::connect(version).await;
		let mut config = SubscriptionConfig::default();
		config.qos = QoS::ExactlyOnce;
		let (result, ()) = tokio::join!(
			client.subscribe_with_config::<Vec<u8>>("one", config),
			async {
				let request = broker.packet(0x82).await;
				assert_eq!(request.last(), Some(&2));
				broker.suback(&request, 0).await;
			}
		);
		let _first = result.unwrap();
		let _second = broker.subscribe(&client, "one").await;
		broker.shutdown(connection).await;
	}
}

#[tokio::test]
async fn session_reset_restores_the_grant_before_an_interrupted_upgrade() {
	for version in [4, 5] {
		let (client, connection, mut broker) = Broker::connect(version).await;
		let _first = broker.subscribe(&client, "one").await;
		let mut config = SubscriptionConfig::default();
		config.qos = QoS::ExactlyOnce;
		let mut upgrade = std::pin::pin!(
			client.subscribe_with_config::<Vec<u8>>("one", config)
		);
		tokio::select! {
			_ = &mut upgrade => panic!("upgrade completed before SUBACK"),
			p = broker.packet(0x82) => assert_eq!(p.last(), Some(&2)),
		}
		// Keep the upgrade future alive until restoration chooses its QoS.
		broker.lose_session(&client).await;
		broker.reconnect().await;
		let restored = broker.packet(0x82).await;
		assert_eq!(restored.last(), Some(&1));
		broker.suback(&restored, 1).await;
		assert!(matches!(
			upgrade.await,
			Err(MqttClientError::Subscription(
				SubscriptionError::SubscribeFailed
			))
		));
		let _follower = client.subscribe::<Vec<u8>>("one").await.unwrap();
		broker.shutdown(connection).await;
	}
}

#[tokio::test]
async fn shutdown_during_backoff_skips_restoration() {
	for version in [4, 5] {
		let (client, connection, mut broker) = Broker::connect(version).await;
		let _first = broker.subscribe(&client, "one").await;
		broker.lose_session(&client).await;
		let (result, ()) = tokio::join!(connection.shutdown(), async {
			broker.reconnect().await;
			broker.packet(0xe0).await;
		});
		result.unwrap();
		assert!(matches!(
			*client.connection_state().borrow(),
			ConnectionState::Disconnected {
				reason: DisconnectReason::CleanShutdown,
				..
			}
		));
	}
}

#[tokio::test]
async fn terminal_disconnect_preserves_the_preceding_publish() {
	let (client, _connection, mut broker) = Broker::connect(5).await;
	let mut sub = broker.subscribe(&client, "a").await;
	// One write exercises both backend read batching and the race
	// between the routing inbox and the actor's shutdown command.
	broker
		.socket
		.write_all(&[0x30, 5, 0, 1, b'a', 0, 42, 0xe0, 2, 0x87, 0])
		.await
		.unwrap();
	let event = timeout(LIMIT, sub.receive()).await.unwrap().unwrap();
	assert_eq!(event.message().unwrap().payload, [42]);
	assert!(timeout(LIMIT, sub.receive()).await.unwrap().is_none());
}

#[tokio::test]
async fn capacity_blocked_publish_waits_for_restoration_suback() {
	let (client, _connection, mut broker) = Broker::with_limit(5, 1).await;
	let _sub = broker.subscribe(&client, "reply").await;
	let publisher = client.get_publisher::<Vec<u8>>("out").unwrap();
	let _first = publisher.publish(&vec![0]).await.unwrap();
	broker.packet(0x32).await;

	// Withhold PUBACK and fill the backend until a sender is blocked.
	for i in 1..=10 {
		let payload = vec![i];
		let mut publish = std::pin::pin!(publisher.publish(&payload));
		if let Ok(result) =
			timeout(Duration::from_millis(50), &mut publish).await
		{
			let _receipt = result.unwrap();
			continue;
		}
		broker.lose_session(&client).await;
		broker.reconnect().await;
		let restore = broker.packet(0x82).await;
		assert!(is_pending(publish.as_mut()).await);
		assert!(
			timeout(Duration::from_millis(30), broker.socket.read_u8())
				.await
				.is_err()
		);
		broker.suback(&restore, 1).await;
		let _receipt = timeout(LIMIT, publish).await.unwrap().unwrap();
		let packet = broker.packet(0x32).await;
		assert_eq!(packet.last(), Some(&i));
		broker.ack(0x40, publish_id(&packet)).await;
		return;
	}
	panic!("backend did not apply flow control");
}

#[tokio::test]
async fn zero_capacity_backend_accepts_subscribe_and_publish_by_rendezvous() {
	for version in [4, 5] {
		let (client, connection, mut broker) = Broker::with_capacity(
			version,
			10,
			SessionPolicy::CleanPerConnection,
			0,
		)
		.await;
		let _sub = broker.subscribe(&client, "reply").await;
		let publisher = client.get_publisher::<Vec<u8>>("out").unwrap();
		let _receipt = timeout(LIMIT, publisher.publish(&vec![42]))
			.await
			.unwrap()
			.unwrap();
		let packet = broker.packet(0x32).await;
		assert_eq!(packet.last(), Some(&42));
		broker.ack(0x40, publish_id(&packet)).await;
		broker.shutdown(connection).await;
	}
}

#[tokio::test]
async fn shutdown_during_backoff_unsubscribes_from_a_resumed_session() {
	for version in [4, 5] {
		let (client, connection, mut broker) =
			Broker::open(version, 10, SessionPolicy::Resume).await;
		let _first = broker.subscribe(&client, "one").await;
		broker.lose_session(&client).await;
		let (result, ()) = tokio::join!(connection.shutdown(), async {
			broker.resume().await;
			let request = broker.packet(0xa2).await;
			broker.unsuback(&request).await;
			broker.packet(0xe0).await;
		});
		result.unwrap();
	}
}

#[tokio::test]
async fn shutdown_during_restoration_stops_waiting_for_readiness() {
	let (client, connection, mut broker) = Broker::connect(5).await;
	let _sub = broker.subscribe(&client, "one").await;
	broker.lose_session(&client).await;
	broker.reconnect().await;
	let restore = broker.packet(0x82).await;
	let (result, ()) = tokio::join!(connection.shutdown(), async {
		let request = broker.packet(0xa2).await;
		// A late rejection must not turn shutdown into ResubscribeFailed.
		broker.suback(&restore, 0x80).await;
		broker.unsuback(&request).await;
		broker.packet(0xe0).await;
	});
	result.unwrap();
}

#[cfg(feature = "macros")]
#[tokio::test]
async fn expired_rpc_is_not_admitted_while_the_caller_is_unscheduled() {
	use mqtt_typed_client::{CallOptions, RequestError};

	let (client, connection, mut broker) = Broker::connect(5).await;
	let (caller, ()) = tokio::join!(client.rpc(), async {
		let request = broker.packet(0x82).await;
		broker.suback(&request, 1).await;
	});
	let caller = caller.unwrap();
	broker.lose_session(&client).await;
	let limit = Duration::from_millis(20);
	let data = vec![1];
	let mut call = std::pin::pin!(Probe::call_with(
		&caller,
		"one",
		&data,
		CallOptions::with_timeout(limit)
	));
	assert!(is_pending(call.as_mut()).await);
	// Leave the caller unscheduled until a later publish clears the queue.
	broker.reconnect().await;
	let restore = broker.packet(0x82).await;
	broker.suback(&restore, 1).await;
	let marker = client
		.get_publisher::<Vec<u8>>("marker")
		.unwrap()
		.with_qos(QoS::AtMostOnce);
	let _receipt = timeout(LIMIT, marker.publish(&data))
		.await
		.unwrap()
		.unwrap();
	let packet = broker.packet(0x30).await;
	assert_eq!(&packet[2..8], b"marker");
	assert!(matches!(call.await,
		Err(RequestError::Timeout { elapsed }) if elapsed == limit
	));
	broker.shutdown(connection).await;
}

#[tokio::test]
async fn mqtt3_rejects_publish_properties_even_during_backoff() {
	use mqtt_typed_client::{PublishOptions, errors::CapabilityError};

	let (client, connection, mut broker) = Broker::connect(4).await;
	let publisher = client.get_publisher::<Vec<u8>>("data").unwrap();
	broker.lose_session(&client).await;
	let options = PublishOptions::builder().content_type("text/plain").build();
	let data = vec![1];
	// Saturate the queue before checking the unsupported operation.
	let mut waiting = std::pin::pin!(publisher.publish(&data));
	assert!(is_pending(waiting.as_mut()).await);
	let invalid = || publisher.publish_with(&data, options.clone());
	let result = timeout(Duration::from_millis(50), invalid()).await.unwrap();
	assert!(matches!(
		result,
		Err(MqttClientError::Capability(
			CapabilityError::RequiresV5 { .. }
		))
	));
	drop(connection);
	assert!(waiting.await.is_err());
	assert!(matches!(
		invalid().await,
		Err(MqttClientError::Capability(
			CapabilityError::RequiresV5 { .. }
		))
	));
}

#[tokio::test]
async fn cancelled_upgrade_still_updates_the_grant_after_a_late_suback() {
	for version in [4, 5] {
		let (client, connection, mut broker) = Broker::connect(version).await;
		let _first = broker.subscribe(&client, "one").await;
		let mut config = SubscriptionConfig::default();
		config.qos = QoS::ExactlyOnce;
		let mut upgrade =
			Box::pin(client.subscribe_with_config::<Vec<u8>>("one", config));
		let request = tokio::select! {
			_ = &mut upgrade => panic!("upgrade completed before SUBACK"),
			request = broker.packet(0x82) => request,
		};
		drop(upgrade);
		let _second = client.subscribe::<Vec<u8>>("one").await.unwrap();
		broker.suback(&request, 0).await;
		let _barrier = broker.subscribe(&client, "other").await;
		let (result, ()) =
			tokio::join!(client.subscribe::<Vec<u8>>("one"), async {
				let retry = broker.packet(0x82).await;
				assert_eq!(retry.last(), Some(&1));
				broker.suback(&retry, 1).await;
			});
		let _third = result.unwrap();
		broker.shutdown(connection).await;
	}
}

#[tokio::test]
async fn transport_loss_after_unsubscribe_interrupts_disconnect_promptly() {
	for version in [4, 5] {
		let (client, connection, mut broker) = Broker::connect(version).await;
		let _sub = broker.subscribe(&client, "data").await;
		let (result, ()) = tokio::join!(
			timeout(Duration::from_secs(1), connection.shutdown()),
			async {
				broker.packet(0xa2).await;
				broker.socket.shutdown().await.unwrap();
			}
		);
		assert!(matches!(
			result.unwrap(),
			Err(MqttClientError::ShutdownInterrupted)
		));
		assert!(matches!(
			*client.connection_state().borrow(),
			ConnectionState::Disconnected {
				reason: DisconnectReason::ShutdownInterrupted,
				..
			}
		));
	}
}

#[cfg(feature = "macros")]
#[tokio::test]
async fn rejected_options_do_not_conflict_with_an_immediate_retry() {
	use mqtt_typed_client::SubscriptionBuilder;

	let (client, connection, mut broker) = Broker::connect(5).await;
	let initial = SubscriptionBuilder::<Probe, _>::new(
		client.clone(),
		"probe/test".try_into().unwrap(),
	)
	.with_no_local(true);
	let (result, ()) = tokio::join!(initial.subscribe::<Vec<u8>>(), async {
		let request = broker.packet(0x82).await;
		broker.suback(&request, 0x87).await;
	});
	assert!(matches!(
		result,
		Err(MqttClientError::Subscription(
			SubscriptionError::Rejected { .. }
		))
	));
	let (result, ()) =
		tokio::join!(client.subscribe::<Vec<u8>>("probe/test"), async {
			let unsubscribe = broker.packet(0xa2).await;
			broker.unsuback(&unsubscribe).await;
			let request = broker.packet(0x82).await;
			broker.suback(&request, 1).await;
		});
	let _retry = result.unwrap();
	broker.shutdown(connection).await;
}

#[tokio::test]
async fn concurrent_subscriptions_survive_two_clean_reconnects() {
	use std::collections::HashSet;

	for version in [4, 5] {
		let (client, connection, mut broker) = Broker::connect(version).await;
		let _anchor = broker.subscribe(&client, "anchor").await;
		// Fill the capacity-one command channel before the actor gets a turn.
		let mut setup = std::pin::pin!(async {
			tokio::join!(
				client.subscribe::<Vec<u8>>("one"),
				client.subscribe::<Vec<u8>>("two"),
				client.subscribe::<Vec<u8>>("three"),
				client.subscribe::<Vec<u8>>("four"),
			)
		});
		assert!(is_pending(setup.as_mut()).await);
		// The remaining callers have passed wait_connected but cannot
		// submit their commands until we poll them again in backoff.
		broker.lose_session(&client).await;
		let mut first = HashSet::new();
		let results = tokio::select! {
			results = &mut setup => results,
			_ = async {
				broker.reconnect().await;
				loop {
					let name = broker.accept_subscription().await;
					assert!(first.insert(name.clone()), "duplicate {name}");
				}
			} => unreachable!(),
		};
		// Only the first command could have reached the old session.
		assert!(results.1.is_ok() && results.2.is_ok() && results.3.is_ok());
		let mut expected = HashSet::from(["anchor", "two", "three", "four"]);
		if results.0.is_ok() {
			expected.insert("one");
		}
		assert_eq!(first, expected.into_iter().map(String::from).collect());

		broker.lose_session(&client).await;
		broker.reconnect().await;
		let mut state = client.connection_state();
		let connected =
			state.wait_for(|s| matches!(s, ConnectionState::Connected { .. }));
		timeout(LIMIT, async {
			tokio::select! {
				result = connected => { result.unwrap(); }
				_ = async {
					loop {
						let name = broker.accept_subscription().await;
						assert!(first.remove(&name), "unexpected {name}");
					}
				} => unreachable!(),
			}
		})
		.await
		.unwrap();
		assert!(first.is_empty(), "missing {first:?}");
		broker.shutdown(connection).await;
	}
}

#[cfg(feature = "macros")]
mod custom_patterns {
	use mqtt_typed_client::{
		FromMqttMessage, MessageMeta, TopicPatternPath, extract_topic_parameter,
	};
	use mqtt_typed_client_macros::mqtt_topic;

	use super::*;

	#[mqtt_topic("sensors/{location}/{sensor_id}")]
	struct Reading {
		location: String,
		sensor_id: u32,
		payload: Vec<u8>,
	}

	#[tokio::test]
	async fn reordered_patterns_bind_publish_and_decode_by_name() {
		let layout = "prod/{sensor_id}/at/{location}";
		for version in [4, 5] {
			let (client, connection, mut broker) =
				Broker::connect(version).await;
			let readings = client.reading();
			let builder = readings.subscription();
			let subscription = if version == 4 {
				builder.for_location("lab").with_pattern(layout).unwrap()
			} else {
				builder.with_pattern(layout).unwrap().for_location("lab")
			};
			let (sub, ()) = tokio::join!(subscription.subscribe(), async {
				let request = broker.packet(0x82).await;
				assert_eq!(broker.filter(&request), "prod/+/at/lab");
				broker.suback(&request, 1).await;
			});
			let mut sub = sub.unwrap();
			let publisher = readings
				.get_publisher_to(layout, "lab", 42)
				.unwrap()
				.with_qos(QoS::AtMostOnce);
			let _receipt = publisher.publish(&vec![7]).await.unwrap();
			let body = broker.packet(0x30).await;
			// Verify the wire topic independently before echoing the packet.
			let len = u16::from_be_bytes([body[0], body[1]]) as usize;
			assert_eq!(&body[2..2 + len], b"prod/42/at/lab");
			let mut packet = vec![0x30, body.len() as u8];
			packet.extend(body);
			broker.socket.write_all(&packet).await.unwrap();
			let event = timeout(LIMIT, sub.receive()).await.unwrap().unwrap();
			let reading = event.message().unwrap();
			assert_eq!(reading.location, "lab");
			assert_eq!(reading.sensor_id, 42);
			assert_eq!(reading.payload, [7]);

			let wrong = "prod/{sensor_id}/at/{room}";
			assert!(readings.subscription().with_pattern(wrong).is_err());
			assert!(readings.get_publisher_to(wrong, "lab", 42).is_err());
			assert!(Reading::last_will_to(wrong, "lab", 42, vec![7]).is_err());
			broker.shutdown(connection).await;
		}
	}

	#[mqtt_topic("greetings/{language}/{sender}")]
	struct Greeting {
		language: String,
		sender: String,
		payload: Vec<u8>,
	}

	#[test]
	fn raw_mqtt_filters_still_decode_positionally() {
		let pattern: TopicPatternPath = Greeting::MQTT_PATTERN.parse().unwrap();
		let matched = pattern.try_match_str("greetings/en/alice").unwrap();
		let greeting = <Greeting as FromMqttMessage<_, ()>>::from_mqtt_message(
			matched,
			MessageMeta::new(QoS::AtMostOnce, false, false).into(),
			vec![1],
		)
		.unwrap();
		assert_eq!(greeting.language, "en");
		assert_eq!(greeting.sender, "alice");
	}

	#[test]
	fn reordered_string_fields_and_last_will_keep_their_meaning() {
		let layout = "dev/{sender}/speaks/{language}";
		let will =
			Greeting::last_will_to(layout, "en", "alice", vec![3]).unwrap();
		assert_eq!(will.topic, "dev/alice/speaks/en");
		let pattern: TopicPatternPath = layout.parse().unwrap();
		let matched = pattern.try_match_str("dev/bob/speaks/fr").unwrap();
		let first =
			extract_topic_parameter::<String, ()>(&matched, 0, "language")
				.unwrap();
		assert_eq!(first, "bob");
		let greeting = <Greeting as FromMqttMessage<_, ()>>::from_mqtt_message(
			matched,
			MessageMeta::new(QoS::AtMostOnce, false, false).into(),
			vec![9],
		)
		.unwrap();
		assert_eq!(greeting.language, "fr");
		assert_eq!(greeting.sender, "bob");
		assert_eq!(greeting.payload, [9]);
	}
}
