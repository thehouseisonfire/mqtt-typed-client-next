//! Integration test for the RPC caller machinery (registry + dispatch task),
//! independent of the macro codegen and the responder.
//!
//! It exercises the round-trip at the core-handle level: register a pending
//! call, publish a message to the caller's OWN response topic carrying the
//! correlation token as `correlation_data`, and assert the dispatch task routes
//! the raw payload back to `await_reply`. No responder is involved — the test
//! plays the broker-echo itself (see `docs/DESIGN_RPC.md` §3, "self-contained
//! caller test").
//!
//! Requires an MQTT 5 broker on `localhost:1883`; degrades gracefully to a
//! no-op when none is reachable (like the other integration tests), except when
//! `MQTT_REQUIRE_BROKER` is set.

use std::time::Duration;

use mqtt_typed_client::{
	MessageSerializer, MqttClient, PublishOptions, WincodeSerializer,
};
use wincode::{SchemaRead, SchemaWrite};

#[derive(SchemaWrite, SchemaRead, Debug, Clone, PartialEq)]
struct Ping {
	seq: u64,
	note: String,
}

#[tokio::test]
async fn rpc_caller_round_trips_reply_via_correlation_token() {
	let base = std::env::var("MQTT_BROKER_URL")
		.unwrap_or_else(|_| "mqtt://localhost:1883".to_string());
	// RPC is v5-only.
	let url = format!("{base}?client_id=test_rpc_caller&protocol=5");

	let (client, connection) =
		match MqttClient::<WincodeSerializer>::connect(&url).await {
			| Ok(pair) => pair,
			| Err(e) => {
				assert!(
					std::env::var("MQTT_REQUIRE_BROKER").is_err(),
					"MQTT_REQUIRE_BROKER is set but connecting failed: {e:?}"
				);
				println!(
					"Connection failed (expected without a broker): {e:?}"
				);
				return;
			}
		};

	let rpc = client.rpc().await.expect("RPC setup on a v5 connection");

	// Register an in-flight call and grab its correlation token.
	let pending = rpc.register();
	let token = pending.token_bytes();

	// Play the responder: publish to the caller's OWN response topic, echoing
	// the token. The dispatch task must route this back to `pending`.
	let sent = Ping {
		seq: 7,
		note: "pong".to_string(),
	};
	let options = PublishOptions::builder()
		.correlation_data(token.to_vec())
		.build();
	let _receipt = client
		.get_publisher::<Ping>(rpc.response_topic())
		.expect("publisher for the response topic")
		.publish_with(&sent, options)
		.await
		.expect("publish the synthetic reply");

	let payload = pending
		.await_reply(Duration::from_secs(2))
		.await
		.expect("dispatch routed the reply back before timeout");

	let decoded: Ping = WincodeSerializer::default()
		.deserialize(&payload)
		.expect("reply payload decodes as the sent type");
	assert_eq!(decoded, sent, "correlation-routed payload must round-trip");

	connection.shutdown().await.expect("shutdown");
}
