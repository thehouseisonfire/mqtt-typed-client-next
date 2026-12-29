//! Full RPC round-trip at the CORE-handle level: a hand-written responder and a
//! hand-written caller (no macro codegen yet). Exercises
//! `MqttRpcResponder::{new,receive}`, `RpcRequest::respond` (correlation echo),
//! and the caller registry/dispatch together.
//!
//! Requires an MQTT 5 broker on `localhost:1883`; degrades gracefully when none
//! is reachable, except when `MQTT_REQUIRE_BROKER` is set.

use std::sync::Arc;
use std::time::Duration;

use mqtt_typed_client::{
	FromMqttMessage, MessageConversionError, MessageMeta, MessageSerializer,
	MqttClient, MqttRpcResponder, PublishOptions, ReceiveEvent,
	WincodeSerializer,
};
use mqtt_typed_client_core::topic::topic_match::TopicMatch;
use wincode::{SchemaRead, SchemaWrite};

/// Request body. Param-less topic, so the message type IS the payload type and
/// `from_mqtt_message` just forwards the decoded payload — the shape the macro
/// would otherwise generate.
#[derive(SchemaWrite, SchemaRead, Debug, Clone, PartialEq)]
struct Double {
	value: u64,
}

impl<DE> FromMqttMessage<Double, DE> for Double {
	fn from_mqtt_message(
		_topic: Arc<TopicMatch>,
		_meta: Arc<MessageMeta>,
		payload: Double,
	) -> Result<Self, MessageConversionError<DE>> {
		Ok(payload)
	}
}

#[derive(SchemaWrite, SchemaRead, Debug, Clone, PartialEq)]
struct Doubled {
	result: u64,
}

#[tokio::test]
async fn rpc_full_round_trip_caller_and_responder() {
	let base = std::env::var("MQTT_BROKER_URL")
		.unwrap_or_else(|_| "mqtt://localhost:1883".to_string());
	let url = format!("{base}?client_id=test_rpc_round_trip&protocol=5");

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

	let request_topic = "rpc/test/double";
	let rpc = client.rpc().await.expect("RPC caller setup");

	// Responder side: subscribe, then serve exactly one request.
	let mut responder =
		MqttRpcResponder::<Double, Double, Doubled, WincodeSerializer>::new(
			client.clone(),
			request_topic,
		)
		.await
		.expect("responder setup");

	let server = tokio::spawn(async move {
		while let Some(event) = responder.receive().await {
			if let ReceiveEvent::Message(request) = event {
				let reply = Doubled {
					result: request.value * 2,
				};
				let _receipt = request.respond(&reply).await.expect("respond");
				return;
			}
		}
	});

	// Caller side: publish a request carrying this caller's response topic + a
	// correlation token, then await the routed reply.
	let pending = rpc.register();
	let options = PublishOptions::builder()
		.response_topic(rpc.response_topic())
		.correlation_data(pending.token_bytes().to_vec())
		.build();
	let _receipt = client
		.get_publisher::<Double>(request_topic)
		.expect("request publisher")
		.publish_with(&Double { value: 21 }, options)
		.await
		.expect("publish request");

	let payload = pending
		.await_reply(Duration::from_secs(3))
		.await
		.expect("reply routed back before timeout");
	let reply: Doubled = WincodeSerializer::default()
		.deserialize(&payload)
		.expect("reply decodes");
	assert_eq!(reply.result, 42, "responder must double the request value");

	server.await.expect("responder task");
	connection.shutdown().await.expect("shutdown");
}
