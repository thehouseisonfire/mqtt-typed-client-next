//! End-to-end test of the `#[mqtt_topic(..., response = ...)]` RPC codegen:
//! the static layer, the caller facade (`rpc.get_temp().call(..)`), and the
//! responder facade (`client.get_temp().responder()`), plus a compile-guard for
//! the `serializer = ...` RPC path.
//!
//! Requires an MQTT 5 broker on `localhost:1883`; degrades gracefully when none
//! is reachable, except when `MQTT_REQUIRE_BROKER` is set.

use bincode::{Decode, Encode};
use mqtt_typed_client::{
	BincodeSerializer, JsonSerializer, MqttClient, MqttRpcCaller, ReceiveEvent,
};
use mqtt_typed_client_macros::mqtt_topic;
use serde::{Deserialize, Serialize};

#[derive(Encode, Decode, Debug)]
struct TempQuery {
	unit: String,
}

#[derive(Encode, Decode, Debug, PartialEq)]
struct TempReply {
	value: f64,
}

/// RPC endpoint on the client's default serializer (Bincode).
#[mqtt_topic("devices/{device_id}/rpc/get_temp", response = TempReply)]
struct GetTemp {
	device_id: String,
	payload: TempQuery,
}

#[derive(Serialize, Deserialize, Debug)]
struct JsonQuery {
	n: i32,
}

#[derive(Serialize, Deserialize, Debug)]
struct JsonReply {
	n: i32,
}

/// RPC endpoint overriding the serializer — exercises the `serializer = S`
/// codegen path (decode via `S::default()`, responder via
/// `clone_with_serializer::<S>()`). Compile-guarded below, not run.
#[allow(dead_code)]
#[mqtt_topic("svc/{id}/rpc", response = JsonReply, serializer = JsonSerializer)]
struct JsonRpc {
	id: String,
	payload: JsonQuery,
}

/// The `serializer = S` RPC surface must compile on all three entry points.
/// Never called; its existence is the assertion.
#[allow(dead_code)]
async fn json_rpc_surface_compiles(
	client: MqttClient<BincodeSerializer>,
	rpc: MqttRpcCaller<BincodeSerializer>,
) {
	let query = JsonQuery { n: 1 };
	let _static = JsonRpc::call(&rpc, "dev", &query).await;
	let _facade = rpc.json_rpc().call("dev", &query).await;
	let _responder = client.json_rpc().responder().await;
}

#[tokio::test]
async fn rpc_macro_full_round_trip() {
	let base = std::env::var("MQTT_BROKER_URL")
		.unwrap_or_else(|_| "mqtt://localhost:1883".to_string());
	let url = format!("{base}?client_id=test_rpc_macro&protocol=5");

	let (client, connection) =
		match MqttClient::<BincodeSerializer>::connect(&url).await {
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

	let rpc = client.rpc().await.expect("RPC caller setup");

	// Responder facade: serve one request, doubling nothing — just echo a temp.
	let mut responder = client
		.get_temp()
		.responder()
		.await
		.expect("responder setup");
	let server = tokio::spawn(async move {
		while let Some(event) = responder.receive().await {
			if let ReceiveEvent::Message(request) = event {
				// `request` derefs to `GetTemp`: topic param + payload.
				assert_eq!(request.device_id, "dev42");
				assert_eq!(request.payload.unit, "C");
				let reply = TempReply { value: 21.5 };
				let _ = request.respond(&reply).await.expect("respond");
				return;
			}
		}
	});

	// Caller facade: `rpc.get_temp().call(..)`. The reply type flows from
	// `response = TempReply`, never named at the call site.
	let reply = rpc
		.get_temp()
		.call(
			"dev42",
			&TempQuery {
				unit: "C".to_string(),
			},
		)
		.await
		.expect("RPC call resolved");
	assert_eq!(reply, TempReply { value: 21.5 });

	server.await.expect("responder task");
	connection.shutdown().await.expect("shutdown");
}
