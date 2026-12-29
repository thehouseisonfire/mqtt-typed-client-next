//! End-to-end test of the `#[mqtt_topic(..., response = ...)]` RPC codegen:
//! the static layer, the caller facade (`rpc.get_temp().call(..)`), and the
//! responder facade (`client.get_temp().responder()`), plus a compile-guard for
//! the `serializer = ...` RPC path.
//!
//! Requires an MQTT 5 broker on `localhost:1883`; degrades gracefully when none
//! is reachable, except when `MQTT_REQUIRE_BROKER` is set.

use mqtt_typed_client::{
	JsonSerializer, MqttClient, MqttRpcCaller, ReceiveEvent, ServeOptions,
	WincodeSerializer,
};
use mqtt_typed_client_macros::mqtt_topic;
use serde::{Deserialize, Serialize};
use wincode::{SchemaRead, SchemaWrite};

#[derive(SchemaWrite, SchemaRead, Debug)]
struct TempQuery {
	unit: String,
}

#[derive(SchemaWrite, SchemaRead, Debug, PartialEq)]
struct TempReply {
	value: f64,
}

/// RPC endpoint on the client's default serializer (Wincode).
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

/// The `serializer = S` RPC surface must compile on every entry point. Never
/// called; its existence is the assertion — in particular it guards the S1
/// where-clause trap (`serve*` must name `<S as MessageSerializer<P>>::
/// DeserializeError`, not `F::DeserializeError`, or these `serve*` lines fail to
/// compile for a custom serializer while the default path still builds).
#[allow(dead_code)]
async fn json_rpc_surface_compiles(
	client: MqttClient<WincodeSerializer>,
	rpc: MqttRpcCaller<WincodeSerializer>,
) {
	let query = JsonQuery { n: 1 };
	let _static = JsonRpc::call(&rpc, "dev", &query).await;
	let _facade = rpc.json_rpc().call("dev", &query).await;
	let _responder = client.json_rpc().responder().await;
	let _responder_shared = client.json_rpc().responder_shared("workers").await;

	// `json_handler` is a fn item (Copy), so it can feed every serve* entry
	// point below without move errors.
	// Static serve* surface.
	let _serve = JsonRpc::serve(&client, json_handler);
	let _serve_shared = JsonRpc::serve_shared(&client, "workers", json_handler);
	let _serve_with =
		JsonRpc::serve_with(&client, json_handler, ServeOptions::default());
	let _serve_shared_with = JsonRpc::serve_shared_with(
		&client,
		"workers",
		json_handler,
		ServeOptions::default(),
	);
	// Facade serve* surface (each takes the facade by value → `'static` future,
	// spawnable; a fresh facade per call).
	let _f_serve = client.json_rpc().serve(json_handler);
	let _f_serve_shared =
		client.json_rpc().serve_shared("workers", json_handler);
	let _f_serve_with = client
		.json_rpc()
		.serve_with(json_handler, ServeOptions::default());
	let _f_serve_shared_with = client.json_rpc().serve_shared_with(
		"workers",
		json_handler,
		ServeOptions::default(),
	);
}

/// Handler fn item for the `serializer = S` serve* compile guard.
#[allow(dead_code)]
async fn json_handler(req: JsonRpc) -> JsonReply {
	JsonReply { n: req.payload.n }
}

#[tokio::test]
async fn rpc_macro_full_round_trip() {
	let base = std::env::var("MQTT_BROKER_URL")
		.unwrap_or_else(|_| "mqtt://localhost:1883".to_string());
	let url = format!("{base}?client_id=test_rpc_macro&protocol=5");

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
