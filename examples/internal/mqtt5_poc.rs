//! Live harness for the experimental `backend-mqtt5` proof of concept.
//!
//! Run against the dev broker (`dev/docker-compose.yml`):
//!
//! ```text
//! cargo run --no-default-features \
//!     --features backend-mqtt5,macros,json \
//!     --example mqtt5_poc
//! ```
//!
//! **It deliberately names no backend**, so the same run works on the default
//! one:
//!
//! ```text
//! cargo run --features macros,json --example mqtt5_poc
//! ```
//!
//! That A/B is the point. Running both against the same broker and the same
//! stimulus is what separates "this backend is slow" from "the broker is slow",
//! and it is what caught a `meta.v5` divergence that no unit test could see.
//!
//! It exercises the three things no unit test can see — a real CONNECT, a real
//! round trip with MQTT 5 metadata, and the synthesized disconnect — and prints
//! the timing of the last one, which is the number the PoC exists to produce.
//!
//! To watch the disconnect path, kick the session from another shell while this
//! is running:
//!
//! ```text
//! curl -u admin:public -X POST \
//!     http://localhost:18083/api/v5/clients/mqtt5_poc/kickout
//! ```

use std::time::{Duration, Instant};

use mqtt_typed_client::{
	JsonSerializer, MessageMeta, MqttClient, ReceiveEvent,
};
use mqtt_typed_client_macros::mqtt_topic;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Debug)]
struct Reading {
	celsius: f64,
}

#[derive(Debug)]
#[mqtt_topic("poc/{room}/temperature")]
pub struct RoomTemperature {
	room: String,
	payload: Reading,
	/// Declared so the round trip can prove the v5 property block survives the
	/// adapter — the one thing no unit test can check.
	meta: MessageMeta,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
	tracing_subscriber::fmt()
		.with_env_filter(
			tracing_subscriber::EnvFilter::try_from_default_env()
				.unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
		)
		.init();

	// `protocol=5` is not optional here: v0 of this backend rejects a v4
	// request at lowering rather than speaking an untested protocol.
	let url = "mqtt://localhost:1883?client_id=mqtt5_poc&protocol=5";
	println!("connecting to {url}");

	let (client, connection) =
		MqttClient::<JsonSerializer>::connect(url).await?;
	println!("CONNECTED");

	let topic = client.room_temperature();
	let mut subscriber = topic.subscribe().await?;
	println!("SUBSCRIBED to poc/+/temperature");

	tokio::time::sleep(Duration::from_millis(300)).await;
	let _receipt = topic.publish("kitchen", &Reading { celsius: 21.5 }).await?;
	println!("PUBLISHED");

	// One round trip, with the metadata that is the whole point of the typed
	// client: if the v5 property block does not survive the adapter, it shows
	// up here and nowhere else.
	match tokio::time::timeout(Duration::from_secs(5), subscriber.receive())
		.await
	{
		| Ok(Some(ReceiveEvent::Message(message))) => {
			println!(
				"RECEIVED room={} celsius={} qos={:?} retain={} v5_meta={}",
				message.room,
				message.payload.celsius,
				message.meta.qos,
				message.meta.retain,
				message.meta.v5.is_some(),
			);
		}
		| Ok(other) => println!("UNEXPECTED first event: {other:?}"),
		| Err(_) => {
			println!("TIMEOUT waiting for the round trip — the bridge is dead");
			return Ok(());
		}
	}

	println!(
		"\nnow kick the session to watch the synthesized disconnect:\n  curl \
		 -u admin:public -X POST \
		 http://localhost:18083/api/v5/clients/mqtt5_poc/kickout\n"
	);

	let waiting_since = Instant::now();
	match tokio::time::timeout(Duration::from_secs(60), subscriber.receive())
		.await
	{
		| Ok(event) => {
			println!("event after {:?}: {event:?}", waiting_since.elapsed())
		}
		| Err(_) => println!("no further event within 60s"),
	}

	connection.shutdown().await?;
	Ok(())
}
