//! # MQTT 5 PUBLISH Properties
//!
//! The v5 counterpart to [`009_message_metadata`]: that example reads the
//! v4 header metadata (QoS/retain/dup); this one connects with `protocol=5`,
//! attaches MQTT 5 PUBLISH properties on the way out, and reads them back on
//! the way in.
//!
//! Two surfaces:
//! - **Publish** — [`PublishOptions`] carries the v5 properties: user
//!   properties, content type, message-expiry interval, payload format.
//!   `publish_with(data, options)` sends them; a plain `publish(data)` sends
//!   none.
//! - **Receive** — the `meta: MessageMeta` field's `v5: Option<Mqtt5Meta>`
//!   exposes the same properties as the broker forwarded them, plus the
//!   subscription identifiers the broker assigned.
//!
//! v5 properties are **MQTT 5 only**: on a v4 connection `publish_with` returns
//! `CapabilityError::RequiresV5` rather than silently dropping them — so the
//! `protocol=5` on the connection URL is load-bearing, not decoration.
//!
//! Topic pattern: `sensors/{device}/reading`

mod shared;

use std::time::Duration;

use bincode::{Decode, Encode};
use mqtt_typed_client::{
	BincodeSerializer, MessageMeta, MqttClient, PublishOptions, ReceiveEvent,
};
use mqtt_typed_client_macros::mqtt_topic;

#[derive(Encode, Decode, Debug)]
struct Reading {
	celsius: f64,
}

/// The `meta` field is filled by the library; read `meta.v5` for the MQTT 5
/// properties (`None` on a v4 message).
#[mqtt_topic("sensors/{device}/reading")]
struct SensorReading {
	device: String,
	payload: Reading,
	meta: MessageMeta,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
	shared::tracing::setup(None);

	// v5 properties require an MQTT 5 connection.
	let connection_url = format!(
		"{}&protocol=5",
		shared::config::build_url("mqtt5_properties")
	);
	println!("Connecting (MQTT 5) to: {connection_url}");

	let (client, connection) =
		MqttClient::<BincodeSerializer>::connect(&connection_url)
			.await
			.inspect_err(|e| {
				shared::config::print_connection_error(&connection_url, e);
			})?;
	println!("- Connected\n");

	let topic_client = client.sensor_reading();
	let mut subscriber = topic_client.subscribe().await?;
	println!("Subscribed to: sensors/+/reading");

	tokio::time::sleep(Duration::from_millis(500)).await;

	// Attach MQTT 5 properties to this publish. Each is optional; set only what
	// the message needs. A plain `publish(..)` would send none of these.
	let options = PublishOptions::builder()
		.user_property("unit", "celsius")
		.user_property("firmware", "1.4.2")
		.content_type("application/x-reading")
		.message_expiry(Duration::from_secs(60))
		.build();

	let _ = topic_client
		.publish_with("thermostat-1", &Reading { celsius: 21.7 }, options)
		.await?;
	println!("Published reading with v5 properties\n");

	println!("Waiting for the message...");
	if let Some(ReceiveEvent::Message(reading)) = subscriber.receive().await {
		println!("Device {}: {} C", reading.device, reading.payload.celsius);

		match &reading.meta.v5 {
			| Some(v5) => {
				println!("  MQTT 5 properties:");
				for (key, value) in &v5.user_properties {
					println!("    user property: {key} = {value}");
				}
				println!("    content type:   {:?}", v5.content_type);
				println!("    payload format: {:?}", v5.payload_format);
				println!("    message expiry: {:?}", v5.message_expiry);
				println!(
					"    subscription ids: {:?}",
					v5.subscription_identifiers
				);
			}
			| None => println!("  (no v5 properties — is the broker MQTT 5?)"),
		}
	}

	connection.shutdown().await?;
	println!("\n- Goodbye!");
	Ok(())
}
