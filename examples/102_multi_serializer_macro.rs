//! # Multi-Serializer with Macro Support
//!
//! Demonstrates using different serializers for different topics
//! via the #[mqtt_topic] macro with serializer attribute.
//!
//! This shows the high-level API where serializer is part of the
//! message type definition. Both topics use the typed-client facade
//! (`client.modern_sensor()` / `client.legacy_device()`), including the one
//! that overrides the serializer -- the facade is generated the same way
//! whether the topic uses the client's default serializer or its own.

mod shared;

use mqtt_typed_client::{
	JsonSerializer, MqttClient, ReceiveEvent, WincodeSerializer,
};
use mqtt_typed_client_macros::mqtt_topic;
use serde::{Deserialize, Serialize};
use wincode::{SchemaRead, SchemaWrite};

/// Modern binary data using Wincode (default from client)
#[derive(SchemaWrite, SchemaRead, Debug)]
struct BinaryData {
	value: u64,
	timestamp: u64,
}

/// Modern topic using default serializer (Wincode from client)
#[mqtt_topic("modern/sensors/{sensor_id}/data")]
struct ModernSensor {
	sensor_id: u32,
	payload: BinaryData,
}

/// Legacy JSON data for backward compatibility
#[derive(Serialize, Deserialize, Debug)]
struct LegacyData {
	message: String,
	count: i32,
}

/// Legacy topic explicitly using JSON serializer
#[mqtt_topic("legacy/devices/{device_id}/status", serializer = JsonSerializer)]
struct LegacyDevice {
	device_id: String,
	payload: LegacyData,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
	shared::tracing::setup(None);

	println!("Testing multi-serializer with macro support...\n");

	// Connect with Wincode as default serializer
	let connection_url = shared::config::build_url("multi_serializer_macro");
	let (client, connection) =
		MqttClient::<WincodeSerializer>::connect(&connection_url)
			.await
			.inspect_err(|e| {
				shared::config::print_connection_error(&connection_url, e);
			})?;

	println!("✓ Connected with WincodeSerializer as default");

	// Subscribe to modern sensor via the facade (uses default Wincode).
	let mut modern_sub = client.modern_sensor().subscribe().await?;
	println!("✓ Subscribed to 'modern/sensors/+/data' with WincodeSerializer");

	// Subscribe to legacy device via the facade too -- the topic overrides the
	// serializer with JSON, and the facade is generated for it all the same.
	let mut legacy_sub = client.legacy_device().subscribe().await?;
	println!(
		"✓ Subscribed to 'legacy/devices/+/status' with JsonSerializer (from \
		 macro)"
	);

	// Small delay to ensure subscriptions are ready
	tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;

	// Publish modern sensor data (Wincode)
	let modern_data = BinaryData {
		value: 42,
		timestamp: 1234567890,
	};
	let _ = client.modern_sensor().publish(101, &modern_data).await?;
	println!("✓ Published modern sensor data with WincodeSerializer");

	// Publish legacy device data (JSON via macro)
	let legacy_data = LegacyData {
		message: "System operational".to_string(),
		count: 5,
	};
	let _ = client
		.legacy_device()
		.publish("device-abc", &legacy_data)
		.await?;
	println!("✓ Published legacy device data with JsonSerializer (from macro)");

	// Receive messages
	println!("\nWaiting for messages...");

	tokio::select! {
		Some(event) = modern_sub.receive() => {
			match event {
				ReceiveEvent::Message(msg) => {
					println!("✓ Received modern sensor {}: value={}, timestamp={}",
						msg.sensor_id, msg.payload.value, msg.payload.timestamp);
				}
				ReceiveEvent::DecodeFailed(e) => println!("✗ Failed to deserialize modern data: {e:?}"),
				ReceiveEvent::Lagged { missed } => println!("… modern lagged: {missed} dropped"),
				_ => {}
			}
		}
		Some(event) = legacy_sub.receive() => {
			match event {
				ReceiveEvent::Message(msg) => {
					println!("✓ Received legacy device {}: message='{}', count={}",
						msg.device_id, msg.payload.message, msg.payload.count);
				}
				ReceiveEvent::DecodeFailed(e) => println!("✗ Failed to deserialize legacy data: {e:?}"),
				ReceiveEvent::Lagged { missed } => println!("… legacy lagged: {missed} dropped"),
				_ => {}
			}
		}
	}

	// Wait for second message
	tokio::select! {
		Some(event) = modern_sub.receive() => {
			match event {
				ReceiveEvent::Message(msg) => {
					println!("✓ Received modern sensor {}: value={}, timestamp={}",
						msg.sensor_id, msg.payload.value, msg.payload.timestamp);
				}
				ReceiveEvent::DecodeFailed(e) => println!("✗ Failed to deserialize modern data: {e:?}"),
				ReceiveEvent::Lagged { missed } => println!("… modern lagged: {missed} dropped"),
				_ => {}
			}
		}
		Some(event) = legacy_sub.receive() => {
			match event {
				ReceiveEvent::Message(msg) => {
					println!("✓ Received legacy device {}: message='{}', count={}",
						msg.device_id, msg.payload.message, msg.payload.count);
				}
				ReceiveEvent::DecodeFailed(e) => println!("✗ Failed to deserialize legacy data: {e:?}"),
				ReceiveEvent::Lagged { missed } => println!("… legacy lagged: {missed} dropped"),
				_ => {}
			}
		}
	}

	connection.shutdown().await?;
	println!("\n✓ Macro-based multi-serializer test completed successfully!");

	Ok(())
}
