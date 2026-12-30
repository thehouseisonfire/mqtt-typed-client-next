//! # Custom Topic Patterns - MQTT Typed Client
//!
//! This example demonstrates how to override default topic patterns while
//! maintaining type safety and parameter compatibility.
//!
//! The `#[mqtt_topic]` macro generates a default pattern, but you can use
//! custom patterns for different environments, multi-tenant systems, or
//! legacy compatibility.
//!
//! ## Key APIs demonstrated:
//!
//! - **Custom subscription**: `.with_pattern()` instead of `.subscribe()`
//! - **Custom publishing**: `.get_publisher_to()` instead of `.publish()`
//! - **Custom Last Will**: `.last_will_to()` instead of `.last_will()`
//!
//! Keep each wildcard's name and kind. The runtime layout places sender
//! first, while method arguments stay in the original language, sender order.

mod shared;

use mqtt_typed_client::{MqttClient, QoS, ReceiveEvent, WincodeSerializer};
use mqtt_typed_client_macros::mqtt_topic;
use wincode::{SchemaRead, SchemaWrite};

/// Message payload - automatically serialized/deserialized with wincode
#[derive(SchemaWrite, SchemaRead, Debug, Clone)]
struct Message {
	text: String,
}

/// Topic structure with automatic parameter extraction from MQTT topic path
///
/// **Default pattern**: "greetings/{language}/{sender}"
/// **Default MQTT pattern**: "greetings/+/+" (for broker subscription)
///
/// The custom layout adds a prefix and swaps the named wildcards.
#[mqtt_topic("greetings/{language}/{sender}")]
pub struct GreetingTopic {
	language: String,
	sender: String,
	payload: Message, // Automatically deserialized message payload
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
	// Initialize tracing - respects RUST_LOG environment variable
	shared::tracing::setup(None);

	println!("Starting Custom Topic Patterns example...\n");

	// === 1. CONNECTION ===
	let connection_url = shared::config::build_url("custom_patterns");
	println!("Connecting to MQTT broker: {connection_url}");

	let (client, connection) =
		MqttClient::<WincodeSerializer>::connect(&connection_url)
			.await
			.inspect_err(|e| {
				shared::config::print_connection_error(&connection_url, e);
			})?;

	println!("Connected to MQTT broker");

	// Get typed topic client for GreetingTopic structure
	let topic_client = client.greeting_topic();

	println!("Default pattern: {}", GreetingTopic::TOPIC_PATTERN);
	println!("Default MQTT pattern: {}\n", GreetingTopic::MQTT_PATTERN);

	// === 2. CUSTOM SUBSCRIPTION WITH .with_pattern() ===
	// Instead of: topic_client.subscribe().await?
	// Use: topic_client.subscription().with_pattern().subscribe().await?

	println!("Setting up custom subscription with environment prefix...");

	let layout = "dev/greetings/{sender}/{language}";
	// Keep retained greetings and other runs out of this subscription.
	let sender = shared::config::get_client_id("dev_user");
	let language = "rust";
	let mut custom_subscriber = topic_client
		.subscription()
		.with_pattern(layout)?
		.for_language(language)
		.for_sender(&sender)
		.subscribe()
		.await?;

	println!("Subscribed to dev/greetings/{sender}/{language}");

	// === 3. CUSTOM PUBLISHING WITH .get_publisher_to() ===
	// Instead of: topic_client.publish("rust", "alice", &message).await?
	// Use: topic_client.get_publisher_to().publish().await?

	let message = Message {
		text: "Hello from custom pattern!".to_string(),
	};

	println!("Publishing to custom pattern...");

	// Arguments follow the declaration even though sender appears first.
	let custom_publisher =
		topic_client.get_publisher_to(layout, language, &sender)?;
	assert_eq!(
		custom_publisher.topic().as_str(),
		format!("dev/greetings/{sender}/{language}")
	);
	let _ = custom_publisher.publish(&message).await?;
	println!("Published to {}", custom_publisher.topic());

	// === 4. CUSTOM LAST WILL WITH .last_will_to() ===
	// Instead of: GreetingTopic::last_will("rust", "client", lwt_message)
	// Use: GreetingTopic::last_will_to() with custom pattern

	let lwt_message = Message {
		text: "Client disconnected unexpectedly!".to_string(),
	};

	let custom_lwt =
		GreetingTopic::last_will_to(layout, "rust", "dev_client", lwt_message)?
			.qos(QoS::AtLeastOnce);

	assert_eq!(custom_lwt.topic, "dev/greetings/dev_client/rust");
	println!("Custom LWT topic: {}", custom_lwt.topic);

	// === 5. RECEIVING MESSAGES ===
	println!("\nWaiting for published message...");

	if let Some(ReceiveEvent::Message(greeting)) =
		custom_subscriber.receive().await
	{
		assert_eq!(greeting.language, language);
		assert_eq!(greeting.sender, sender);
		println!("Received custom greeting:");
		println!("   Language: {}", greeting.language);
		println!("   Sender: {}", greeting.sender);
		println!("   Message: {}", greeting.payload.text);
	}

	// === 6. CLEANUP ===
	connection.shutdown().await?;
	println!("\nGoodbye!");

	Ok(())
}
