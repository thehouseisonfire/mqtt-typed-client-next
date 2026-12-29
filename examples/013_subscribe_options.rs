//! # MQTT 5 Subscribe Options
//!
//! The per-filter MQTT 5 SUBSCRIBE knobs, set on the subscription builder:
//! `with_no_local`, `with_retain_as_published`, `with_retain_handling`. This
//! example runs the clearest one — **No Local** — end to end.
//!
//! `no_local` tells the broker not to echo a client's *own* publications back
//! to that client's subscription. Two clients share one topic: the publisher
//! also subscribes with `no_local`, and a separate observer subscribes plainly.
//! When the publisher publishes, only the observer sees it.
//!
//! These options are **MQTT 5 only** (`protocol=5`); setting one on a v4
//! connection fails fast with `CapabilityError::RequiresV5`. And because one
//! connection carries one subscription per filter, all subscribers to a filter
//! must agree on their options — a divergent second subscribe on the same
//! client is rejected with `SubscriptionError::OptionsConflict`.
//!
//! Topic pattern: `chat/room1`

mod shared;

use std::time::Duration;

use mqtt_typed_client::{MqttClient, ReceiveEvent, WincodeSerializer};
use mqtt_typed_client_macros::mqtt_topic;
use wincode::{SchemaRead, SchemaWrite};

#[derive(SchemaWrite, SchemaRead, Debug)]
struct ChatLine {
	text: String,
}

#[mqtt_topic("chat/room1")]
struct ChatTopic {
	payload: ChatLine,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
	shared::tracing::setup(None);

	// Subscribe options require MQTT 5.
	let base = shared::config::build_url("subscribe_options");
	let publisher_url = format!("{base}&protocol=5");
	println!("Connecting (MQTT 5) to: {publisher_url}");

	let (publisher, publisher_conn) =
		MqttClient::<WincodeSerializer>::connect(&publisher_url)
			.await
			.inspect_err(|e| {
				shared::config::print_connection_error(&publisher_url, e);
			})?;

	// A second, independent client acts as the observer.
	let observer_url = format!(
		"{}&protocol=5",
		shared::config::build_url("subopts_observer")
	);
	let (observer, observer_conn) =
		MqttClient::<WincodeSerializer>::connect(&observer_url).await?;
	println!("- Connected\n");

	// The publisher subscribes to its OWN topic with no_local: it will not be
	// handed back the messages it itself publishes.
	let mut own_sub = publisher
		.chat_topic()
		.subscription()
		.with_no_local(true)
		.subscribe()
		.await?;

	// The observer subscribes plainly and receives everything.
	let mut observer_sub = observer.chat_topic().subscribe().await?;

	// Let both subscriptions land before publishing.
	tokio::time::sleep(Duration::from_millis(400)).await;

	println!("[publisher] publishing \"hello room\"");
	let _ = publisher
		.chat_topic()
		.publish(&ChatLine {
			text: "hello room".to_string(),
		})
		.await?;

	// The observer receives it.
	if let Ok(Some(ReceiveEvent::Message(msg))) =
		tokio::time::timeout(Duration::from_secs(3), observer_sub.receive())
			.await
	{
		println!("[observer]  received: \"{}\"", msg.payload.text);
	}

	// The publisher's own no_local subscription does NOT — a short wait proves it.
	match tokio::time::timeout(Duration::from_millis(600), own_sub.receive())
		.await
	{
		| Ok(Some(ReceiveEvent::Message(msg))) => {
			println!(
				"[publisher] unexpectedly received own message: {:?}",
				msg.payload.text
			);
		}
		| _ => {
			println!(
				"[publisher] did not receive its own publication (no_local \
				 works)"
			);
		}
	}

	observer_conn.shutdown().await?;
	publisher_conn.shutdown().await?;
	println!("\n- Goodbye!");
	Ok(())
}
