//! Business logic for the smart-light example.
//!
//! Two roles share one broker (in a real deployment they would be separate
//! processes):
//! - the **light** subscribes to *every* light's command topic with a wildcard
//!   (`home/+/light/+/set`), applies each command, and publishes its new state;
//! - the **controller** sends commands and watches *one* light via a typed
//!   `for_device_id` filtered subscription, so a second light's traffic is
//!   ignored without any manual topic matching.
//!
//! No `format!`, no `split('/')`, no `poll()` match: the topic is a type and
//! messages route to the right typed subscriber.

use std::collections::HashMap;
use std::time::Duration;

use mqtt_typed_client::MqttClientError;
use mqtt_typed_client::prelude::*;

use super::topics::light_set::*;
use super::topics::light_state::*;
use super::topics::{LightCommand, LightStatus};
use crate::shared;

pub async fn run_example() -> Result<()> {
	println!("Initializing smart-light control system...\n");

	// === 1. CONNECTION ===
	let connection_url = shared::config::build_url("modular_smart_light");
	println!("Connecting to MQTT broker: {connection_url}");

	let (client, connection) =
		MqttClient::<BincodeSerializer>::connect(&connection_url)
			.await
			.inspect_err(|e| {
				shared::config::print_connection_error(&connection_url, e);
			})?;

	println!("- Connected to MQTT broker\n");

	// === 2. THE LIGHT (device side, wildcard subscription) ===
	// One task serves every light: it subscribes to `home/+/light/+/set`,
	// applies each command, and publishes the resulting state. Runs until the
	// connection shuts down.
	let light = {
		let client = client.clone();
		tokio::spawn(async move {
			let mut states: HashMap<(String, u32), LightStatus> =
				HashMap::new();
			let mut commands = client.light_set().subscribe().await?;

			while let Some(event) = commands.receive().await {
				match event {
					| ReceiveEvent::Message(cmd) => {
						let key = (cmd.room.clone(), cmd.device_id);
						let current = states
							.get(&key)
							.copied()
							.unwrap_or_else(LightStatus::initial);
						let next = current.apply(&cmd.payload);
						states.insert(key, next);

						println!(
							"      [light] {}/{}: {:?} -> {:?}",
							cmd.room, cmd.device_id, cmd.payload, next
						);

						let _ = client
							.light_state()
							.publish(cmd.room.as_str(), cmd.device_id, &next)
							.await?;
					}
					| ReceiveEvent::DecodeFailed(e) => {
						eprintln!("      [light] bad command: {e:?}")
					}
					| ReceiveEvent::Lagged { missed } => {
						eprintln!("      [light] lagged: {missed} dropped")
					}
					| _ => {}
				}
			}
			Ok::<(), MqttClientError>(())
		})
	};

	// === 3. THE CONTROLLER (filtered subscription) ===
	// Watch light id 1 only. The filter is part of the type, so states from any
	// other light never reach this subscriber.
	let mut watched = client
		.light_state()
		.subscription()
		.for_device_id(1)
		.subscribe()
		.await?;
	println!("- Controller watching device_id=1 only\n");

	// Let the subscriptions register before commands start flowing.
	tokio::time::sleep(Duration::from_millis(500)).await;

	// === 4. COMMANDS ===
	// First poke a different light (bedroom/2): the light applies it, but the
	// device_id=1 watcher stays silent. Then drive light 1 through a sequence
	// the watcher does report.
	let commander = {
		let client = client.clone();
		tokio::spawn(async move {
			println!(
				"[controller] bedroom/2 <- On (a different light; the \
				 device_id=1 watcher should ignore it)"
			);
			let _ = client
				.light_set()
				.publish("bedroom", 2u32, &LightCommand::On)
				.await?;
			tokio::time::sleep(Duration::from_millis(400)).await;

			let sequence = [
				LightCommand::On,
				LightCommand::SetBrightness(60),
				LightCommand::Off,
			];
			for command in sequence {
				println!("[controller] kitchen/1 <- {command:?}");
				let _ = client
					.light_set()
					.publish("kitchen", 1u32, &command)
					.await?;
				tokio::time::sleep(Duration::from_millis(400)).await;
			}
			Ok::<(), MqttClientError>(())
		})
	};

	// === 5. OBSERVE (device_id=1 only) ===
	println!("Listening for state reports from device 1...\n");
	let mut seen = 0;
	let expected = 3; // one per command in light 1's sequence

	let observed = tokio::time::timeout(Duration::from_secs(10), async {
		while let Some(event) = watched.receive().await {
			match event {
				| ReceiveEvent::Message(state) => {
					println!(
						"  [watch device 1] {}/{} = on:{} brightness:{}",
						state.room,
						state.device_id,
						state.payload.on,
						state.payload.brightness,
					);
					seen += 1;
					if seen >= expected {
						break;
					}
				}
				| ReceiveEvent::Lagged { missed } => {
					eprintln!("  [watch] lagged: {missed} dropped")
				}
				| _ => {}
			}
		}
	})
	.await;

	// === 6. CLEANUP ===
	if let Err(e) = commander.await.unwrap_or(Ok(())) {
		eprintln!("Commander task error: {e}");
	}
	match observed {
		| Ok(_) => {
			println!("\nObserved {seen} state reports from device 1")
		}
		| Err(_) => println!("\nDemo timeout reached"),
	}

	println!("Shutting down connection...");
	connection.shutdown().await?;
	// The light's command subscription closes with the connection, so its task
	// ends on its own.
	if let Err(e) = light.await.unwrap_or(Ok(())) {
		eprintln!("Light task error: {e}");
	}
	println!("- Connection closed gracefully");

	Ok(())
}
