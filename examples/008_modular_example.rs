//! # Modular Smart-Light Example
//!
//! A small bidirectional device split across modules: a controller *sets* a
//! light and the light reports its *state* back, over two typed topics.
//!
//! Key features showcased:
//! - Modular topic definitions separated from business logic
//! - Bidirectional command/state flow with a typed enum payload
//! - Two subscription styles: wildcard (all lights) vs. a `for_device_id` filter
//! - Clean separation between configuration, topics, and execution logic
//! - Error handling and graceful shutdown
//!
//! Project structure:
//! ```text
//! modular_example/
//! ├── mod.rs          # Module exports
//! ├── topics.rs       # Topic definitions and payload types
//! └── runner.rs       # Business logic and execution flow
//! ```
//!
//! Topics:
//! - `home/{room}/light/{device_id}/set`   command, payload `LightCommand`
//! - `home/{room}/light/{device_id}/state` state,   payload `LightStatus`
//!
//! Flow: the controller publishes a command, the light applies it and reports
//! its new state, and the controller observes that state (all lights, and one).

mod modular_example;
mod shared;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
	// Initialize tracing - respects RUST_LOG environment variable
	shared::tracing::setup(None);

	println!("Starting Modular MQTT Client example...\n");

	// Run the modular example with proper error handling
	modular_example::run_example().await?;

	println!("\n- Example completed successfully!");
	Ok(())
}
