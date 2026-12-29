//! # Topic definitions for the modular smart-light example
//!
//! Two typed topics model a bidirectional device: a controller *sets* a light,
//! the light reports its *state* back. Both are declared once here; the
//! `#[mqtt_topic]` macro generates the typed publish/subscribe API used in
//! `runner.rs`.
//!
//! - Command: `home/{room}/light/{device_id}/set`   (payload: `LightCommand`)
//! - State:   `home/{room}/light/{device_id}/state` (payload: `LightStatus`)
//!
//! Generated API:
//! - `client.light_set().publish("kitchen", 1, &LightCommand::On)`
//! - `client.light_state().subscribe()` — every light, pattern `home/+/light/+/state`
//! - `client.light_state().subscription().for_device_id(1).subscribe()` — one light

use mqtt_typed_client_macros::mqtt_topic;
use wincode::{SchemaRead, SchemaWrite};

/// A command addressed to a light. The payload of the `set` topic.
#[derive(Debug, Clone, SchemaWrite, SchemaRead)]
pub enum LightCommand {
	On,
	Off,
	/// Target brightness, 0..=100 (0 turns the light off).
	SetBrightness(u8),
}

/// The state a light reports after applying a command. The payload of the
/// `state` topic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, SchemaWrite, SchemaRead)]
pub struct LightStatus {
	pub on: bool,
	pub brightness: u8,
}

impl LightStatus {
	/// A light that has never received a command: off, brightness 0.
	pub fn initial() -> Self {
		LightStatus {
			on: false,
			brightness: 0,
		}
	}

	/// Apply a command, returning the resulting status.
	pub fn apply(self, command: &LightCommand) -> LightStatus {
		match command {
			| LightCommand::On => LightStatus { on: true, ..self },
			| LightCommand::Off => LightStatus { on: false, ..self },
			| LightCommand::SetBrightness(level) => {
				let brightness = (*level).min(100);
				LightStatus {
					on: brightness > 0,
					brightness,
				}
			}
		}
	}
}

/// Command topic: `home/{room}/light/{device_id}/set`.
///
/// A controller publishes here; the light subscribes with a wildcard.
#[derive(Debug)]
#[mqtt_topic("home/{room}/light/{device_id}/set")]
pub struct LightSet {
	/// Room the light is in, e.g. `"kitchen"`.
	pub room: String,
	/// Numeric light id (parsed from the topic as `u32`).
	pub device_id: u32,
	/// The command to apply.
	pub payload: LightCommand,
}

/// State topic: `home/{room}/light/{device_id}/state`.
///
/// The light publishes here after applying a command; controllers subscribe,
/// either to every light or to one specific `device_id`.
#[derive(Debug)]
#[mqtt_topic("home/{room}/light/{device_id}/state")]
pub struct LightState {
	pub room: String,
	pub device_id: u32,
	pub payload: LightStatus,
}
