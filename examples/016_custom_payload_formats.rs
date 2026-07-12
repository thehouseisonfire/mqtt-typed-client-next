//! # Custom / Legacy Payload Formats (interop)
//!
//! Talking to an existing (non-Rust) MQTT system usually means *bare* values on
//! the wire — a number `21.5`, a token `heating`, a comma-separated compound
//! like a Homie color `255,0,0`, or opaque bytes — not a framed serde struct.
//! `JsonSerializer` would quote strings (`"21.5"`) and `BincodeSerializer` would
//! length-prefix, so neither round-trips against such a system.
//!
//! Two built-in serializers cover this:
//! - [`TextSerializer`] — blanket over any `T: Display + FromStr`. It reuses the
//!   *same* trait pair topic parameters already use, so `f64`, `String`, `bool`,
//!   and your own `Display`/`FromStr` types (here a Homie-style [`Color`]) all
//!   carry as bare text.
//! - [`RawBytesSerializer`] — identity pass-through for `Vec<u8>` / `Bytes`.
//!
//! The client's *default* serializer is `TextSerializer`; the byte-tunnel topic
//! overrides it with `RawBytesSerializer` via `serializer = ...` on the macro.
//! Every topic still gets the full typed-client facade (`client.color_set()`,
//! `client.tunnel_frame()`, …).

mod shared;

use std::num::ParseIntError;

use mqtt_typed_client::{
	MqttClient, RawBytesSerializer, ReceiveEvent, TextSerializer,
};
use mqtt_typed_client_macros::mqtt_topic;

/// Homie-style RGB color carried on the wire as bare `r,g,b` text (`255,0,0`).
///
/// The `Display`/`FromStr` pair below is exactly what real Homie consumers
/// hand-parse with `.split(',')`; here it makes the value a typed one-liner.
#[derive(Debug, Clone, PartialEq)]
struct Color {
	r: u8,
	g: u8,
	b: u8,
}

/// Parse failure for [`Color`]: wrong number of components, or a bad `u8`.
#[derive(Debug, thiserror::Error)]
enum ColorError {
	#[error("expected exactly 3 comma-separated components (r,g,b)")]
	Shape,
	#[error("component was not a valid u8: {0}")]
	Component(#[source] ParseIntError),
}

impl std::fmt::Display for Color {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		write!(f, "{},{},{}", self.r, self.g, self.b) // -> "255,0,0"
	}
}

impl std::str::FromStr for Color {
	type Err = ColorError;

	fn from_str(s: &str) -> Result<Self, Self::Err> {
		let mut it = s.split(',').map(|p| p.trim().parse::<u8>());
		let mut next = || {
			it.next()
				.ok_or(ColorError::Shape)?
				.map_err(ColorError::Component)
		};
		let (r, g, b) = (next()?, next()?, next()?);
		if it.next().is_some() {
			return Err(ColorError::Shape); // reject 4+ components
		}
		Ok(Color { r, g, b })
	}
}

/// Compound Homie color, carried as bare `255,0,0` text (explicit override — the
/// client default is already `TextSerializer`, shown here for illustration).
#[mqtt_topic("homie/{device}/rgb/color/set", serializer = TextSerializer)]
struct ColorSet {
	device: String,
	payload: Color,
}

/// Bare `f64` temperature (`21.5`) — uses the client's default `TextSerializer`.
#[mqtt_topic("home/{room}/temperature")]
struct Temperature {
	room: String,
	payload: f64,
}

/// Bare string token (`heating`) — also on the default `TextSerializer`.
#[mqtt_topic("home/{room}/mode")]
struct Mode {
	room: String,
	payload: String,
}

/// Opaque bytes passed straight through — `RawBytesSerializer` override.
#[mqtt_topic("tunnel/{channel}/frame", serializer = RawBytesSerializer)]
struct TunnelFrame {
	channel: String,
	payload: Vec<u8>,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
	shared::tracing::setup(None);

	println!("Custom payload formats (bare text / compound / raw bytes)...\n");

	// Connect with TextSerializer as the client-wide default.
	let connection_url = shared::config::build_url("custom_payload_formats");
	let (client, connection) =
		MqttClient::<TextSerializer>::connect(&connection_url)
			.await
			.inspect_err(|e| {
				shared::config::print_connection_error(&connection_url, e);
			})?;
	println!("✓ Connected with TextSerializer as default\n");

	// Subscribe to every topic via the generated facade.
	let mut color_sub = client.color_set().subscribe().await?;
	let mut temp_sub = client.temperature().subscribe().await?;
	let mut mode_sub = client.mode().subscribe().await?;
	let mut frame_sub = client.tunnel_frame().subscribe().await?;
	println!("✓ Subscribed to all four topics");

	tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;

	// Publish bare values. Each goes on the wire as its Display form / raw bytes.
	let _ = client
		.color_set()
		.publish("bedroom", &Color { r: 255, g: 0, b: 0 })
		.await?; // wire: b"255,0,0"
	let _ = client.temperature().publish("bedroom", &21.5).await?; // wire: b"21.5"
	let _ = client
		.mode()
		.publish("bedroom", &"heating".to_string())
		.await?; // wire: b"heating"
	let _ = client
		.tunnel_frame()
		.publish("ch0", &vec![0xDE, 0xAD, 0xBE, 0xEF])
		.await?; // wire: raw bytes, untouched
	println!("✓ Published color, temperature, mode, and a raw frame\n");

	// Receive all four (order is not guaranteed).
	for _ in 0 .. 4 {
		tokio::select! {
			Some(ev) = color_sub.receive() => report("color", ev, |m| {
				format!("{} -> {:?} (wire was b\"{}\")", m.device, m.payload, m.payload)
			}),
			Some(ev) = temp_sub.receive() => report("temperature", ev, |m| {
				format!("{} -> {} °C", m.room, m.payload)
			}),
			Some(ev) = mode_sub.receive() => report("mode", ev, |m| {
				format!("{} -> {}", m.room, m.payload)
			}),
			Some(ev) = frame_sub.receive() => report("frame", ev, |m| {
				format!("{} -> {:02X?} ({} bytes)", m.channel, m.payload, m.payload.len())
			}),
		}
	}

	connection.shutdown().await?;
	println!("\n✓ Custom payload formats example completed successfully!");
	Ok(())
}

/// Print one received event, formatting the message body with `fmt`.
fn report<M, E: std::fmt::Debug>(
	label: &str,
	event: ReceiveEvent<M, E>,
	fmt: impl FnOnce(&M) -> String,
) {
	match event {
		| ReceiveEvent::Message(msg) => println!("✓ {label}: {}", fmt(&msg)),
		| ReceiveEvent::DecodeFailed(e) => {
			println!("✗ {label}: decode failed: {e:?}")
		}
		| ReceiveEvent::Lagged { missed } => {
			println!("… {label} lagged: {missed} dropped")
		}
		| _ => {}
	}
}
