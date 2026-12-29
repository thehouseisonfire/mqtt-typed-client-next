//! # Scaled typed RPC service with `serve_shared` (`$share`)
//!
//! `serve(handler)` turns an RPC endpoint into a service: the handler receives
//! the decoded request and returns the reply, and the library drives the loop.
//! `serve_shared(group, handler)` adds MQTT 5 shared subscriptions on top — the
//! broker load-balances requests across every member of the group, so running N
//! instances scales one typed RPC service horizontally. No gateway, no
//! correlation code, no topic strings beyond the one in the macro.
//!
//! This runs two worker instances (on separate connections — the way you would
//! scale by process/pod) in the group `temp-workers`, plus a caller firing a
//! batch of requests. Each request is handled by exactly one worker; the two
//! split the batch. Both workers share a small in-memory **device registry**
//! (an IoT stand-in for a real device hub / sensor pool) to show the handler
//! reaching shared state.
//!
//! Not a work queue: a failed handler does not redeliver to another member —
//! the caller times out and retries — and cross-member ordering is not provided.
//!
//! **MQTT 5 only** (`protocol=5`); `serve_shared` on a v4 connection fails fast.
//!
//! Topic pattern: `devices/{device_id}/rpc/read_temp`

mod shared;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use mqtt_typed_client::{MqttClient, MqttConnection, WincodeSerializer};
use mqtt_typed_client_macros::mqtt_topic;
use wincode::{SchemaRead, SchemaWrite};

#[derive(SchemaWrite, SchemaRead, Debug)]
struct ReadReq {
	unit: String,
}

#[derive(SchemaWrite, SchemaRead, Debug)]
struct TempReading {
	device_id: String,
	celsius: f64,
}

#[mqtt_topic("devices/{device_id}/rpc/read_temp", response = TempReading)]
struct ReadTemp {
	device_id: String,
	payload: ReadReq,
}

/// Shared state a handler reaches: a device registry (last-known reading per
/// device) standing in for a real device hub. `Arc<Mutex<..>>` because
/// `serve`'s handlers run concurrently across tasks.
type Registry = Arc<std::sync::Mutex<HashMap<String, f64>>>;

async fn connect(
	role: &str,
) -> (MqttClient<WincodeSerializer>, MqttConnection) {
	let url = format!("{}&protocol=5", shared::config::build_url(role));
	MqttClient::<WincodeSerializer>::connect(&url)
		.await
		.inspect_err(|e| shared::config::print_connection_error(&url, e))
		.expect("connect")
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
	shared::tracing::setup(None);

	println!("Connecting two workers, a caller (MQTT 5)...");
	let (worker1, worker1_conn) = connect("serve_worker1").await;
	let (worker2, worker2_conn) = connect("serve_worker2").await;
	let (caller_client, caller_conn) = connect("serve_caller").await;
	println!("- Connected\n");

	// Seed the shared device registry.
	let registry: Registry = Arc::new(std::sync::Mutex::new(HashMap::from([
		("kitchen".to_string(), 21.5),
		("garage".to_string(), 12.0),
		("attic".to_string(), 30.5),
	])));

	// Per-worker served counters, so we can show the split at the end.
	let served1 = Arc::new(AtomicU64::new(0));
	let served2 = Arc::new(AtomicU64::new(0));

	// Both workers join the SAME group "temp-workers": the broker load-balances
	// requests across them. Each `serve_shared` future is `'static`, so it spawns
	// directly.
	//
	// The double clone is the standard async-service shape: clone the shared
	// state into the closure once, then clone again into each per-request
	// `async move` — the spawned future outlives the call frame, so it must OWN
	// its captures. (An OCaml/F# reader: the outer closure is the captured
	// environment; the inner clone exists because each invocation is shipped to a
	// task and can't borrow the closure.)
	let w1 = tokio::spawn(worker1.read_temp().serve_shared("temp-workers", {
		let (registry, served) = (registry.clone(), served1.clone());
		move |request: ReadTemp| {
			let (registry, served) = (registry.clone(), served.clone());
			async move {
				served.fetch_add(1, Ordering::Relaxed);
				let celsius = *registry
					.lock()
					.unwrap()
					.get(&request.device_id)
					.unwrap_or(&f64::NAN);
				println!(
					"  [worker 1] read_temp {} -> {celsius} {}",
					request.device_id, request.payload.unit
				);
				TempReading {
					device_id: request.device_id,
					celsius,
				}
			}
		}
	}));
	let w2 = tokio::spawn(worker2.read_temp().serve_shared("temp-workers", {
		let (registry, served) = (registry.clone(), served2.clone());
		move |request: ReadTemp| {
			let (registry, served) = (registry.clone(), served.clone());
			async move {
				served.fetch_add(1, Ordering::Relaxed);
				let celsius = *registry
					.lock()
					.unwrap()
					.get(&request.device_id)
					.unwrap_or(&f64::NAN);
				println!(
					"  [worker 2] read_temp {} -> {celsius} {}",
					request.device_id, request.payload.unit
				);
				TempReading {
					device_id: request.device_id,
					celsius,
				}
			}
		}
	}));

	// Let both SUBSCRIBEs land before publishing.
	tokio::time::sleep(Duration::from_millis(400)).await;

	let rpc = caller_client.rpc().await?;
	let devices = ["kitchen", "garage", "attic", "kitchen", "garage", "attic"];
	println!("[caller] issuing {} read_temp calls\n", devices.len());
	for device in devices {
		let reading = rpc
			.read_temp()
			.call(
				device,
				&ReadReq {
					unit: "C".to_string(),
				},
			)
			.await?;
		println!("[caller] {} = {} C", reading.device_id, reading.celsius);
	}

	println!(
		"\nWorker 1 handled {}, worker 2 handled {} (split across the group).",
		served1.load(Ordering::Relaxed),
		served2.load(Ordering::Relaxed)
	);

	w1.abort();
	w2.abort();
	worker1_conn.shutdown().await?;
	worker2_conn.shutdown().await?;
	caller_conn.shutdown().await?;
	println!("\n- Goodbye!");
	Ok(())
}
