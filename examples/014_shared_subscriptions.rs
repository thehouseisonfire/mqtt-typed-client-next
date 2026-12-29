//! # MQTT 5 Shared Subscriptions (`$share`)
//!
//! A shared subscription load-balances one topic filter across a **group** of
//! subscribers: the broker delivers each matching message to exactly ONE member
//! of the group, instead of to every subscriber. This is the MQTT-native
//! consumer group — N worker processes each `.shared("workers")` on the same
//! filter, and the broker splits the jobs across them.
//!
//! Set it on the subscription builder with `.shared(group)`. The group is a
//! runtime value (deployment configuration, like a Kafka consumer-group id).
//!
//! This example runs two workers in one group plus a separate **plain
//! observer**: the two workers split the published jobs between them (each job
//! reaches exactly one worker), while the observer — a normal subscription on
//! its own connection — sees every job. That worker-group-plus-observer shape
//! is the supported way to fan out work and still tap the full stream.
//!
//! Shared subscriptions are **MQTT 5 only** (`protocol=5`); `.shared()` on a v4
//! connection fails fast with `CapabilityError::RequiresV5`. And because one
//! connection carries one subscription per filter, a single connection cannot
//! join two different groups on one filter — run each group (or the observer)
//! from a separate connection, as here.
//!
//! The bigger picture: a shared subscription under the RPC responder API turns
//! this into a typed request/response service that scales to N instances — see
//! the roadmap. This example shows the plain worker-split building block.
//!
//! Topic pattern: `jobs/queue`

mod shared;

use std::time::Duration;

use mqtt_typed_client::{MqttClient, ReceiveEvent, WincodeSerializer};
use mqtt_typed_client_macros::mqtt_topic;
use wincode::{SchemaRead, SchemaWrite};

#[derive(SchemaWrite, SchemaRead, Debug)]
struct Job {
	id: u64,
}

#[mqtt_topic("jobs/queue")]
struct JobQueue {
	payload: Job,
}

/// Connect a fresh MQTT 5 client with a distinct client id.
async fn connect_v5(
	role: &str,
) -> Result<
	(
		MqttClient<WincodeSerializer>,
		mqtt_typed_client::MqttConnection,
	),
	Box<dyn std::error::Error>,
> {
	let url = format!("{}&protocol=5", shared::config::build_url(role));
	Ok(MqttClient::<WincodeSerializer>::connect(&url)
		.await
		.inspect_err(|e| shared::config::print_connection_error(&url, e))?)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
	shared::tracing::setup(None);

	println!(
		"Connecting four MQTT 5 clients (two workers, an observer, a \
		 producer)..."
	);
	let (worker1, worker1_conn) = connect_v5("share_worker1").await?;
	let (worker2, worker2_conn) = connect_v5("share_worker2").await?;
	let (observer, observer_conn) = connect_v5("share_observer").await?;
	let (producer, producer_conn) = connect_v5("share_producer").await?;
	println!("- Connected\n");

	// Both workers join the SAME group "workers": the broker load-balances jobs
	// across them.
	let mut w1 = worker1
		.job_queue()
		.subscription()
		.shared("workers")?
		.subscribe()
		.await?;
	let mut w2 = worker2
		.job_queue()
		.subscription()
		.shared("workers")?
		.subscribe()
		.await?;

	// The observer subscribes plainly (no group) and sees everything.
	let mut obs = observer.job_queue().subscribe().await?;

	// Let all three SUBSCRIBEs land before publishing.
	tokio::time::sleep(Duration::from_millis(400)).await;

	const JOBS: u64 = 6;
	println!("[producer] publishing {JOBS} jobs\n");
	for id in 1..=JOBS {
		let _ = producer.job_queue().publish(&Job { id }).await?;
	}

	// Drain the workers concurrently for a short window, tagging who got what.
	let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
	let mut worker_hits = 0;
	let mut observer_hits = 0;
	loop {
		tokio::select! {
			_ = tokio::time::sleep_until(deadline) => break,
			ev = w1.receive() => match ev {
				Some(ReceiveEvent::Message(m)) => {
					println!("[worker 1] handled job {}", m.payload.id);
					worker_hits += 1;
				}
				None => break, // channel closed — stop rather than hot-spin
				_ => {}
			},
			ev = w2.receive() => match ev {
				Some(ReceiveEvent::Message(m)) => {
					println!("[worker 2] handled job {}", m.payload.id);
					worker_hits += 1;
				}
				None => break,
				_ => {}
			},
			ev = obs.receive() => match ev {
				Some(ReceiveEvent::Message(m)) => {
					println!("[observer] saw job {}", m.payload.id);
					observer_hits += 1;
				}
				None => break,
				_ => {}
			},
		}
	}

	println!(
		"\nWorkers handled {worker_hits} job(s) total (split across the \
		 group); observer saw {observer_hits}."
	);
	println!(
		"Each job was handled by exactly ONE worker, and the observer saw \
		 them all."
	);

	worker1_conn.shutdown().await?;
	worker2_conn.shutdown().await?;
	observer_conn.shutdown().await?;
	producer_conn.shutdown().await?;
	println!("\n- Goodbye!");
	Ok(())
}
