//! Core-handle `serve` behavior: a hand-written `MqttRpcResponder::serve`
//! (no macro codegen) driven against a real broker. Exercises the push-model
//! loop — auto-reply, panic isolation, sequential ordering at
//! `concurrency_limit(1)`, and decode-failure resilience.
//!
//! Requires an MQTT 5 broker on `localhost:1883`; degrades gracefully when none
//! is reachable, except when `MQTT_REQUIRE_BROKER` is set.

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use bincode::{Decode, Encode};
use mqtt_typed_client::{
	BincodeSerializer, FromMqttMessage, MessageConversionError, MessageMeta,
	MessageSerializer, MqttClient, MqttConnection, MqttRpcCaller,
	MqttRpcResponder, PendingReply, PublishOptions, ServeOptions,
};
use mqtt_typed_client_core::topic::topic_match::TopicMatch;

/// Param-less request body: the message type IS the payload type, so
/// `from_mqtt_message` just forwards the decoded payload (the shape the macro
/// generates for a param-less topic).
#[derive(Encode, Decode, Debug, Clone, PartialEq)]
struct Job {
	value: u64,
}

impl<DE> FromMqttMessage<Job, DE> for Job {
	fn from_mqtt_message(
		_topic: Arc<TopicMatch>,
		_meta: Arc<MessageMeta>,
		payload: Job,
	) -> Result<Self, MessageConversionError<DE>> {
		Ok(payload)
	}
}

#[derive(Encode, Decode, Debug, Clone, PartialEq)]
struct JobDone {
	result: u64,
}

/// Fieldless payload → encodes to zero bytes, which decodes-as-`Job` fails:
/// a deterministic decode failure for the resilience test.
#[derive(Encode, Decode, Debug)]
struct Empty;

type Client = MqttClient<BincodeSerializer>;

/// Connect an MQTT 5 client, or return `None` to skip (no broker) — honoring
/// `MQTT_REQUIRE_BROKER`.
async fn connect(client_id: &str) -> Option<(Client, MqttConnection)> {
	let base = std::env::var("MQTT_BROKER_URL")
		.unwrap_or_else(|_| "mqtt://localhost:1883".to_string());
	let url = format!("{base}?client_id={client_id}&protocol=5");
	match MqttClient::<BincodeSerializer>::connect(&url).await {
		| Ok(pair) => Some(pair),
		| Err(e) => {
			assert!(
				std::env::var("MQTT_REQUIRE_BROKER").is_err(),
				"MQTT_REQUIRE_BROKER is set but connecting failed: {e:?}"
			);
			println!("Connection failed (expected without a broker): {e:?}");
			None
		}
	}
}

/// Publish one request carrying a fresh correlation token, returning the pending
/// handle whose `await_reply` resolves when the responder replies.
async fn call<P>(
	caller: &MqttRpcCaller<BincodeSerializer>,
	client: &Client,
	topic: &str,
	payload: &P,
) -> PendingReply<BincodeSerializer>
where
	P: Send + Sync + 'static,
	BincodeSerializer: MessageSerializer<P>,
{
	let pending = caller.register();
	let options = PublishOptions::builder()
		.response_topic(caller.response_topic())
		.correlation_data(pending.token_bytes().to_vec())
		.build();
	let _receipt = client
		.get_publisher::<P>(topic)
		.expect("request publisher")
		.publish_with(payload, options)
		.await
		.expect("publish request");
	pending
}

fn decode_reply(payload: &[u8]) -> JobDone {
	BincodeSerializer::default()
		.deserialize(payload)
		.expect("reply decodes")
}

#[tokio::test]
async fn serve_replies_end_to_end() {
	let Some((client, connection)) = connect("serve_core_reply").await else {
		return;
	};
	let topic = "rpc/serve_core/reply";
	let caller = client.rpc().await.expect("caller");

	let responder =
		MqttRpcResponder::<Job, Job, JobDone, BincodeSerializer>::new(
			client.clone(),
			topic,
		)
		.await
		.expect("responder");
	let server = tokio::spawn(responder.serve(|job: Job| async move {
		JobDone {
			result: job.value * 2,
		}
	}));

	let pending = call(&caller, &client, topic, &Job { value: 21 }).await;
	let payload = pending
		.await_reply(Duration::from_secs(3))
		.await
		.expect("reply before timeout");
	assert_eq!(decode_reply(&payload).result, 42);

	server.abort();
	connection.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn handler_panic_isolated() {
	let Some((client, connection)) = connect("serve_core_panic").await else {
		return;
	};
	let topic = "rpc/serve_core/panic";
	let caller = client.rpc().await.expect("caller");

	let responder =
		MqttRpcResponder::<Job, Job, JobDone, BincodeSerializer>::new(
			client.clone(),
			topic,
		)
		.await
		.expect("responder");
	// A value of 0 poisons the handler; anything else doubles.
	let server = tokio::spawn(responder.serve(|job: Job| async move {
		assert!(job.value != 0, "poison request");
		JobDone {
			result: job.value * 2,
		}
	}));

	// Poison first: its caller must time out, and the loop must survive.
	let poison = call(&caller, &client, topic, &Job { value: 0 }).await;
	assert!(
		poison
			.await_reply(Duration::from_millis(800))
			.await
			.is_err(),
		"panicked request yields no reply"
	);

	// A subsequent normal request must still be answered.
	let good = call(&caller, &client, topic, &Job { value: 5 }).await;
	let payload = good
		.await_reply(Duration::from_secs(3))
		.await
		.expect("service survived the panic");
	assert_eq!(decode_reply(&payload).result, 10);

	server.abort();
	connection.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn ordering_at_limit_1() {
	let Some((client, connection)) = connect("serve_core_order").await else {
		return;
	};
	let topic = "rpc/serve_core/order";
	let caller = client.rpc().await.expect("caller");

	let completions: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::new()));
	let responder =
		MqttRpcResponder::<Job, Job, JobDone, BincodeSerializer>::new(
			client.clone(),
			topic,
		)
		.await
		.expect("responder");
	let opts = ServeOptions::builder()
		.concurrency_limit(NonZeroUsize::new(1).unwrap())
		.build();
	let recorder = completions.clone();
	let server = tokio::spawn(responder.serve_with(
		move |job: Job| {
			let recorder = recorder.clone();
			async move {
				// Earlier-accepted jobs sleep longer: only strict sequential
				// execution (limit 1) preserves accept order in completions.
				let delay = 60u64.saturating_sub(job.value * 10);
				tokio::time::sleep(Duration::from_millis(delay)).await;
				recorder.lock().unwrap().push(job.value);
				JobDone { result: job.value }
			}
		},
		opts,
	));

	let mut pendings = Vec::new();
	for value in 1u64 ..= 3 {
		pendings.push(call(&caller, &client, topic, &Job { value }).await);
	}
	for pending in pendings {
		pending
			.await_reply(Duration::from_secs(3))
			.await
			.expect("all replies arrive");
	}

	assert_eq!(
		*completions.lock().unwrap(),
		vec![1, 2, 3],
		"limit 1 must complete in accept order despite descending delays"
	);

	server.abort();
	connection.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn decode_failure_continues() {
	let Some((client, connection)) = connect("serve_core_decode").await else {
		return;
	};
	let topic = "rpc/serve_core/decode";
	let caller = client.rpc().await.expect("caller");

	let responder =
		MqttRpcResponder::<Job, Job, JobDone, BincodeSerializer>::new(
			client.clone(),
			topic,
		)
		.await
		.expect("responder");
	let server = tokio::spawn(responder.serve(|job: Job| async move {
		JobDone {
			result: job.value * 2,
		}
	}));

	// A zero-byte payload (with a reply address, so it is NOT skipped as
	// non-RPC) fails to decode as Job → DecodeFailed → warn + continue.
	let garbage = call(&caller, &client, topic, &Empty).await;
	assert!(
		garbage
			.await_reply(Duration::from_millis(800))
			.await
			.is_err(),
		"undecodable request yields no reply"
	);

	// The service must still answer a following valid request.
	let good = call(&caller, &client, topic, &Job { value: 9 }).await;
	let payload = good
		.await_reply(Duration::from_secs(3))
		.await
		.expect("service survived the decode failure");
	assert_eq!(decode_reply(&payload).result, 18);

	server.abort();
	connection.shutdown().await.expect("shutdown");
}
