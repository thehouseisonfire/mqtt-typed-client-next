//! Broker integration for the macro-generated `serve` / `serve_shared` surface:
//! end-to-end reply, horizontal split across a shared group, panic isolation,
//! actual concurrency overlap, and `response = Result` domain-error round-trip.
//!
//! Requires an MQTT 5 broker on `localhost:1883` with shared-subscription
//! support (mosquitto >= 2.0); degrades gracefully when none is reachable,
//! except when `MQTT_REQUIRE_BROKER` is set.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use mqtt_typed_client::{
	MqttClient, MqttConnection, RequestError, ServeOptions, WincodeSerializer,
};
use mqtt_typed_client_macros::mqtt_topic;
use wincode::{SchemaRead, SchemaWrite};

#[derive(SchemaWrite, SchemaRead, Debug)]
struct Req {
	n: u64,
}

#[derive(SchemaWrite, SchemaRead, Debug, PartialEq)]
struct Rep {
	n: u64,
}

#[derive(SchemaWrite, SchemaRead, Debug, PartialEq)]
struct DivErr {
	message: String,
}

#[mqtt_topic("rpc/serve_it/reply", response = Rep)]
struct EchoDouble {
	payload: Req,
}

#[mqtt_topic("rpc/serve_it/split", response = Rep)]
struct SplitJob {
	payload: Req,
}

#[mqtt_topic("rpc/serve_it/panic", response = Rep)]
struct PanicJob {
	payload: Req,
}

#[mqtt_topic("rpc/serve_it/overlap", response = Rep)]
struct OverlapJob {
	payload: Req,
}

#[mqtt_topic("rpc/serve_it/divide", response = Result<u64, DivErr>)]
struct DivJob {
	payload: Req,
}

#[mqtt_topic("rpc/serve_it/slow", response = Rep)]
struct TimeoutJob {
	payload: Req,
}

type Client = MqttClient<WincodeSerializer>;

async fn connect(client_id: &str) -> Option<(Client, MqttConnection)> {
	let base = std::env::var("MQTT_BROKER_URL")
		.unwrap_or_else(|_| "mqtt://localhost:1883".to_string());
	let url = format!("{base}?client_id={client_id}&protocol=5");
	match MqttClient::<WincodeSerializer>::connect(&url).await {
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

/// Give spawned `serve` tasks time to land their SUBSCRIBE before publishing.
async fn settle() {
	tokio::time::sleep(Duration::from_millis(400)).await;
}

#[tokio::test]
async fn serve_replies_end_to_end() {
	let Some((server, server_conn)) = connect("serve_it_reply_srv").await
	else {
		return;
	};
	let Some((caller, caller_conn)) = connect("serve_it_reply_cli").await
	else {
		return;
	};

	let service = tokio::spawn(server.echo_double().serve(
		|job: EchoDouble| async move {
			Rep {
				n: job.payload.n * 2,
			}
		},
	));
	settle().await;

	let rpc = caller.rpc().await.expect("caller");
	let reply = rpc
		.echo_double()
		.call(&Req { n: 21 })
		.await
		.expect("call resolved");
	assert_eq!(reply, Rep { n: 42 });

	service.abort();
	server_conn.shutdown().await.expect("shutdown");
	caller_conn.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn serve_shared_splits_two_members() {
	let Some((m1, m1_conn)) = connect("serve_it_split_m1").await else {
		return;
	};
	let Some((m2, m2_conn)) = connect("serve_it_split_m2").await else {
		return;
	};
	let Some((caller, caller_conn)) = connect("serve_it_split_cli").await
	else {
		return;
	};

	let hits1 = Arc::new(AtomicU64::new(0));
	let hits2 = Arc::new(AtomicU64::new(0));

	let c1 = hits1.clone();
	let s1 = tokio::spawn(m1.split_job().serve_shared(
		"splitters",
		move |job: SplitJob| {
			let c1 = c1.clone();
			async move {
				c1.fetch_add(1, Ordering::Relaxed);
				Rep { n: job.payload.n }
			}
		},
	));
	let c2 = hits2.clone();
	let s2 = tokio::spawn(m2.split_job().serve_shared(
		"splitters",
		move |job: SplitJob| {
			let c2 = c2.clone();
			async move {
				c2.fetch_add(1, Ordering::Relaxed);
				Rep { n: job.payload.n }
			}
		},
	));
	settle().await;

	const N: u64 = 12;
	let rpc = caller.rpc().await.expect("caller");
	for n in 0..N {
		let reply = rpc
			.split_job()
			.call(&Req { n })
			.await
			.expect("every call answered by exactly one member");
		assert_eq!(reply, Rep { n });
	}

	let got1 = hits1.load(Ordering::Relaxed);
	let got2 = hits2.load(Ordering::Relaxed);
	assert_eq!(got1 + got2, N, "each request handled exactly once");
	assert!(
		got1 > 0 && got2 > 0,
		"broker must load-balance across both members (got {got1} / {got2})"
	);

	s1.abort();
	s2.abort();
	m1_conn.shutdown().await.expect("shutdown");
	m2_conn.shutdown().await.expect("shutdown");
	caller_conn.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn handler_panic_does_not_kill_service() {
	let Some((server, server_conn)) = connect("serve_it_panic_srv").await
	else {
		return;
	};
	let Some((caller, caller_conn)) = connect("serve_it_panic_cli").await
	else {
		return;
	};

	let service =
		tokio::spawn(server.panic_job().serve(|job: PanicJob| async move {
			assert!(job.payload.n != 0, "poison request");
			Rep { n: job.payload.n }
		}));
	settle().await;

	let rpc = caller.rpc().await.expect("caller");
	// The poison request panics its task; its caller must time out.
	let poisoned = rpc
		.panic_job()
		.call_with(
			&Req { n: 0 },
			mqtt_typed_client::CallOptions::builder()
				.timeout(Duration::from_millis(800))
				.build(),
		)
		.await;
	assert!(
		matches!(poisoned, Err(RequestError::Timeout { .. })),
		"panicked request must not produce a reply, got {poisoned:?}"
	);

	// The service must still answer a following request.
	let reply = rpc
		.panic_job()
		.call(&Req { n: 7 })
		.await
		.expect("service survived the panic");
	assert_eq!(reply, Rep { n: 7 });

	service.abort();
	server_conn.shutdown().await.expect("shutdown");
	caller_conn.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn concurrency_overlaps_and_limit_1_serializes() {
	let Some((server, server_conn)) = connect("serve_it_conc_srv").await else {
		return;
	};
	let Some((caller, caller_conn)) = connect("serve_it_conc_cli").await else {
		return;
	};
	let rpc = caller.rpc().await.expect("caller");

	// Default (bounded 32): two handlers that rendezvous on a 2-party barrier
	// must BOTH be in flight for either to proceed — only real concurrency lets
	// both calls resolve.
	let barrier = Arc::new(tokio::sync::Barrier::new(2));
	let b = barrier.clone();
	let service =
		tokio::spawn(server.overlap_job().serve(move |job: OverlapJob| {
			let b = b.clone();
			async move {
				b.wait().await;
				Rep { n: job.payload.n }
			}
		}));
	settle().await;

	let ov = rpc.overlap_job();
	let a = ov.call(&Req { n: 1 });
	let c = ov.call(&Req { n: 2 });
	let (ra, rc) = tokio::join!(a, c);
	assert_eq!(ra.expect("call a"), Rep { n: 1 });
	assert_eq!(rc.expect("call c"), Rep { n: 2 });
	service.abort();

	// concurrency_limit(1): the same barrier deadlocks — the second handler
	// never starts, so neither call resolves (both time out). This is the
	// observable contrast to the overlapping default above.
	let barrier1 = Arc::new(tokio::sync::Barrier::new(2));
	let b1 = barrier1.clone();
	let opts = ServeOptions::builder().sequential().build();
	let serial = tokio::spawn(server.overlap_job().serve_with(
		move |job: OverlapJob| {
			let b1 = b1.clone();
			async move {
				b1.wait().await;
				Rep { n: job.payload.n }
			}
		},
		opts,
	));
	settle().await;

	let short = || {
		mqtt_typed_client::CallOptions::builder()
			.timeout(Duration::from_millis(700))
			.build()
	};
	let ov1 = rpc.overlap_job();
	let a1 = ov1.call_with(&Req { n: 1 }, short());
	let c1 = ov1.call_with(&Req { n: 2 }, short());
	let (ra1, rc1) = tokio::join!(a1, c1);
	assert!(
		matches!(ra1, Err(RequestError::Timeout { .. }))
			&& matches!(rc1, Err(RequestError::Timeout { .. })),
		"limit 1 serializes: a 2-party barrier can never be satisfied (got \
		 {ra1:?} / {rc1:?})"
	);
	serial.abort();

	server_conn.shutdown().await.expect("shutdown");
	caller_conn.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn result_reply_domain_error_round_trips() {
	let Some((server, server_conn)) = connect("serve_it_div_srv").await else {
		return;
	};
	let Some((caller, caller_conn)) = connect("serve_it_div_cli").await else {
		return;
	};

	let service =
		tokio::spawn(server.div_job().serve(|job: DivJob| async move {
			match job.payload.n {
				| 0 => Err(DivErr {
					message: "division by zero".to_string(),
				}),
				| n => Ok(100 / n),
			}
		}));
	settle().await;

	let rpc = caller.rpc().await.expect("caller");

	// Ok case: caller sees Ok(Ok(T)).
	let ok = rpc
		.div_job()
		.call(&Req { n: 4 })
		.await
		.expect("call resolved");
	assert_eq!(ok, Ok(25));

	// Domain error: the handler's Err is the reply value — caller sees
	// Ok(Err(E)), NOT an RPC-level error.
	let domain = rpc
		.div_job()
		.call(&Req { n: 0 })
		.await
		.expect("call resolved");
	assert_eq!(
		domain,
		Err(DivErr {
			message: "division by zero".to_string(),
		})
	);

	service.abort();
	server_conn.shutdown().await.expect("shutdown");
	caller_conn.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn handler_timeout_drops_slow_handler_service_survives() {
	let Some((server, server_conn)) = connect("serve_it_slow_srv").await else {
		return;
	};
	let Some((caller, caller_conn)) = connect("serve_it_slow_cli").await else {
		return;
	};

	// handler_timeout(300ms): n == 0 wedges past it (dropped, no reply); any
	// other n replies immediately.
	let opts = ServeOptions::builder()
		.handler_timeout(Duration::from_millis(300))
		.build();
	let service = tokio::spawn(server.timeout_job().serve_with(
		|job: TimeoutJob| async move {
			if job.payload.n == 0 {
				tokio::time::sleep(Duration::from_secs(5)).await;
			}
			Rep { n: job.payload.n }
		},
		opts,
	));
	settle().await;

	let rpc = caller.rpc().await.expect("caller");

	// The slow request's handler is dropped on elapse; no reply is published, so
	// the caller (with a deadline well past handler_timeout) times out.
	let timed_out = rpc
		.timeout_job()
		.call_with(
			&Req { n: 0 },
			mqtt_typed_client::CallOptions::builder()
				.timeout(Duration::from_millis(1500))
				.build(),
		)
		.await;
	assert!(
		matches!(timed_out, Err(RequestError::Timeout { .. })),
		"handler_timeout must drop the slow handler with no reply, got \
		 {timed_out:?}"
	);

	// The service must still answer a following fast request.
	let reply = rpc
		.timeout_job()
		.call(&Req { n: 9 })
		.await
		.expect("service survived the timeout");
	assert_eq!(reply, Rep { n: 9 });

	service.abort();
	server_conn.shutdown().await.expect("shutdown");
	caller_conn.shutdown().await.expect("shutdown");
}
