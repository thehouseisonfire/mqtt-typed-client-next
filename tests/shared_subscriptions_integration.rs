//! Broker-gated integration tests for MQTT 5 shared subscriptions (`$share`)
//! activated by the `.shared(group)` subscription-builder method.
//!
//! Requires an MQTT 5 broker with shared-subscription support on
//! `localhost:1883` (mosquitto ≥ 2.0 qualifies); degrades gracefully when none
//! is reachable, except when `MQTT_REQUIRE_BROKER` is set. Override the broker
//! with `MQTT_BROKER_URL`.
//!
//! The state-level conflict/store/guard logic is unit-tested in
//! `subscription_manager.rs`; these tests assert the actual on-the-wire effects
//! (load-balancing, the prefixed UNSUBSCRIBE) and the user-facing error
//! surfaces. Each test uses a distinct filter and group name so concurrent test
//! runs do not share broker-side group state.

use std::collections::HashSet;
use std::time::{Duration, Instant};

use mqtt_typed_client::errors::{CapabilityError, SubscriptionError};
use mqtt_typed_client::{
	MqttClient, MqttClientError, MqttConnection, ReceiveEvent,
	WincodeSerializer,
};
use mqtt_typed_client_macros::mqtt_topic;
use wincode::{SchemaRead, SchemaWrite};

#[derive(SchemaWrite, SchemaRead, Debug, Clone, PartialEq)]
struct Job {
	seq: u64,
}

#[mqtt_topic("test/share/split")]
#[derive(Debug)]
struct SplitTopic {
	payload: Job,
}

#[mqtt_topic("test/share/observer")]
#[derive(Debug)]
struct ObserverTopic {
	payload: Job,
}

#[mqtt_topic("test/share/unsub")]
#[derive(Debug)]
struct UnsubTopic {
	payload: Job,
}

#[mqtt_topic("test/share/conflict")]
#[allow(dead_code)] // only ever subscribed-to (conflict path); payload never read
struct ConflictTopic {
	payload: Job,
}

#[mqtt_topic("test/share/nolocal")]
#[derive(Debug)]
struct NoLocalShareTopic {
	payload: Job,
}

#[mqtt_topic("test/share/v4")]
#[allow(dead_code)] // v4 rejection path; payload never read
struct V4Topic {
	payload: Job,
}

type Client = MqttClient<WincodeSerializer>;

/// Connect at the given protocol, or return `None` (graceful skip) when no
/// broker is reachable and `MQTT_REQUIRE_BROKER` is unset.
async fn connect(
	client_id: &str,
	protocol: u8,
) -> Option<(Client, MqttConnection)> {
	let base = std::env::var("MQTT_BROKER_URL")
		.unwrap_or_else(|_| "mqtt://localhost:1883".to_string());
	let url = format!("{base}?client_id={client_id}&protocol={protocol}");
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

/// One receive with a short timeout; evaluates to `Some(seq)` if a message
/// arrived, `None` otherwise. A macro (not a fn) so it works for any topic
/// subscriber type without a generic bound.
macro_rules! try_seq {
	($sub:expr) => {
		match tokio::time::timeout(Duration::from_millis(100), $sub.receive())
			.await
		{
			| Ok(Some(ReceiveEvent::Message(msg))) => Some(msg.payload.seq),
			| _ => None,
		}
	};
}

// Two members of one group on one filter: every published message is delivered
// EXACTLY once across the group (load-balanced), never duplicated to both.
#[tokio::test]
async fn shared_group_splits_delivery() {
	let Some((c_a, conn_a)) = connect("share_split_a", 5).await else {
		return;
	};
	let Some((c_b, conn_b)) = connect("share_split_b", 5).await else {
		return;
	};
	let Some((pubc, conn_p)) = connect("share_split_pub", 5).await else {
		return;
	};

	let mut a = c_a
		.split_topic()
		.subscription()
		.shared("splitters")
		.expect("valid group")
		.subscribe()
		.await
		.expect("member a subscribes");
	let mut b = c_b
		.split_topic()
		.subscription()
		.shared("splitters")
		.expect("valid group")
		.subscribe()
		.await
		.expect("member b subscribes");
	tokio::time::sleep(Duration::from_millis(400)).await;

	const N: u64 = 12;
	for seq in 0..N {
		let _ = pubc
			.split_topic()
			.publish(&Job { seq })
			.await
			.expect("publish");
	}

	// We assert the exactly-once-across-the-group invariant, NOT that the broker
	// balanced evenly (its distribution policy is unspecified — one member
	// receiving all N would legitimately pass). A single shared `seen` set +
	// `insert` returning false flags any cross-delivery to both members.
	let mut seen = HashSet::new();
	let deadline = Instant::now() + Duration::from_secs(6);
	while seen.len() < N as usize && Instant::now() < deadline {
		if let Some(seq) = try_seq!(a) {
			assert!(seen.insert(seq), "seq {seq} delivered to more than once");
		}
		if let Some(seq) = try_seq!(b) {
			assert!(seen.insert(seq), "seq {seq} delivered more than once");
		}
	}
	assert_eq!(
		seen.len(),
		N as usize,
		"every message must reach the group exactly once"
	);

	conn_a.shutdown().await.expect("shutdown a");
	conn_b.shutdown().await.expect("shutdown b");
	conn_p.shutdown().await.expect("shutdown pub");
}

// A plain subscriber on a separate connection to the same filter sees ALL
// messages, while the group still splits them — the DESIGN §4 "supported way"
// to run a worker group plus an observer.
#[tokio::test]
async fn plain_observer_sees_everything_shared_members_split() {
	let Some((c_a, conn_a)) = connect("share_obs_a", 5).await else {
		return;
	};
	let Some((c_b, conn_b)) = connect("share_obs_b", 5).await else {
		return;
	};
	let Some((c_obs, conn_obs)) = connect("share_obs_obs", 5).await else {
		return;
	};
	let Some((pubc, conn_p)) = connect("share_obs_pub", 5).await else {
		return;
	};

	let mut a = c_a
		.observer_topic()
		.subscription()
		.shared("obsgroup")
		.expect("valid group")
		.subscribe()
		.await
		.expect("member a subscribes");
	let mut b = c_b
		.observer_topic()
		.subscription()
		.shared("obsgroup")
		.expect("valid group")
		.subscribe()
		.await
		.expect("member b subscribes");
	let mut observer = c_obs
		.observer_topic()
		.subscribe()
		.await
		.expect("plain observer subscribes");
	tokio::time::sleep(Duration::from_millis(400)).await;

	const N: u64 = 10;
	for seq in 0..N {
		let _ = pubc
			.observer_topic()
			.publish(&Job { seq })
			.await
			.expect("publish");
	}

	let mut group_seen = HashSet::new();
	let mut observer_seen = HashSet::new();
	let deadline = Instant::now() + Duration::from_secs(6);
	while (group_seen.len() < N as usize || observer_seen.len() < N as usize)
		&& Instant::now() < deadline
	{
		if let Some(seq) = try_seq!(a) {
			group_seen.insert(seq);
		}
		if let Some(seq) = try_seq!(b) {
			group_seen.insert(seq);
		}
		if let Some(seq) = try_seq!(observer) {
			observer_seen.insert(seq);
		}
	}
	assert_eq!(
		group_seen.len(),
		N as usize,
		"the group must collectively receive every message"
	);
	assert_eq!(
		observer_seen.len(),
		N as usize,
		"the plain observer must receive every message"
	);

	conn_a.shutdown().await.expect("shutdown a");
	conn_b.shutdown().await.expect("shutdown b");
	conn_obs.shutdown().await.expect("shutdown obs");
	conn_p.shutdown().await.expect("shutdown pub");
}

// Two different groups (or shared-vs-plain) on one filter/one connection cannot
// coexist: the later divergent subscribe is a typed `ShareGroupConflict`.
#[tokio::test]
async fn two_groups_same_filter_same_connection_rejected() {
	let Some((client, connection)) = connect("share_conflict", 5).await else {
		return;
	};

	let _first = client
		.conflict_topic()
		.subscription()
		.shared("group_a")
		.expect("valid group")
		.subscribe()
		.await
		.expect("first shared subscribe establishes the filter's group");

	// A different group on the same filter/connection.
	let divergent = client
		.conflict_topic()
		.subscription()
		.shared("group_b")
		.expect("valid group")
		.subscribe()
		.await;
	match divergent {
		| Err(MqttClientError::Subscription(
			SubscriptionError::ShareGroupConflict { .. },
		)) => {}
		| Err(other) => panic!("expected ShareGroupConflict, got {other:?}"),
		| Ok(_) => panic!("expected ShareGroupConflict, subscribe succeeded"),
	}

	// Plain (no group) on the same filter is the same wire fact.
	let plain = client.conflict_topic().subscribe().await;
	match plain {
		| Err(MqttClientError::Subscription(
			SubscriptionError::ShareGroupConflict { .. },
		)) => {}
		| Err(other) => {
			panic!("expected ShareGroupConflict for plain, got {other:?}")
		}
		| Ok(_) => panic!("expected ShareGroupConflict for plain, succeeded"),
	}

	connection.shutdown().await.expect("shutdown");
}

// `no_local` + shared is an MQTT 5 protocol error; rejected before any wire
// traffic (the connection stays healthy afterwards).
#[tokio::test]
async fn no_local_plus_shared_rejected_before_wire() {
	let Some((client, connection)) = connect("share_nolocal", 5).await else {
		return;
	};

	let result = client
		.no_local_share_topic()
		.subscription()
		.with_no_local(true)
		.shared("group")
		.expect("valid group")
		.subscribe()
		.await;
	match result {
		| Err(MqttClientError::Subscription(
			SubscriptionError::NoLocalOnShared { .. },
		)) => {}
		| Err(other) => panic!("expected NoLocalOnShared, got {other:?}"),
		| Ok(_) => panic!("expected NoLocalOnShared, subscribe succeeded"),
	}

	// The connection is unharmed: a normal subscribe/publish round-trip works.
	let mut sub = client
		.no_local_share_topic()
		.subscribe()
		.await
		.expect("a plain subscribe still works after the rejection");
	tokio::time::sleep(Duration::from_millis(300)).await;
	let _ = client
		.no_local_share_topic()
		.publish(&Job { seq: 42 })
		.await
		.expect("publish after rejection");
	match tokio::time::timeout(Duration::from_secs(3), sub.receive())
		.await
		.expect("receive within timeout")
	{
		| Some(ReceiveEvent::Message(msg)) => assert_eq!(msg.payload.seq, 42),
		| other => panic!("expected the message, got {other:?}"),
	}

	connection.shutdown().await.expect("shutdown");
}

// A shared subscription on a v4 connection is a typed capability error whose
// feature label names `$share`.
#[tokio::test]
async fn v4_shared_is_capability_error() {
	let Some((client, connection)) = connect("share_v4", 4).await else {
		return;
	};

	let result = client
		.v4_topic()
		.subscription()
		.shared("group")
		.expect("valid group")
		.subscribe()
		.await;
	match result {
		| Err(MqttClientError::Capability(CapabilityError::RequiresV5 {
			feature,
		})) => assert!(
			feature.contains("$share"),
			"the feature label must name $share, got {feature:?}"
		),
		| Err(other) => panic!("expected RequiresV5, got {other:?}"),
		| Ok(_) => panic!("expected RequiresV5, subscribe succeeded"),
	}

	connection.shutdown().await.expect("shutdown");
}

// A raw `$share/…` pattern subscribes on the wire but never matches locally;
// the library rejects it with a typed error pointing at `.shared()`.
#[tokio::test]
async fn share_literal_pattern_rejected() {
	let Some((client, connection)) = connect("share_literal", 5).await else {
		return;
	};

	let result = client.subscribe::<Job>("$share/g/test/share/lit").await;
	match result {
		| Err(MqttClientError::Subscription(
			SubscriptionError::SharePrefixInPattern { .. },
		)) => {}
		| Err(other) => panic!("expected SharePrefixInPattern, got {other:?}"),
		| Ok(_) => panic!("expected SharePrefixInPattern, subscribe succeeded"),
	}

	connection.shutdown().await.expect("shutdown");
}

// The authoritative Step 3 wire check: UNSUBSCRIBE uses the prefixed
// `$share/<group>/` filter. Two members on SEPARATE connections; dropping ONLY
// member 1's subscriber (its client/connection stays alive) must remove it from
// the group, so member 2 then receives ALL published messages. A bare
// unsubscribe would leave member 1 a ghost group member draining ~half.
#[tokio::test]
async fn unsubscribe_uses_prefixed_filter() {
	let Some((c1, conn1)) = connect("share_unsub_1", 5).await else {
		return;
	};
	let Some((c2, conn2)) = connect("share_unsub_2", 5).await else {
		return;
	};
	let Some((pubc, conn_p)) = connect("share_unsub_pub", 5).await else {
		return;
	};

	let member1 = c1
		.unsub_topic()
		.subscription()
		.shared("unsubgroup")
		.expect("valid group")
		.subscribe()
		.await
		.expect("member 1 subscribes");
	let mut member2 = c2
		.unsub_topic()
		.subscription()
		.shared("unsubgroup")
		.expect("valid group")
		.subscribe()
		.await
		.expect("member 2 subscribes");
	tokio::time::sleep(Duration::from_millis(400)).await;

	// Drop ONLY member 1's subscriber; keep its client + connection alive. This
	// triggers the store-join UNSUBSCRIBE of `$share/unsubgroup/test/share/unsub`.
	// The drop only enqueues the unsubscribe command; actor processing + the wire
	// UNSUBSCRIBE are async, so settle generously (localhost latency is <10ms;
	// this is the one race in the suite — if the UNSUBSCRIBE hasn't landed the
	// broker keeps balancing ~half to the departed member and the assert fails).
	drop(member1);
	tokio::time::sleep(Duration::from_millis(1500)).await;

	const N: u64 = 10;
	for seq in 0..N {
		let _ = pubc
			.unsub_topic()
			.publish(&Job { seq })
			.await
			.expect("publish");
	}

	let mut seen = HashSet::new();
	let deadline = Instant::now() + Duration::from_secs(6);
	while seen.len() < N as usize && Instant::now() < deadline {
		if let Some(seq) = try_seq!(member2) {
			seen.insert(seq);
		}
	}
	assert_eq!(
		seen.len(),
		N as usize,
		"member 2 must receive ALL messages once member 1 left the group; a \
		 bare unsubscribe would leave member 1 a ghost draining ~half"
	);

	// Keep member 1's connection alive until here (the point of the test).
	conn1.shutdown().await.expect("shutdown 1");
	conn2.shutdown().await.expect("shutdown 2");
	conn_p.shutdown().await.expect("shutdown pub");
}
