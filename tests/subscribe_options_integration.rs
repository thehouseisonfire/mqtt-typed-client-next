//! Broker-gated integration tests for the MQTT 5 subscribe-side knobs
//! (`no_local`, `retain_as_published`, `retain_handling`) activated in #49.
//!
//! Requires an MQTT 5 broker on `localhost:1883`; degrades gracefully when none
//! is reachable, except when `MQTT_REQUIRE_BROKER` is set. Override the broker
//! with `MQTT_BROKER_URL`.
//!
//! The state-level conflict/store/reconnect logic is unit-tested in
//! `subscription_manager.rs`; these tests assert the actual on-the-wire effects
//! and the user-facing error surfaces.

use std::time::Duration;

use mqtt_typed_client::errors::{CapabilityError, SubscriptionError};
use mqtt_typed_client::{
	MqttClient, MqttClientError, MqttConnection, PublishOptions, ReceiveEvent,
	RetainHandling, WincodeSerializer,
};
use mqtt_typed_client_macros::mqtt_topic;
use wincode::{SchemaRead, SchemaWrite};

#[derive(SchemaWrite, SchemaRead, Debug, Clone, PartialEq)]
struct Ping {
	seq: u64,
}

#[mqtt_topic("test/subopts/nolocal")]
#[derive(Debug)]
struct NoLocalTopic {
	payload: Ping,
}

#[mqtt_topic("test/subopts/conflict")]
#[allow(dead_code)] // only ever subscribed-to (conflict path); payload never read
struct ConflictTopic {
	payload: Ping,
}

#[mqtt_topic("test/subopts/retain")]
#[derive(Debug)]
struct RetainTopic {
	payload: Ping,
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

// Setting a v5 subscribe option on a v4 connection is a typed capability error,
// surfaced at the subscribe call — never a silent no-op.
#[tokio::test]
async fn v4_subscribe_option_is_capability_error() {
	let Some((client, connection)) = connect("subopt_v4", 4).await else {
		return;
	};

	let result = client
		.no_local_topic()
		.subscription()
		.with_no_local(true)
		.subscribe()
		.await;
	match result {
		| Err(MqttClientError::Capability(CapabilityError::RequiresV5 {
			..
		})) => {}
		| Err(other) => panic!("expected RequiresV5, got {other:?}"),
		| Ok(_) => panic!("expected RequiresV5, but the subscribe succeeded"),
	}

	connection.shutdown().await.expect("shutdown");
}

// Two subscribers on one client to the same filter with divergent options: the
// second is rejected with a typed `OptionsConflict`; the first is undisturbed.
#[tokio::test]
async fn divergent_options_on_same_filter_conflict() {
	let Some((client, connection)) = connect("subopt_conflict", 5).await else {
		return;
	};

	let _first = client
		.conflict_topic()
		.subscription()
		.with_no_local(true)
		.subscribe()
		.await
		.expect("first subscribe establishes the filter's options");

	// A plain subscribe uses default options (no_local = false) — divergent.
	let result = client.conflict_topic().subscribe().await;
	match result {
		| Err(MqttClientError::Subscription(
			SubscriptionError::OptionsConflict { .. },
		)) => {}
		| Err(other) => panic!("expected OptionsConflict, got {other:?}"),
		| Ok(_) => {
			panic!("expected OptionsConflict, but the subscribe succeeded")
		}
	}

	connection.shutdown().await.expect("shutdown");
}

// `no_local`: the broker does not echo a client's own publications back to that
// client's own subscription, while a separate client still receives them.
#[tokio::test]
async fn no_local_suppresses_own_publications() {
	let Some((publisher, pub_conn)) = connect("subopt_nolocal_pub", 5).await
	else {
		return;
	};
	let Some((observer, obs_conn)) = connect("subopt_nolocal_obs", 5).await
	else {
		return;
	};

	let mut own_sub = publisher
		.no_local_topic()
		.subscription()
		.with_no_local(true)
		.subscribe()
		.await
		.expect("no_local subscription");
	let mut observer_sub = observer
		.no_local_topic()
		.subscribe()
		.await
		.expect("observer subscription");

	// Let both SUBSCRIBEs land before publishing.
	tokio::time::sleep(Duration::from_millis(400)).await;

	let _receipt = publisher
		.no_local_topic()
		.publish(&Ping { seq: 1 })
		.await
		.expect("publish");

	// The separate observer receives it.
	match tokio::time::timeout(Duration::from_secs(3), observer_sub.receive())
		.await
		.expect("observer receives within timeout")
	{
		| Some(ReceiveEvent::Message(msg)) => assert_eq!(msg.payload.seq, 1),
		| other => panic!("expected the published message, got {other:?}"),
	}

	// The publisher's own no_local subscription does NOT.
	let echoed =
		tokio::time::timeout(Duration::from_millis(600), own_sub.receive())
			.await;
	assert!(
		echoed.is_err(),
		"no_local must suppress the client's own publication on its own \
		 subscription"
	);

	pub_conn.shutdown().await.expect("shutdown pub");
	obs_conn.shutdown().await.expect("shutdown obs");
}

// `retain_handling = Never` withholds the retained message at subscribe time,
// while a default subscription still receives it.
#[tokio::test]
async fn retain_handling_never_withholds_retained() {
	let Some((publisher, pub_conn)) = connect("subopt_retain_pub", 5).await
	else {
		return;
	};

	// Seed a retained message on the filter.
	let retained = PublishOptions::builder().retain(true).build();
	let _receipt = publisher
		.retain_topic()
		.publish_with(&Ping { seq: 7 }, retained)
		.await
		.expect("retained publish");
	tokio::time::sleep(Duration::from_millis(300)).await;

	// A `Never` subscriber must not be handed the retained message at subscribe.
	let Some((never_client, never_conn)) =
		connect("subopt_retain_never", 5).await
	else {
		return;
	};
	let mut never_sub = never_client
		.retain_topic()
		.subscription()
		.with_retain_handling(RetainHandling::Never)
		.subscribe()
		.await
		.expect("never subscription");
	let withheld =
		tokio::time::timeout(Duration::from_millis(800), never_sub.receive())
			.await;
	assert!(
		withheld.is_err(),
		"retain_handling = Never must not deliver the retained message at \
		 subscribe"
	);

	// A default subscriber DOES receive it (proving the retained message exists).
	let Some((default_client, default_conn)) =
		connect("subopt_retain_default", 5).await
	else {
		return;
	};
	let mut default_sub = default_client
		.retain_topic()
		.subscribe()
		.await
		.expect("default subscription");
	match tokio::time::timeout(Duration::from_secs(3), default_sub.receive())
		.await
		.expect("default subscriber receives the retained message")
	{
		| Some(ReceiveEvent::Message(msg)) => assert_eq!(msg.payload.seq, 7),
		| other => panic!("expected the retained message, got {other:?}"),
	}

	// Best-effort cleanup: clear the retained message from the broker.
	if let Ok(pubr) = publisher.retain_topic().get_publisher() {
		let _ = pubr.clear_retained().await;
	}

	never_conn.shutdown().await.expect("shutdown never");
	default_conn.shutdown().await.expect("shutdown default");
	pub_conn.shutdown().await.expect("shutdown pub");
}
