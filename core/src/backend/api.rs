//! The backend seam: what the rest of the client is allowed to assume about
//! whatever MQTT stack it was compiled against.
//!
//! Deliberately small. Every method here has a caller today; nothing is
//! declared speculatively, because a seam frozen around one backend's shape is
//! worse than no seam at all.

use std::future::Future;

use bytes::Bytes;
use mqtt_topic_engine::QoS;

use super::{BackendEvent, Capabilities};
use crate::client::{
	connection_options::ConnectionOptions,
	error::{ConnectionEstablishmentError, MqttClientError},
	publish_options::PublishPropsWire,
	subscribe_options::SubscribeOptions,
};

/// The connected client half: the operations the library issues towards a
/// broker.
///
/// `Clone` and `Debug` are load-bearing, not decoration — the client handle is
/// a field of four types, three of which derive both, and `get_publisher`
/// clones it per publisher. A backend whose handle is expensive to clone must
/// wrap it, not drop the bound.
///
/// Futures are spelled `impl Future + Send` rather than `async fn` because the
/// routing actor spawns them; a bare `async fn` in a trait makes no `Send`
/// promise, and the breakage would surface at every call site instead of here.
pub(crate) trait MqttBackend:
	Clone + std::fmt::Debug + Send + Sync + 'static
{
	/// Errors from handing an operation to the backend. `Into<MqttClientError>`
	/// rather than `= MqttClientError` so a backend can keep its own richer
	/// error type internally.
	type Error: std::error::Error
		+ Into<MqttClientError>
		+ Send
		+ Sync
		+ 'static;

	fn publish_raw(
		&self,
		topic: &str,
		payload: Bytes,
		wire: PublishPropsWire,
	) -> impl Future<Output = Result<(), Self::Error>> + Send;

	fn subscribe_raw(
		&self,
		topic: &str,
		qos: QoS,
		options: &SubscribeOptions,
	) -> impl Future<Output = Result<(), Self::Error>> + Send;

	fn unsubscribe(
		&self,
		topic: &str,
	) -> impl Future<Output = Result<(), Self::Error>> + Send;

	fn disconnect(
		&self,
	) -> impl Future<Output = Result<(), Self::Error>> + Send;

	/// Tier 1 of the capability lattice: what this backend can do at all,
	/// before any connection is requested. An associated function, not a
	/// method — it is a property of the build, not of a connected client.
	///
	/// Tier 2 ([`Capabilities::narrow_for`]) removes whatever the requested
	/// `ConnectionOptions` cannot support.
	fn static_capabilities() -> Capabilities;
}

/// The event-loop half, owned and polled by the run task.
///
/// Deliberately just `poll`. No `reconnect`, `backoff` or `is_connected`: each
/// would encode "the library drives the loop", which a self-reconnecting
/// backend contradicts. Reconnect stays in `async_client::run` until a backend
/// exists that needs it otherwise.
pub(crate) trait MqttEventSource: Send + 'static {
	/// Poll errors convert to [`ConnectionEstablishmentError`], NOT to
	/// [`MqttClientError`] — a separate target on purpose, because
	/// `establish_connection` recovers the broker's CONNACK reason code from
	/// this error and flattening the two paths into one would lose it.
	type Error: std::error::Error
		+ Into<ConnectionEstablishmentError>
		+ Send
		+ 'static;

	fn poll(
		&mut self,
	) -> impl Future<Output = Result<BackendEvent, Self::Error>> + Send;
}

/// Constructs the two halves from neutral options. The single place a backend
/// crate's client type is instantiated.
pub(crate) trait MqttBackendFactory {
	type Client: MqttBackend;
	type Events: MqttEventSource;

	/// `capacity` is the backend's request-channel depth.
	fn connect(
		options: &ConnectionOptions,
		capacity: usize,
	) -> Result<(Self::Client, Self::Events), MqttClientError>;
}
