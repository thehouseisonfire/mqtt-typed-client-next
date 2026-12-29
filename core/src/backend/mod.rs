//! The rumqttc-next adapter for MQTT 3.1.1 and MQTT 5.
//!
//! The client selects the protocol at connect time. Routing and publishing
//! use the same event and client types for both protocols.

mod capabilities;
mod event;
mod rumqttc_next;

pub(crate) use self::capabilities::{Capabilities, Support};
pub(crate) use self::event::{BackendEvent, DisconnectInitiator};
pub(crate) use self::rumqttc_next::protocol::{
	BackendClient, BackendEventLoop, Readiness,
};
pub(crate) use self::rumqttc_next::publishes::{
	Pending, PublishSender, RequestQueue,
};
pub(crate) use self::rumqttc_next::subscriptions::{
	Admission, SubscriptionClient,
};

#[cfg(any(feature = "tls-rustls", feature = "tls-rustls-no-provider"))]
#[doc(hidden)]
pub use self::rumqttc_next::rustls;
#[cfg(feature = "unstable-backend-api")]
pub use self::rumqttc_next::unstable;
