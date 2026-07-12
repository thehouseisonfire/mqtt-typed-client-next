//! MQTT client module
//!
//! This module provides high-level MQTT client functionality including
//! typed publishers, subscribers, and async client management.

/// Asynchronous MQTT client implementation
pub mod async_client;
pub mod config;
/// Protocol-neutral connection options
pub mod connection_options;
/// Client error types
pub mod error;
pub mod last_will;
/// Runtime protocol-backend abstraction over the v4/v5 rumqttc stacks
pub(crate) mod protocol;
/// Per-publish options (QoS, retain, MQTT 5 properties)
pub mod publish_options;
/// Typed MQTT publishers
pub mod publisher;
/// Publish receipts and outcomes
pub mod receipt;
/// Typed request/response (RPC) over MQTT 5
pub mod rpc;
/// MQTT 5 shared-subscription group name (`$share/<group>/…`)
pub mod share_group;
/// Per-subscription MQTT 5 options (reserved knobs; `qos` lives on
/// [`SubscriptionConfig`](crate::SubscriptionConfig))
pub mod subscribe_options;
/// Typed MQTT subscribers
pub mod subscriber;
/// Subscription builder for flexible configuration
pub mod subscription_builder;

// Re-export commonly used types for convenience
pub use async_client::MqttClient;
pub use config::{ClientSettings, MqttClientConfig};
#[cfg(feature = "unstable-backend-api")]
pub use connection_options::backend;
pub use connection_options::{
	ConnectionOptions, Credentials, ProtocolVersion, RustlsClientConfig,
	SessionPolicy, TlsConfig, Transport,
};
pub use error::{
	BackendError, CapabilityError, ClientOperationError, ConnectReasonCode,
	ConnectionEstablishmentError, MqttClientError, UrlParseError,
};
pub use last_will::TypedLastWill;
pub use publish_options::{PublishOptions, PublishOptionsBuilder};
pub use publisher::MqttPublisher;
pub use receipt::{
	Mqtt5AckMeta, PubReasonCode, PublishOutcome, PublishReceipt,
	PublishReceiptFuture,
};
pub use rpc::{
	CallOptions, CallOptionsBuilder, MqttRpcCaller, MqttRpcResponder,
	PendingReply, ReplyAddress, RequestError, RpcEvent, RpcOptions,
	RpcOptionsBuilder, RpcRequest, ServeOptions, ServeOptionsBuilder,
};
pub use share_group::{ShareGroup, ShareGroupError};
pub use subscribe_options::{RetainHandling, SubscribeOptions};
pub use subscriber::{DecodeFailure, IncomingMessage, MqttSubscriber};
pub use subscription_builder::SubscriptionBuilder;

// Connection type is available from the root level
// Use: mqtt_typed_client::MqttConnection
