//! Typed request/response (RPC) over MQTT 5.
//!
//! RPC composes two shipped v5 PUBLISH primitives — `response_topic` and
//! `correlation_data` — into a typed `call` / `respond` pair. The requester
//! sets up once with [`MqttClient::rpc`](crate::MqttClient::rpc), then each
//! `call` publishes a request carrying its response topic + a correlation token
//! and awaits the matching reply; a responder echoes the token back on the
//! given response topic. Correlation is application-level, so nothing new hits
//! the wire. See `docs/DESIGN_RPC.md` for the full design.
//!
//! RPC is **v5-only**: `client.rpc()` fails fast with
//! [`CapabilityError::RequiresV5`](crate::errors::CapabilityError) on a v4
//! connection.

pub mod caller;
pub mod error;
pub mod options;
pub mod responder;

pub use caller::{MqttRpcCaller, PendingReply};
pub use error::RequestError;
pub use options::{
	CallOptions, CallOptionsBuilder, RpcOptions, RpcOptionsBuilder,
	ServeOptions, ServeOptionsBuilder,
};
pub use responder::{MqttRpcResponder, ReplyAddress, RpcEvent, RpcRequest};
