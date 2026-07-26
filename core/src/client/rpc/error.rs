//! Requester-side error for a single RPC call.

use std::time::Duration;

use crate::client::error::MqttClientError;

/// Failure of one RPC call, as seen by the requester.
///
/// This is the RPC *machinery* failing (timeout, transport, undecodable reply,
/// caller shut down) — distinct from the remote application saying "no", which
/// a responder models in the payload via `response = Result<Reply, MyError>`
/// (see `docs/DESIGN_RPC.md` §6).
///
/// `DE` is the serializer's `DeserializeError` for the declared response type,
/// mirroring [`DecodeFailure`](crate::DecodeFailure) on the subscribe side.
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum RequestError<DE> {
	/// No reply arrived within the deadline. The request is NOT retracted (MQTT
	/// has no unsend), so the responder may still have executed the handler.
	#[error("RPC timed out after {elapsed:?}")]
	Timeout {
		/// How long the call waited before giving up.
		elapsed: Duration,
	},
	/// Publish/subscribe/transport failure. Carries `RequiresV5` (via
	/// [`MqttClientError::Capability`]) when the connection is not MQTT 5.
	#[error("RPC transport error: {0}")]
	Client(#[from] MqttClientError),
	/// The reply arrived but its payload failed to deserialize as the declared
	/// response type.
	#[error("failed to decode RPC reply: {0:?}")]
	Decode(DE),
	/// The [`MqttRpcCaller`](crate::MqttRpcCaller) (or the connection) shut down
	/// while this call was still awaiting its reply.
	#[error("RPC caller closed while awaiting reply")]
	CallerClosed,
}

impl RequestError<std::convert::Infallible> {
	/// Widen the decode-error type of a reply-wait outcome.
	///
	/// The caller machinery
	/// ([`PendingReply::await_reply`](crate::PendingReply::await_reply)) can only
	/// produce `Timeout` / `Client` / `CallerClosed` — it
	/// never decodes, so its `DE` is [`Infallible`](std::convert::Infallible).
	/// The macro-generated `call` body then decodes with the topic's serializer
	/// and needs the *concrete* `DE`; this maps the payload-agnostic error across
	/// without a fallible cast (the `Decode(Infallible)` arm is unreachable).
	pub fn widen<DE>(self) -> RequestError<DE> {
		match self {
			| RequestError::Timeout { elapsed } => {
				RequestError::Timeout { elapsed }
			}
			| RequestError::Client(err) => RequestError::Client(err),
			| RequestError::CallerClosed => RequestError::CallerClosed,
			| RequestError::Decode(never) => match never {},
		}
	}
}
