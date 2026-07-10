//! The value returned by a publish: [`PublishReceipt`].
//!
//! A publish enqueues onto the backend's outgoing channel and, in 0.4, resolves
//! immediately with a `Success` outcome — there is no addressable ack yet
//! (Track B). The receipt is still a *future*: `.await` it to read the
//! [`PublishOutcome`], or bind it to `_` to explicitly discard it. Shipping the
//! future now — behind the opaque, nameable [`PublishReceiptFuture`] — keeps
//! Track B's switch to a real ack-awaiting future a non-breaking change (the
//! public `IntoFuture::IntoFuture` associated type never changes).

use std::future::{IntoFuture, Ready, ready};
use std::pin::Pin;
use std::task::{Context, Poll};

use super::error::MqttClientError;

/// The outcome of a publish, returned by every `publish*` call.
///
/// `#[must_use]`: `.await` it to observe the [`PublishOutcome`], or bind it to
/// `_` to explicitly acknowledge the fire-and-forget path. The message is
/// already enqueued by the time you hold the receipt; dropping it never cancels
/// the publish.
#[must_use = "a publish already enqueued; `.await` the receipt to read its \
              outcome, or bind it to `_` to explicitly ignore it"]
pub struct PublishReceipt {
	// 0.4 only ever holds a resolved outcome. Track B generalizes this (privately)
	// to also carry a oneshot awaiting the broker ack — a private-field change,
	// invisible across the `PublishReceiptFuture` boundary.
	outcome: PublishOutcome,
}

impl PublishReceipt {
	/// Build a receipt for a publish whose outcome is already known (the only
	/// path in 0.4: the enqueue succeeded, so the outcome is `Success`).
	pub(crate) fn immediate(outcome: PublishOutcome) -> Self {
		Self { outcome }
	}
}

impl IntoFuture for PublishReceipt {
	type Output = Result<PublishOutcome, MqttClientError>;
	type IntoFuture = PublishReceiptFuture;

	fn into_future(self) -> Self::IntoFuture {
		PublishReceiptFuture {
			inner: ready(Ok(self.outcome)),
		}
	}
}

/// The future obtained by awaiting a [`PublishReceipt`].
///
/// Public because it is the nameable `IntoFuture::IntoFuture` associated type;
/// its internals are private so the resolution strategy (immediate today, a
/// broker-ack oneshot under Track B) can change without a semver break.
pub struct PublishReceiptFuture {
	inner: Ready<Result<PublishOutcome, MqttClientError>>,
}

impl std::future::Future for PublishReceiptFuture {
	type Output = Result<PublishOutcome, MqttClientError>;

	fn poll(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
	) -> Poll<Self::Output> {
		Pin::new(&mut self.inner).poll(cx)
	}
}

/// The result of a publish. `#[non_exhaustive]` so v5 ack details can be
/// surfaced additively.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishOutcome {
	/// The publish reason code. Always [`PubReasonCode::Success`] in 0.4.
	pub reason: PubReasonCode,
	/// MQTT 5 acknowledgement metadata. Always `None` in 0.4 (RESERVED, filled
	/// by the addressable-ack track).
	pub v5: Option<Mqtt5AckMeta>,
}

impl PublishOutcome {
	/// The unconditional 0.4 outcome: the publish was enqueued successfully.
	pub(crate) fn success() -> Self {
		Self {
			reason: PubReasonCode::Success,
			v5: None,
		}
	}
}

/// A publish reason code (MQTT 5 PUBACK/PUBREC). `#[non_exhaustive]`: only
/// `Success` is ever produced in 0.4; the broker-reported failure codes are
/// RESERVED for the addressable-ack track.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PubReasonCode {
	/// The publish was accepted (`0x00`), or it was QoS 0 (no acknowledgement).
	Success,
	// RESERVED (Track B): NoMatchingSubscribers (0x10), UnspecifiedError (0x80),
	// ImplementationSpecificError (0x83), NotAuthorized (0x87),
	// TopicNameInvalid (0x90), PacketIdentifierInUse (0x91),
	// QuotaExceeded (0x97), PayloadFormatInvalid (0x99).
}

/// MQTT 5 acknowledgement properties (PUBACK/PUBREC).
///
/// RESERVED: defined so [`PublishOutcome::v5`] is forward-compatible, but never
/// produced in 0.4 — reading an outcome always sees `v5: None`.
#[non_exhaustive]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Mqtt5AckMeta {
	/// A human-readable reason string sent by the broker.
	pub reason_string: Option<String>,
	/// User properties returned on the acknowledgement.
	pub user_properties: Vec<(String, String)>,
}

#[cfg(test)]
mod tests {
	use super::*;

	#[tokio::test]
	async fn immediate_receipt_resolves_to_success() {
		let receipt = PublishReceipt::immediate(PublishOutcome::success());
		let outcome = receipt.await.expect("immediate receipt is Ok");
		assert_eq!(outcome.reason, PubReasonCode::Success);
		assert_eq!(outcome.v5, None);
	}
}
