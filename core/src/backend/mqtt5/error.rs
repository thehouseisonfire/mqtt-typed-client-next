//! Error mapping for the mqtt5 backend.
//!
//! Free functions, not inherent methods on the facade types: the facade types
//! are crate-local, so a sibling backend module spelling the same impl would be
//! a duplicate definition (E0592) even though the modules are `cfg`'d apart.
//!
//! mqtt5's `MqttError` is a flat enum whose most informative variants are
//! stringly typed (`Configuration(String)`, `ConnectionError(String)`), so most
//! of what reaches us is a message rather than a code. Where a structured
//! reason exists we keep it; where it does not, we do NOT invent one.

use ::mqtt5::error::MqttError;

use crate::client::error::{
	BackendError, ConnectionEstablishmentError, MqttClientError,
};

/// An operation handed to the backend failed.
///
/// Everything lands on the opaque `Backend` arm. `ClientOperation` is not a
/// candidate: it says "the request queue is closed or full", which is upstream
/// rumqttc's failure vocabulary, not this backend's — mqtt5 reports timeouts,
/// protocol errors and "not connected", and reporting those as a closed channel
/// would be a wrong cause rather than an unspecified one.
pub(super) fn client_error(err: MqttError) -> MqttClientError {
	MqttClientError::Backend(BackendError::new(err))
}

/// A failure on the way to (or out of) a usable connection.
///
/// Deliberately targets [`ConnectionEstablishmentError`] and not
/// [`MqttClientError`]: `establish_connection` recovers the broker's CONNACK
/// reason code from this type, and flattening the two paths would lose it.
///
/// **On mqtt5 there is nothing structured to recover yet.** A broker rejection
/// arrives as `MqttError::ConnectionError(String)` — the CONNACK reason code is
/// not carried on the public error — so every failure lands on `Network` and
/// the reason survives only as text. `BrokerRejected` is therefore unreachable
/// on this backend. Recorded rather than papered over; see
/// `docs/EXTERNAL_ISSUES.md`.
pub(super) fn establishment_error(
	err: MqttError,
) -> ConnectionEstablishmentError {
	ConnectionEstablishmentError::Network(BackendError::new(err))
}

/// The event source's error type.
///
/// A newtype rather than `MqttError` directly, because the trait requires
/// `Into<ConnectionEstablishmentError>` and both types are foreign to this
/// module's crate for the purposes of a blanket impl.
#[derive(Debug, thiserror::Error)]
#[error(transparent)]
pub(crate) struct PollError(#[from] MqttError);

impl From<PollError> for ConnectionEstablishmentError {
	fn from(PollError(err): PollError) -> Self {
		establishment_error(err)
	}
}
