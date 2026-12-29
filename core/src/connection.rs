//! MQTT connection lifecycle management.

use std::time::Duration;

use tokio::{sync::oneshot, task::JoinHandle, time::Instant};
use tracing::warn;

use crate::MqttClientError;
use crate::backend::{BackendClient, Pending};
use crate::client::error::ClientOperationError;
use crate::connection_state::DisconnectReason;
use crate::routing::SubscriptionManagerController;
use crate::routing::subscription_manager::Cleanup;

pub(crate) type ShutdownRequest = oneshot::Sender<(Pending, Cleanup)>;

/// Owns the MQTT session. Call [`Self::shutdown`] before dropping it.
/// Dropping this handle or cancelling shutdown aborts both background tasks
/// and may discard pending messages.
pub struct MqttConnection {
	client: BackendClient,
	controller: SubscriptionManagerController,
	event_loop: JoinHandle<DisconnectReason>,
	shutdown: Option<oneshot::Sender<ShutdownRequest>>,
	abort: Option<oneshot::Sender<DisconnectReason>>,
	finished: bool,
}

impl MqttConnection {
	pub(crate) fn new(
		client: BackendClient,
		controller: SubscriptionManagerController,
		event_loop: JoinHandle<DisconnectReason>,
		shutdown: oneshot::Sender<ShutdownRequest>,
		abort: oneshot::Sender<DisconnectReason>,
	) -> Self {
		Self {
			client,
			controller,
			event_loop,
			shutdown: Some(shutdown),
			abort: Some(abort),
			finished: false,
		}
	}

	/// Stop accepting publishes, drain outstanding messages and disconnect.
	/// The entire shutdown has a five-second deadline. To change the deadline,
	/// use [`Self::shutdown_with_timeout`].
	pub async fn shutdown(self) -> Result<(), MqttClientError> {
		self.shutdown_with_timeout(Duration::from_secs(5)).await
	}

	/// Gracefully shut down within a single time budget.
	///
	/// Waits for QoS 0 flushes, QoS 1 PUBACKs and QoS 2 PUBCOMPs, even for
	/// dropped receipts. Publishers still waiting for backend capacity
	/// receive a closed-channel error. During reconnect, shutdown skips
	/// restoration and removes filters only if the broker resumed the session.
	/// Transport loss after draining begins returns
	/// [`MqttClientError::ShutdownInterrupted`]. Exceeding the deadline
	/// returns [`MqttClientError::ShutdownTimeout`]. In either case the
	/// session ends and some messages may remain undelivered.
	pub async fn shutdown_with_timeout(
		mut self,
		timeout: Duration,
	) -> Result<(), MqttClientError> {
		let started = Instant::now();
		let shutdown = tokio::time::timeout(timeout, async {
			// Stop admission and restoration before closing the actor it uses.
			let (reply, pending) = oneshot::channel();
			self.shutdown
				.take()
				.expect("only one shutdown")
				.send(reply)
				.map_err(|_| MqttClientError::ShutdownInterrupted)?;
			let (pending, cleanup) = pending
				.await
				.map_err(|_| MqttClientError::ShutdownInterrupted)?;
			let (publishes, actor) = tokio::join!(
				pending.drain(),
				self.controller.shutdown(cleanup)
			);
			// A transport failure may already have terminated the event loop
			// while the actor was handing off its final UNSUBSCRIBE.
			self.client
				.disconnect(timeout.saturating_sub(started.elapsed()))
				.await
				.map_err(|err| match err {
					| MqttClientError::ClientOperation(
						ClientOperationError::RequestChannelClosed,
					) => MqttClientError::ShutdownInterrupted,
					| other => other,
				})?;
			let reason = (&mut self.event_loop)
				.await
				.map_err(|_| MqttClientError::ShutdownInterrupted)?;
			match reason {
				| DisconnectReason::CleanShutdown => {
					actor.map_err(|_| MqttClientError::ShutdownInterrupted)?;
					publishes
				}
				| DisconnectReason::ShutdownTimeout => {
					Err(MqttClientError::ShutdownTimeout)
				}
				| _ => Err(MqttClientError::ShutdownInterrupted),
			}
		})
		.await;

		let result = match shutdown {
			| Ok(result) => result,
			| Err(_) => {
				self.abort(DisconnectReason::ShutdownTimeout);
				let _ = (&mut self.event_loop).await;
				Err(MqttClientError::ShutdownTimeout)
			}
		};
		self.finished = true;
		result
	}

	fn abort(&mut self, reason: DisconnectReason) {
		// The event loop owns the state transition. Drop can run while the
		// caller holds a watch::Ref, so it must never take the write lock.
		if let Some(abort) = self.abort.take() {
			let _ = abort.send(reason);
		}
		self.controller.abort();
	}
}

impl Drop for MqttConnection {
	fn drop(&mut self) {
		if !self.finished {
			warn!("MQTT connection dropped before graceful shutdown completed");
		}
		// Dropping a JoinHandle detaches the task. Explicitly abort any work
		// left on timeout, cancellation or an early error.
		self.abort(DisconnectReason::Aborted);
	}
}
