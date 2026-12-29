//! Hand SUBSCRIBEs to the event loop at a well-defined session boundary.

use std::task::{Context, Poll};

use arcstr::ArcStr;
use mqtt_topic_engine::QoS;
use tokio::sync::{mpsc, oneshot};

use super::protocol::{BackendClient, Readiness};
use crate::client::error::{ClientOperationError, MqttClientError};
use crate::client::subscribe_options::SubscribeOptions;

/// Ordinary setups run only after restoration. A restoration can continue
/// across a persistent resume, but a fresh CONNACK supersedes its generation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Admission {
	Ready,
	Restoring(u64),
}

struct Request {
	pattern: ArcStr,
	qos: QoS,
	options: SubscribeOptions,
	admission: Admission,
	reply: oneshot::Sender<Result<Option<Readiness>, MqttClientError>>,
}

#[derive(Clone)]
pub(crate) struct SubscriptionClient {
	client: BackendClient,
	tx: mpsc::Sender<Request>,
}

impl SubscriptionClient {
	/// None means the session changed before enqueue. The caller can
	/// safely retry because the broker never saw this request.
	pub(crate) async fn subscribe(
		&self,
		pattern: ArcStr,
		qos: QoS,
		options: SubscribeOptions,
		admission: Admission,
	) -> Result<Option<Readiness>, MqttClientError> {
		let (reply, result) = oneshot::channel();
		self.tx
			.send(Request {
				pattern,
				qos,
				options,
				admission,
				reply,
			})
			.await
			.map_err(|_| ClientOperationError::RequestChannelClosed)?;
		result
			.await
			.map_err(|_| ClientOperationError::RequestChannelClosed)?
	}

	pub(crate) async fn unsubscribe(
		&self,
		filter: &str,
	) -> Result<(), MqttClientError> {
		self.client.unsubscribe(filter).await
	}
}

pub(super) struct SubscriptionQueue {
	rx: mpsc::Receiver<Request>,
	head: Option<Request>,
}

impl SubscriptionQueue {
	pub(super) fn new(client: BackendClient) -> (SubscriptionClient, Self) {
		// The routing actor waits for each handoff before submitting another.
		let (tx, rx) = mpsc::channel(1);
		(SubscriptionClient { client, tx }, Self { rx, head: None })
	}

	pub(super) fn admit(
		&mut self,
		cx: &mut Context<'_>,
		client: &BackendClient,
		admission: Admission,
	) {
		let mut request = match self.head.take() {
			| Some(request) => request,
			| None => match self.rx.poll_recv(cx) {
				| Poll::Ready(Some(request)) => request,
				| _ => return,
			},
		};
		if request.admission != admission {
			let _ = request.reply.send(Ok(None));
		} else if request.reply.poll_closed(cx).is_pending() {
			let result = client.try_subscribe_raw(
				request.pattern.as_str(),
				request.qos,
				&request.options,
			);
			if matches!(
				result,
				Err(MqttClientError::ClientOperation(
					ClientOperationError::RequestChannelFull
				))
			) {
				self.head = Some(request);
				return;
			}
			let _ = request.reply.send(result.map(Some));
		}
		cx.waker().wake_by_ref();
	}
}
