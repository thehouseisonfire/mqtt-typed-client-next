//! Request admission and publish acknowledgement tracking for one event loop.

use std::future::poll_fn;
use std::pin::Pin;
use std::task::{Context, Poll};

use arcstr::ArcStr;
use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::FuturesUnordered;
use futures::{FutureExt, StreamExt};
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

use super::protocol::{BackendClient, BackendPollError};
use super::subscriptions::{Admission, SubscriptionClient, SubscriptionQueue};
use crate::backend::BackendEvent;
use crate::client::error::{
	BackendError, ClientOperationError, MqttClientError,
};
use crate::client::publish_options::PublishPropsWire;

pub(super) type Completion = BoxFuture<'static, Result<(), BackendError>>;

#[derive(Default)]
pub(crate) struct Pending {
	notices: FuturesUnordered<Completion>,
	first_error: Option<BackendError>,
}

impl Pending {
	fn record(&mut self, result: Result<(), BackendError>) {
		if let Err(error) = result {
			self.first_error.get_or_insert(error);
		}
	}

	fn push(&mut self, notice: Completion) {
		while let Some(Some(result)) = self.notices.next().now_or_never() {
			self.record(result);
		}
		self.notices.push(notice);
	}

	pub(crate) async fn drain(mut self) -> Result<(), MqttClientError> {
		while let Some(result) = self.notices.next().await {
			self.record(result);
		}
		match self.first_error {
			| Some(error) => Err(MqttClientError::Backend(error)),
			| None => Ok(()),
		}
	}
}

struct Request {
	topic: ArcStr,
	payload: Bytes,
	wire: PublishPropsWire,
	deadline: Option<Instant>,
	reply: oneshot::Sender<Result<(), MqttClientError>>,
}

#[derive(Clone, Debug)]
pub(crate) struct PublishSender(mpsc::Sender<Request>);

impl PublishSender {
	pub(crate) async fn publish(
		&self,
		topic: ArcStr,
		payload: Bytes,
		wire: PublishPropsWire,
		deadline: Option<Instant>,
	) -> Result<(), MqttClientError> {
		let (reply, received) = oneshot::channel();
		self.0
			.send(Request {
				topic,
				payload,
				wire,
				deadline,
				reply,
			})
			.await
			.map_err(|_| ClientOperationError::RequestChannelClosed)?;
		received
			.await
			.map_err(|_| ClientOperationError::RequestChannelClosed)?
	}
}

/// Only the event loop can admit a request. A blocked backend sender would
/// wake when rumqttc-next clears its queue on transport loss, before the
/// application can see the poll error or restore subscriptions.
pub(crate) struct RequestQueue {
	client: BackendClient,
	requests: mpsc::Receiver<Request>,
	subscriptions: SubscriptionQueue,
	head: Option<Request>,
	pending: Pending,
}

impl RequestQueue {
	pub(crate) fn new(
		client: BackendClient,
		capacity: usize,
	) -> (PublishSender, SubscriptionClient, Self) {
		let (subscriber, subscriptions) =
			SubscriptionQueue::new(client.clone());
		// A zero-capacity backend still needs a caller waiting for handoff.
		let (tx, requests) = mpsc::channel(capacity.max(1));
		(
			PublishSender(tx),
			subscriber,
			Self {
				subscriptions,
				client,
				requests,
				head: None,
				pending: Pending::default(),
			},
		)
	}

	/// Keep the backend poll pinned while admitting requests. Retry a full
	/// queue on backend progress. Polling first also arms a rendezvous receiver.
	pub(crate) async fn drive<F>(
		&mut self,
		mut backend: Pin<&mut F>,
		admission: Admission,
	) -> F::Output
	where
		F: Future<Output = Result<BackendEvent, BackendPollError>>,
	{
		poll_fn(|cx| {
			let result = backend.as_mut().poll(cx);
			// A busy stream of inbound packets may never yield Pending.
			// Give one sender a turn on every healthy poll.
			if !matches!(
				result,
				Poll::Ready(Err(_) | Ok(BackendEvent::Disconnected { .. }))
			) {
				self.subscriptions.admit(cx, &self.client, admission);
				if admission == Admission::Ready {
					self.admit_publish(cx);
				}
			}
			result
		})
		.await
	}

	fn admit_publish(&mut self, cx: &mut Context<'_>) {
		let mut request = match self.head.take() {
			| Some(request) => request,
			| None => match self.requests.poll_recv(cx) {
				| Poll::Ready(Some(request)) => request,
				| _ => return,
			},
		};
		// The RPC task may not have run its timer yet. Check the absolute
		// deadline here, including on every retry after a full backend queue.
		if request.reply.poll_closed(cx).is_pending()
			&& !request.deadline.is_some_and(|end| Instant::now() >= end)
		{
			let result = self.client.try_publish_raw(
				request.topic.as_str(),
				request.payload.clone(),
				&request.wire,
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
			let _ = request
				.reply
				.send(result.map(|notice| self.pending.push(notice)));
		}
		// Check the next request even if the last one was cancelled.
		cx.waker().wake_by_ref();
	}

	/// Close admission, releasing all callers still waiting for capacity.
	pub(crate) fn finish(self) -> Pending {
		self.pending
	}
}
