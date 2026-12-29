//! Caller- and call-level RPC options.
//!
//! [`RpcOptions`] configures an [`MqttRpcCaller`](crate::MqttRpcCaller) once, at
//! `client.rpc_with(..)` time (response-topic prefix, default timeout, the
//! response subscription's channel). [`CallOptions`] tunes a single `call_with`
//! (per-call timeout override, QoS, user properties). Both have private fields
//! and a builder, so every future knob is an additive method rather than a
//! breaking struct change — the same convention as [`PublishOptions`].

use std::num::NonZeroUsize;
use std::time::Duration;

use mqtt_topic_engine::QoS;

use crate::client::publish_options::{PublishOptions, PublishOptionsBuilder};

/// Default deadline applied to a call when neither the call nor the caller
/// overrides it.
pub const DEFAULT_RPC_TIMEOUT: Duration = Duration::from_secs(30);

/// Default response-topic prefix. The per-caller instance id is appended, giving
/// `rpc/reply/{instance_id}`. Not `$`-prefixed: `$...` topics are broker-reserved.
pub const DEFAULT_RESPONSE_TOPIC_PREFIX: &str = "rpc/reply";

/// Per-caller RPC configuration, passed to
/// [`MqttClient::rpc_with`](crate::MqttClient::rpc_with).
///
/// Construct via [`RpcOptions::builder`] or [`RpcOptions::default`].
#[derive(Clone, Debug)]
pub struct RpcOptions {
	pub(crate) default_timeout: Duration,
	pub(crate) response_topic_prefix: String,
	pub(crate) response_channel_capacity: NonZeroUsize,
	pub(crate) response_qos: QoS,
}

impl Default for RpcOptions {
	fn default() -> Self {
		Self {
			default_timeout: DEFAULT_RPC_TIMEOUT,
			response_topic_prefix: DEFAULT_RESPONSE_TOPIC_PREFIX.to_string(),
			// One shared response subscription carries every in-flight reply for
			// this caller, so give it generous headroom; a `Lagged` here drops
			// replies, which surface as per-call timeouts.
			response_channel_capacity: NonZeroUsize::new(1024)
				.expect("1024 is non-zero"),
			response_qos: QoS::AtLeastOnce,
		}
	}
}

impl RpcOptions {
	/// Start building a set of caller options.
	pub fn builder() -> RpcOptionsBuilder {
		RpcOptionsBuilder {
			opts: RpcOptions::default(),
		}
	}
}

/// Builder for [`RpcOptions`].
#[derive(Clone, Debug)]
pub struct RpcOptionsBuilder {
	opts: RpcOptions,
}

impl RpcOptionsBuilder {
	/// Default deadline for calls made through this caller (overridable per call
	/// via [`CallOptionsBuilder::timeout`]).
	pub fn default_timeout(mut self, timeout: Duration) -> Self {
		self.opts.default_timeout = timeout;
		self
	}

	/// Prefix for this caller's unique response topic. The instance id is
	/// appended. Must be a concrete topic prefix: no wildcards (`+`/`#`), no
	/// template braces, not empty, not `$`-prefixed. Validated when the caller is
	/// created ([`MqttClient::rpc_with`](crate::MqttClient::rpc_with)).
	pub fn response_topic_prefix(mut self, prefix: impl Into<String>) -> Self {
		self.opts.response_topic_prefix = prefix.into();
		self
	}

	/// Delivery-channel capacity of the shared response subscription.
	///
	/// # Panics
	/// Panics if `capacity` is 0.
	pub fn response_channel_capacity(mut self, capacity: usize) -> Self {
		self.opts.response_channel_capacity = NonZeroUsize::new(capacity)
			.expect("response_channel_capacity must be > 0");
		self
	}

	/// QoS of the response-topic subscription.
	pub fn response_qos(mut self, qos: QoS) -> Self {
		self.opts.response_qos = qos;
		self
	}

	/// Consume the builder and return the assembled [`RpcOptions`].
	pub fn build(self) -> RpcOptions {
		self.opts
	}
}

/// Per-call options for `call_with`.
///
/// Construct via [`CallOptions::builder`]. An unset `timeout` falls back to the
/// caller's [`RpcOptionsBuilder::default_timeout`].
#[derive(Clone, Debug)]
pub struct CallOptions {
	timeout: Option<Duration>,
	qos: QoS,
	user_properties: Vec<(String, String)>,
}

impl Default for CallOptions {
	fn default() -> Self {
		Self {
			timeout: None,
			// At-least-once fits "I expect an answer": a QoS-0 request can
			// silently vanish and then every call times out (design §8).
			qos: QoS::AtLeastOnce,
			user_properties: Vec::new(),
		}
	}
}

impl CallOptions {
	/// Start building a set of per-call options.
	pub fn builder() -> CallOptionsBuilder {
		CallOptionsBuilder {
			opts: CallOptions::default(),
		}
	}

	/// Shorthand for a per-call deadline with every other knob left at its
	/// default — the common per-call override. Equivalent to
	/// `CallOptions::builder().timeout(timeout).build()`.
	pub fn with_timeout(timeout: Duration) -> Self {
		Self {
			timeout: Some(timeout),
			..Self::default()
		}
	}

	/// This call's deadline, falling back to `default` when unset. Read this
	/// BEFORE [`into_publish_options`](Self::into_publish_options), which
	/// consumes `self`.
	pub fn timeout_or(&self, default: Duration) -> Duration {
		self.timeout.unwrap_or(default)
	}

	/// Turn the request-shaping knobs (QoS, user properties) into a publish
	/// builder. The caller then adds `response_topic` + `correlation_data` before
	/// publishing.
	pub fn into_publish_options(self) -> PublishOptionsBuilder {
		let mut builder = PublishOptions::builder().qos(self.qos);
		for (key, value) in self.user_properties {
			builder = builder.user_property(key, value);
		}
		builder
	}
}

/// Builder for [`CallOptions`].
#[derive(Clone, Debug)]
pub struct CallOptionsBuilder {
	opts: CallOptions,
}

impl CallOptionsBuilder {
	/// Override the caller's default deadline for this call. The budget
	/// includes reconnects, publishing and waiting for the reply. A timeout
	/// cannot retract a request already queued for transmission.
	pub fn timeout(mut self, timeout: Duration) -> Self {
		self.opts.timeout = Some(timeout);
		self
	}

	/// QoS for the request publish.
	pub fn qos(mut self, qos: QoS) -> Self {
		self.opts.qos = qos;
		self
	}

	/// Append a user property (MQTT 5) to the request.
	pub fn user_property(
		mut self,
		key: impl Into<String>,
		value: impl Into<String>,
	) -> Self {
		self.opts.user_properties.push((key.into(), value.into()));
		self
	}

	/// Consume the builder and return the assembled [`CallOptions`].
	pub fn build(self) -> CallOptions {
		self.opts
	}
}

/// Default number of requests a `serve` loop handles concurrently. High enough
/// that I/O-bound handlers (DB, HTTP, device round-trips) saturate useful
/// concurrency; low enough that a pathological handler cannot detonate memory —
/// same order as a typical connection-pool size.
pub const DEFAULT_SERVE_CONCURRENCY: NonZeroUsize =
	NonZeroUsize::new(32).expect("32 is non-zero");

/// Configuration for a `serve`/`serve_shared` RPC service, passed to
/// `MqttRpcResponder::serve_with`.
///
/// Construct via [`ServeOptions::builder`] or [`ServeOptions::default`]. Private
/// fields + builder (the [`RpcOptions`] convention), so every future knob is an
/// additive method rather than a breaking struct change.
#[derive(Clone, Debug)]
pub struct ServeOptions {
	pub(crate) concurrency_limit: NonZeroUsize,
	pub(crate) handler_timeout: Option<Duration>,
	pub(crate) reply_options: PublishOptions,
}

impl Default for ServeOptions {
	fn default() -> Self {
		Self {
			concurrency_limit: DEFAULT_SERVE_CONCURRENCY,
			handler_timeout: None,
			reply_options: PublishOptions::default(),
		}
	}
}

impl ServeOptions {
	/// Start building a set of serve options.
	pub fn builder() -> ServeOptionsBuilder {
		ServeOptionsBuilder {
			opts: ServeOptions::default(),
		}
	}
}

/// Builder for [`ServeOptions`].
#[derive(Clone, Debug)]
pub struct ServeOptionsBuilder {
	opts: ServeOptions,
}

impl ServeOptionsBuilder {
	/// Maximum number of requests handled concurrently (default
	/// [`DEFAULT_SERVE_CONCURRENCY`] = 32). Each in-flight request runs on its
	/// own task; at the limit the loop stops pulling new requests.
	///
	/// Use [`sequential`](Self::sequential) (`concurrency_limit(1)`) for a strictly
	/// sequential, accept-ordered service. The common reason to do so is a handler
	/// that drives a **single non-shareable resource** — a serial port, one device,
	/// a modbus line, a single sensor — where concurrent invocations would contend
	/// on it.
	///
	/// Note this is a bounded buffer with drop-on-overload, **not** broker flow
	/// control: at the limit the subscription's delivery channel fills and, past
	/// its grace period, drops incoming requests (their callers then time out and
	/// retry). Observe the drop count with `MqttRpcResponder::dropped_messages`.
	///
	/// # Panics
	/// Panics if `limit` is 0.
	pub fn concurrency_limit(mut self, limit: usize) -> Self {
		self.opts.concurrency_limit =
			NonZeroUsize::new(limit).expect("concurrency_limit must be > 0");
		self
	}

	/// Strictly sequential, accept-ordered service (`concurrency_limit(1)`): each
	/// request is fully handled before the next is pulled. Use when the handler
	/// drives a single non-shareable resource (serial port, one device, modbus
	/// line) that concurrent invocations would contend on.
	pub fn sequential(self) -> Self {
		self.concurrency_limit(1)
	}

	/// Maximum wall-clock time a single handler invocation may run. Unset by
	/// default (handlers run unbounded). Bounds server resources against a handler
	/// that wedges on a slow-or-dead dependency.
	///
	/// On elapse the in-flight task is dropped and **no reply is published** (the
	/// library cannot synthesize a reply value of the handler's return type): the
	/// caller's own RPC deadline ([`CallOptionsBuilder::timeout`]) fires and it
	/// retries.
	/// The service stays alive; other requests are unaffected.
	///
	/// **Yield-point limitation:** this cancels the handler at an `.await` point.
	/// A handler wedged in blocking or CPU-bound work (`std::thread::sleep`, a busy
	/// loop, blocking I/O) never yields, so it is not interrupted and keeps its
	/// concurrency slot — the knob bounds *async-pending* handlers (slow DB, dead
	/// device), which is the common case. Offload blocking work to
	/// `spawn_blocking` if it must be bounded.
	///
	/// To return a reply on timeout instead of dropping, wrap your own
	/// [`tokio::time::timeout`] inside the handler and return a domain
	/// `Result::Err`.
	pub fn handler_timeout(mut self, timeout: Duration) -> Self {
		self.opts.handler_timeout = Some(timeout);
		self
	}

	/// [`PublishOptions`] applied to every reply (QoS, user properties). The
	/// correlation token is always echoed, overriding any correlation set here —
	/// this is the push-model equivalent of the pull API's `respond_with`.
	pub fn reply_options(mut self, options: PublishOptions) -> Self {
		self.opts.reply_options = options;
		self
	}

	/// Consume the builder and return the assembled [`ServeOptions`].
	pub fn build(self) -> ServeOptions {
		self.opts
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn serve_options_default_is_bounded_concurrent() {
		let opts = ServeOptions::default();
		assert_eq!(opts.concurrency_limit, DEFAULT_SERVE_CONCURRENCY);
		assert_eq!(opts.concurrency_limit.get(), 32);
	}

	#[test]
	fn serve_options_builder_overrides_concurrency_limit() {
		let opts = ServeOptions::builder().concurrency_limit(4).build();
		assert_eq!(opts.concurrency_limit.get(), 4);
	}

	#[test]
	fn serve_options_sequential_is_limit_one() {
		let opts = ServeOptions::builder().sequential().build();
		assert_eq!(opts.concurrency_limit.get(), 1);
	}

	#[test]
	#[should_panic(expected = "concurrency_limit must be > 0")]
	fn concurrency_limit_zero_panics() {
		let _ = ServeOptions::builder().concurrency_limit(0);
	}

	#[test]
	#[should_panic(expected = "response_channel_capacity must be > 0")]
	fn response_channel_capacity_zero_panics() {
		let _ = RpcOptions::builder().response_channel_capacity(0);
	}

	#[test]
	fn call_options_with_timeout_matches_builder() {
		let deadline = Duration::from_secs(7);
		let shorthand = CallOptions::with_timeout(deadline);
		let built = CallOptions::builder().timeout(deadline).build();
		let fallback = Duration::from_secs(30);
		assert_eq!(shorthand.timeout_or(fallback), deadline);
		assert_eq!(shorthand.timeout_or(fallback), built.timeout_or(fallback));
	}
}
