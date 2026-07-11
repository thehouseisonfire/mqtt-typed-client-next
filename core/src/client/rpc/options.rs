//! Caller- and call-level RPC options.
//!
//! [`RpcOptions`] configures an [`MqttRpcCaller`](crate::MqttRpcCaller) once, at
//! `client.rpc_with(..)` time (response-topic prefix, default timeout, the
//! response subscription's channel). [`CallOptions`] tunes a single `call_with`
//! (per-call timeout override, QoS, user properties). Both have private fields
//! and a builder, so every future knob is an additive method rather than a
//! breaking struct change — the same convention as
//! [`PublishOptions`](crate::PublishOptions).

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
	/// via [`CallOptions::timeout`]).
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
	pub fn response_channel_capacity(mut self, capacity: NonZeroUsize) -> Self {
		self.opts.response_channel_capacity = capacity;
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
/// caller's [`RpcOptions::default_timeout`].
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
	/// Override the caller's default deadline for this call.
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
