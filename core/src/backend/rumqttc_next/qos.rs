//! QoS conversions for the fork.
//!
//! The engine still ships conversions of its own — `QoS::to_rumqttc` /
//! `to_rumqttc_v5` plus a `From` impl per protocol, behind its `rumqttc`
//! feature — but this workspace no longer enables them for any backend, and
//! that shape could never have served the fork anyway: the fork unifies v4's
//! and v5's `QoS` into one type from `mqttbytes-core`, so the engine's two
//! `From` impls would collapse into a duplicate impl. Upstream's own mapping
//! now lives symmetrically in [`super::super::rumqttc::qos`].
//!
//! Nor could the conversions live in the engine as a fork-specific feature
//! without an engine release, and core cannot write `impl From<fork QoS> for
//! mqtt_topic_engine::QoS` itself — both types are foreign to core, so that is
//! an orphan violation. Free functions here are the only option, not a style
//! preference (PLAN §2.5).

use mqtt_topic_engine::QoS;

/// The fork's `QoS`, reached through the v5 crate. `rumqttc_v4_next::QoS` is the
/// SAME type — both re-export `mqttbytes_core::QoS` — which is exactly why one
/// pair of functions covers both protocols here and two are needed upstream.
pub(super) type BackendQoS = ::rumqttc_v5_next::QoS;

pub(super) fn to_backend(qos: QoS) -> BackendQoS {
	match qos {
		| QoS::AtMostOnce => BackendQoS::AtMostOnce,
		| QoS::AtLeastOnce => BackendQoS::AtLeastOnce,
		| QoS::ExactlyOnce => BackendQoS::ExactlyOnce,
	}
}

pub(super) fn from_backend(qos: BackendQoS) -> QoS {
	match qos {
		| BackendQoS::AtMostOnce => QoS::AtMostOnce,
		| BackendQoS::AtLeastOnce => QoS::AtLeastOnce,
		| BackendQoS::ExactlyOnce => QoS::ExactlyOnce,
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn qos_round_trips_through_the_backend_enum() {
		for qos in [QoS::AtMostOnce, QoS::AtLeastOnce, QoS::ExactlyOnce] {
			assert_eq!(from_backend(to_backend(qos)), qos);
		}
	}

	/// The property that makes ONE conversion pair correct here. Upstream's v4
	/// and v5 `QoS` are distinct enums; if the fork ever splits them again this
	/// stops compiling, which is the intended alarm.
	#[test]
	fn v4_and_v5_share_one_qos_type() {
		let v4: ::rumqttc_v4_next::QoS = to_backend(QoS::ExactlyOnce);
		let v5: ::rumqttc_v5_next::QoS = v4;
		assert_eq!(from_backend(v5), QoS::ExactlyOnce);
	}
}
