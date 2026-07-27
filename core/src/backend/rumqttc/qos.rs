//! QoS conversions for upstream rumqttc.
//!
//! These used to live in the published `mqtt-topic-engine` behind its `rumqttc`
//! feature, which `backend-rumqttc` enabled through
//! `mqtt-topic-engine/rumqttc`. That made methods whose signatures name a
//! backend crate appear and disappear from a semver-covered public re-export
//! with the selected backend, and it meant a third backend would have wanted a
//! third pair of conversions inside a topic-matching crate. The feature link is
//! cut; the mapping lives with the backend that needs it, as it already does
//! for the fork (`super::super::rumqttc_next::qos`).
//!
//! Free functions rather than `From` impls: both types are foreign to core, so
//! an impl here is an orphan violation. Not a style preference.
//!
//! Upstream needs TWO pairs where the fork needs one: its v4 and v5 `QoS` are
//! distinct enums, whereas the fork unified them into `mqttbytes-core`.

use mqtt_topic_engine::QoS;

pub(super) type BackendQoSV4 = ::rumqttc::QoS;
pub(super) type BackendQoSV5 = ::rumqttc::v5::mqttbytes::QoS;

pub(super) fn to_backend_v4(qos: QoS) -> BackendQoSV4 {
	match qos {
		| QoS::AtMostOnce => BackendQoSV4::AtMostOnce,
		| QoS::AtLeastOnce => BackendQoSV4::AtLeastOnce,
		| QoS::ExactlyOnce => BackendQoSV4::ExactlyOnce,
	}
}

pub(super) fn from_backend_v4(qos: BackendQoSV4) -> QoS {
	match qos {
		| BackendQoSV4::AtMostOnce => QoS::AtMostOnce,
		| BackendQoSV4::AtLeastOnce => QoS::AtLeastOnce,
		| BackendQoSV4::ExactlyOnce => QoS::ExactlyOnce,
	}
}

pub(super) fn to_backend_v5(qos: QoS) -> BackendQoSV5 {
	match qos {
		| QoS::AtMostOnce => BackendQoSV5::AtMostOnce,
		| QoS::AtLeastOnce => BackendQoSV5::AtLeastOnce,
		| QoS::ExactlyOnce => BackendQoSV5::ExactlyOnce,
	}
}

pub(super) fn from_backend_v5(qos: BackendQoSV5) -> QoS {
	match qos {
		| BackendQoSV5::AtMostOnce => QoS::AtMostOnce,
		| BackendQoSV5::AtLeastOnce => QoS::AtLeastOnce,
		| BackendQoSV5::ExactlyOnce => QoS::ExactlyOnce,
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	const ALL: [QoS; 3] = [QoS::AtMostOnce, QoS::AtLeastOnce, QoS::ExactlyOnce];

	/// Anchored on the DISCRIMINANT, not on a round trip. All four enums declare
	/// explicit `0/1/2`, and those are the MQTT wire values, so this compares
	/// against external truth rather than against the other direction of the
	/// same mapping. A round-trip test alone is satisfied by any *consistent*
	/// permutation — a pair that mapped `AtMostOnce` to QoS 2 and back would
	/// pass it while silently publishing at the wrong level.
	#[test]
	fn every_conversion_preserves_the_wire_level() {
		for qos in ALL {
			assert_eq!(to_backend_v4(qos) as u8, qos as u8);
			assert_eq!(to_backend_v5(qos) as u8, qos as u8);
		}
		for backend in [
			BackendQoSV4::AtMostOnce,
			BackendQoSV4::AtLeastOnce,
			BackendQoSV4::ExactlyOnce,
		] {
			assert_eq!(from_backend_v4(backend) as u8, backend as u8);
		}
		for backend in [
			BackendQoSV5::AtMostOnce,
			BackendQoSV5::AtLeastOnce,
			BackendQoSV5::ExactlyOnce,
		] {
			assert_eq!(from_backend_v5(backend) as u8, backend as u8);
		}
	}

	/// The property that forces TWO pairs here where the fork needs one. If
	/// upstream ever unifies its protocol enums, this file's whole rationale
	/// changes and the alarm should fire — the mirror of the fork's
	/// `v4_and_v5_share_one_qos_type`.
	#[test]
	fn upstream_v4_and_v5_qos_are_distinct_types() {
		use std::any::TypeId;

		assert_ne!(TypeId::of::<BackendQoSV4>(), TypeId::of::<BackendQoSV5>());
	}
}
