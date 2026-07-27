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

	#[test]
	fn qos_round_trips_through_both_backend_enums() {
		for qos in ALL {
			assert_eq!(from_backend_v4(to_backend_v4(qos)), qos);
			assert_eq!(from_backend_v5(to_backend_v5(qos)), qos);
		}
	}

	/// The wire encoding is the same for both protocols, so the two pairs must
	/// agree level for level. A divergence here would be a silent QoS downgrade
	/// on one protocol only.
	#[test]
	fn the_two_protocol_pairs_agree() {
		for qos in ALL {
			assert_eq!(to_backend_v4(qos) as u8, to_backend_v5(qos) as u8);
		}
	}
}
