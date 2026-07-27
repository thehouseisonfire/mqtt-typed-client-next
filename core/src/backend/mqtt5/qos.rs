//! QoS conversions for mqtt5.
//!
//! One pair, like the fork and unlike upstream rumqttc: mqtt5 has a single
//! `QoS` type shared by both protocol versions. Free functions rather than
//! `From` impls — both types are foreign to core, so an impl here is an orphan
//! violation. See `backend/rumqttc/qos.rs` for the same reasoning at length.

use mqtt_topic_engine::QoS;

pub(super) type BackendQoS = ::mqtt5::QoS;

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

	/// Anchored on the discriminant, which is the MQTT wire value — a round
	/// trip alone is satisfied by any consistent permutation.
	#[test]
	fn every_conversion_preserves_the_wire_level() {
		for qos in [QoS::AtMostOnce, QoS::AtLeastOnce, QoS::ExactlyOnce] {
			assert_eq!(to_backend(qos) as u8, qos as u8);
		}
		for backend in [
			BackendQoS::AtMostOnce,
			BackendQoS::AtLeastOnce,
			BackendQoS::ExactlyOnce,
		] {
			assert_eq!(from_backend(backend) as u8, backend as u8);
		}
	}
}
