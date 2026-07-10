//! Quality of Service (QoS) levels for MQTT
//!
//! Defines the three standard MQTT QoS levels independent of any specific
//! MQTT client implementation.
//!
//! This module provides conversions to/from popular MQTT client libraries:
//! - `rumqttc` - Enable with feature `rumqttc`
//! - `paho-mqtt` - Enable with feature `paho-mqtt`
//! - `ntex-mqtt` - Enable with feature `ntex-mqtt`
//!
//! These features only add **type conversions** between [`QoS`] and the client's
//! own QoS type — they pull in the client crate purely for its types and do not
//! drive any connection. How that client itself is built stays under your
//! control: this crate depends on each with `default-features = false`, so it
//! never forces a native toolchain on you. In particular `paho-mqtt` links a
//! C library — its default `bundled` feature builds it from source (needs CMake)
//! while otherwise it expects a system-installed Paho C library. Since you would
//! only enable the `paho-mqtt` feature when you already use `paho-mqtt` as your
//! client, Cargo's (additive) feature unification applies your own build choice
//! there, and everything links as expected.

use std::fmt;

/// MQTT Quality of Service levels
///
/// Defines delivery guarantees for MQTT messages:
/// - `AtMostOnce` (0): Best effort delivery, no guarantees
/// - `AtLeastOnce` (1): Message delivered at least once, duplicates possible
/// - `ExactlyOnce` (2): Message delivered exactly once, highest guarantee
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum QoS {
	/// QoS 0: At most once delivery (fire and forget)
	AtMostOnce = 0,
	/// QoS 1: At least once delivery (acknowledged delivery)
	AtLeastOnce = 1,
	/// QoS 2: Exactly once delivery (assured delivery)
	ExactlyOnce = 2,
}

impl QoS {
	/// Convert to rumqttc QoS type
	///
	/// # Example
	/// ```ignore
	/// let qos = QoS::AtLeastOnce;
	/// let rumqttc_qos = qos.to_rumqttc();
	/// ```
	#[cfg(feature = "rumqttc")]
	pub fn to_rumqttc(self) -> rumqttc::QoS {
		match self {
			| QoS::AtMostOnce => rumqttc::QoS::AtMostOnce,
			| QoS::AtLeastOnce => rumqttc::QoS::AtLeastOnce,
			| QoS::ExactlyOnce => rumqttc::QoS::ExactlyOnce,
		}
	}

	/// Convert to rumqttc MQTT v5 QoS type
	///
	/// Upstream `rumqttc` ships a distinct `QoS` enum under `v5::mqttbytes`, so
	/// this cannot reuse [`to_rumqttc`](Self::to_rumqttc).
	#[cfg(feature = "rumqttc")]
	pub fn to_rumqttc_v5(self) -> rumqttc::v5::mqttbytes::QoS {
		use rumqttc::v5::mqttbytes::QoS as V5;
		match self {
			| QoS::AtMostOnce => V5::AtMostOnce,
			| QoS::AtLeastOnce => V5::AtLeastOnce,
			| QoS::ExactlyOnce => V5::ExactlyOnce,
		}
	}

	/// Convert to paho-mqtt QoS type
	///
	/// # Example
	/// ```ignore
	/// let qos = QoS::AtLeastOnce;
	/// let paho_qos = qos.to_paho_mqtt();
	/// ```
	#[cfg(feature = "paho-mqtt")]
	pub fn to_paho_mqtt(self) -> paho_mqtt::QoS {
		match self {
			| QoS::AtMostOnce => paho_mqtt::QoS::AtMostOnce,
			| QoS::AtLeastOnce => paho_mqtt::QoS::AtLeastOnce,
			| QoS::ExactlyOnce => paho_mqtt::QoS::ExactlyOnce,
		}
	}

	/// Convert to ntex-mqtt QoS type
	///
	/// # Example
	/// ```ignore
	/// let qos = QoS::AtLeastOnce;
	/// let ntex_qos = qos.to_ntex_mqtt();
	/// ```
	#[cfg(feature = "ntex-mqtt")]
	pub fn to_ntex_mqtt(self) -> ntex_mqtt::QoS {
		match self {
			| QoS::AtMostOnce => ntex_mqtt::QoS::AtMostOnce,
			| QoS::AtLeastOnce => ntex_mqtt::QoS::AtLeastOnce,
			| QoS::ExactlyOnce => ntex_mqtt::QoS::ExactlyOnce,
		}
	}
}

#[cfg(feature = "rumqttc")]
impl From<rumqttc::QoS> for QoS {
	fn from(qos: rumqttc::QoS) -> Self {
		match qos {
			| rumqttc::QoS::AtMostOnce => QoS::AtMostOnce,
			| rumqttc::QoS::AtLeastOnce => QoS::AtLeastOnce,
			| rumqttc::QoS::ExactlyOnce => QoS::ExactlyOnce,
		}
	}
}

#[cfg(feature = "rumqttc")]
impl From<rumqttc::v5::mqttbytes::QoS> for QoS {
	fn from(qos: rumqttc::v5::mqttbytes::QoS) -> Self {
		use rumqttc::v5::mqttbytes::QoS as V5;
		match qos {
			| V5::AtMostOnce => QoS::AtMostOnce,
			| V5::AtLeastOnce => QoS::AtLeastOnce,
			| V5::ExactlyOnce => QoS::ExactlyOnce,
		}
	}
}

#[cfg(feature = "paho-mqtt")]
impl From<paho_mqtt::QoS> for QoS {
	fn from(qos: paho_mqtt::QoS) -> Self {
		match qos {
			| paho_mqtt::QoS::AtMostOnce => QoS::AtMostOnce,
			| paho_mqtt::QoS::AtLeastOnce => QoS::AtLeastOnce,
			| paho_mqtt::QoS::ExactlyOnce => QoS::ExactlyOnce,
		}
	}
}

#[cfg(feature = "ntex-mqtt")]
impl From<ntex_mqtt::QoS> for QoS {
	fn from(qos: ntex_mqtt::QoS) -> Self {
		match qos {
			| ntex_mqtt::QoS::AtMostOnce => QoS::AtMostOnce,
			| ntex_mqtt::QoS::AtLeastOnce => QoS::AtLeastOnce,
			| ntex_mqtt::QoS::ExactlyOnce => QoS::ExactlyOnce,
		}
	}
}

impl fmt::Display for QoS {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			| QoS::AtMostOnce => write!(f, "QoS0"),
			| QoS::AtLeastOnce => write!(f, "QoS1"),
			| QoS::ExactlyOnce => write!(f, "QoS2"),
		}
	}
}

#[cfg(all(test, feature = "rumqttc"))]
mod rumqttc_v5_tests {
	use super::QoS;

	#[test]
	fn v5_round_trip_all_levels() {
		for qos in [QoS::AtMostOnce, QoS::AtLeastOnce, QoS::ExactlyOnce] {
			assert_eq!(QoS::from(qos.to_rumqttc_v5()), qos);
		}
	}

	#[test]
	fn v5_is_a_distinct_enum_from_v4() {
		use rumqttc::v5::mqttbytes::QoS as V5;
		assert_eq!(QoS::AtLeastOnce.to_rumqttc_v5(), V5::AtLeastOnce);
		assert_eq!(QoS::from(V5::ExactlyOnce), QoS::ExactlyOnce);
	}
}
