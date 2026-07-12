//! Message serialization traits and implementations.

use std::fmt::Debug;

#[cfg(feature = "bincode-serializer")]
use bincode::{Decode, Encode};
// Used by the serde-based serializers; unused under `--no-default-features`.
#[cfg(any(
	feature = "json",
	feature = "messagepack",
	feature = "cbor",
	feature = "postcard",
	feature = "ron",
	feature = "flexbuffers",
))]
use serde::{Serialize, de::DeserializeOwned};

/// Trait for serializing and deserializing MQTT message payloads.
///
/// Implement this trait to use custom serialization formats.
pub trait MessageSerializer<T>:
	Default + Clone + Send + Sync + 'static
{
	/// Error type for serialization failures
	type SerializeError: Debug + Send + Sync + 'static;
	/// Error type for deserialization failures
	type DeserializeError: Debug + Send + Sync + 'static;

	/// Convert data to bytes for MQTT transmission
	fn serialize(&self, data: &T) -> Result<Vec<u8>, Self::SerializeError>;
	/// Convert bytes from MQTT into typed data
	fn deserialize(&self, bytes: &[u8]) -> Result<T, Self::DeserializeError>;
}

/// Default serializer using bincode format.
///
/// Requires types to implement `bincode::Encode` and `bincode::Decode`.
///
/// Available when the `bincode-serializer` feature is enabled (default).
#[cfg(feature = "bincode-serializer")]
#[derive(Clone, Default)]
pub struct BincodeSerializer {
	config: bincode::config::Configuration,
}

#[cfg(feature = "bincode-serializer")]
impl BincodeSerializer {
	/// Creates a new serializer with default configuration.
	pub fn new() -> Self {
		Self::default()
	}

	/// Creates a serializer with custom bincode configuration.
	pub fn with_config(config: bincode::config::Configuration) -> Self {
		Self { config }
	}
}

#[cfg(feature = "bincode-serializer")]
impl<T> MessageSerializer<T> for BincodeSerializer
where T: Encode + Decode<()> + 'static
{
	type SerializeError = bincode::error::EncodeError;
	type DeserializeError = bincode::error::DecodeError;

	fn serialize(&self, data: &T) -> Result<Vec<u8>, Self::SerializeError> {
		bincode::encode_to_vec(data, self.config)
	}

	fn deserialize(&self, bytes: &[u8]) -> Result<T, Self::DeserializeError> {
		bincode::decode_from_slice(bytes, self.config).map(|(value, _)| value)
	}
}

/// JSON serializer using serde_json.
///
/// Requires types to implement `serde::Serialize` and `serde::de::DeserializeOwned`.
///
/// Available when the `json` feature is enabled.
#[cfg(feature = "json")]
#[derive(Clone, Default)]
pub struct JsonSerializer;

#[cfg(feature = "json")]
impl JsonSerializer {
	/// Creates a new JSON serializer.
	pub fn new() -> Self {
		Self
	}
}

#[cfg(feature = "json")]
impl<T> MessageSerializer<T> for JsonSerializer
where T: Serialize + DeserializeOwned + 'static
{
	type SerializeError = serde_json::Error;
	type DeserializeError = serde_json::Error;

	fn serialize(&self, data: &T) -> Result<Vec<u8>, Self::SerializeError> {
		serde_json::to_vec(data)
	}

	fn deserialize(&self, bytes: &[u8]) -> Result<T, Self::DeserializeError> {
		serde_json::from_slice(bytes)
	}
}

/// MessagePack serializer using rmp-serde.
///
/// Requires types to implement `serde::Serialize` and `serde::de::DeserializeOwned`.
///
/// Available when the `messagepack` feature is enabled.
#[cfg(feature = "messagepack")]
#[derive(Clone, Default)]
pub struct MessagePackSerializer;

#[cfg(feature = "messagepack")]
impl MessagePackSerializer {
	/// Creates a new MessagePack serializer.
	pub fn new() -> Self {
		Self
	}
}

#[cfg(feature = "messagepack")]
impl<T> MessageSerializer<T> for MessagePackSerializer
where T: Serialize + DeserializeOwned + 'static
{
	type SerializeError = rmp_serde::encode::Error;
	type DeserializeError = rmp_serde::decode::Error;

	fn serialize(&self, data: &T) -> Result<Vec<u8>, Self::SerializeError> {
		rmp_serde::to_vec(data)
	}

	fn deserialize(&self, bytes: &[u8]) -> Result<T, Self::DeserializeError> {
		rmp_serde::from_slice(bytes)
	}
}

/// CBOR serializer using ciborium.
///
/// Requires types to implement `serde::Serialize` and `serde::de::DeserializeOwned`.
///
/// Available when the `cbor` feature is enabled.
#[cfg(feature = "cbor")]
#[derive(Clone, Default)]
pub struct CborSerializer;

#[cfg(feature = "cbor")]
impl CborSerializer {
	/// Creates a new CBOR serializer.
	pub fn new() -> Self {
		Self
	}
}

#[cfg(feature = "cbor")]
impl<T> MessageSerializer<T> for CborSerializer
where T: Serialize + DeserializeOwned + 'static
{
	type SerializeError = ciborium::ser::Error<std::io::Error>;
	type DeserializeError = ciborium::de::Error<std::io::Error>;

	fn serialize(&self, data: &T) -> Result<Vec<u8>, Self::SerializeError> {
		let mut buffer = Vec::new();
		ciborium::ser::into_writer(data, &mut buffer)?;
		Ok(buffer)
	}

	fn deserialize(&self, bytes: &[u8]) -> Result<T, Self::DeserializeError> {
		ciborium::de::from_reader(bytes)
	}
}

/// Postcard serializer using postcard crate.
///
/// Requires types to implement `serde::Serialize` and `serde::de::DeserializeOwned`.
/// Optimized for no_std environments and embedded systems.
///
/// Available when the `postcard` feature is enabled.
#[cfg(feature = "postcard")]
#[derive(Clone, Default)]
pub struct PostcardSerializer;

#[cfg(feature = "postcard")]
impl PostcardSerializer {
	/// Creates a new Postcard serializer.
	pub fn new() -> Self {
		Self
	}
}

#[cfg(feature = "postcard")]
impl<T> MessageSerializer<T> for PostcardSerializer
where T: Serialize + DeserializeOwned + 'static
{
	type SerializeError = postcard::Error;
	type DeserializeError = postcard::Error;

	fn serialize(&self, data: &T) -> Result<Vec<u8>, Self::SerializeError> {
		postcard::to_allocvec(data)
	}

	fn deserialize(&self, bytes: &[u8]) -> Result<T, Self::DeserializeError> {
		postcard::from_bytes(bytes)
	}
}

/// Protocol Buffers serializer using prost crate.
///
/// Requires types to implement `prost::Message` trait.
/// Industry standard for high-performance data interchange.
///
/// Available when the `protobuf` feature is enabled.
#[cfg(feature = "protobuf")]
#[derive(Clone, Default)]
pub struct ProtobufSerializer;

#[cfg(feature = "protobuf")]
impl ProtobufSerializer {
	/// Creates a new Protobuf serializer.
	pub fn new() -> Self {
		Self
	}
}

#[cfg(feature = "protobuf")]
impl<T> MessageSerializer<T> for ProtobufSerializer
where T: prost::Message + Default + 'static
{
	type SerializeError = prost::EncodeError;
	type DeserializeError = prost::DecodeError;

	fn serialize(&self, data: &T) -> Result<Vec<u8>, Self::SerializeError> {
		let mut buf = Vec::new();
		data.encode(&mut buf)?;
		Ok(buf)
	}

	fn deserialize(&self, bytes: &[u8]) -> Result<T, Self::DeserializeError> {
		T::decode(bytes)
	}
}

/// RON (Rusty Object Notation) serializer using ron crate.
///
/// Requires types to implement `serde::Serialize` and `serde::de::DeserializeOwned`.
/// Human-readable format ideal for configuration files and debugging.
///
/// Available when the `ron` feature is enabled.
#[cfg(feature = "ron")]
#[derive(Clone, Default)]
pub struct RonSerializer;

#[cfg(feature = "ron")]
impl RonSerializer {
	/// Creates a new RON serializer.
	pub fn new() -> Self {
		Self
	}
}

#[cfg(feature = "ron")]
impl<T> MessageSerializer<T> for RonSerializer
where T: Serialize + DeserializeOwned + 'static
{
	type SerializeError = Box<dyn std::error::Error + Send + Sync>;
	type DeserializeError = Box<dyn std::error::Error + Send + Sync>;

	fn serialize(&self, data: &T) -> Result<Vec<u8>, Self::SerializeError> {
		let string = ron::to_string(data)?;
		Ok(string.into_bytes())
	}

	fn deserialize(&self, bytes: &[u8]) -> Result<T, Self::DeserializeError> {
		let string = std::str::from_utf8(bytes)?; // Clean error handling without hacks
		Ok(ron::from_str(string)?)
	}
}

/// Flexbuffers serializer using flexbuffers crate.
///
/// Requires types to implement `serde::Serialize` and `serde::de::DeserializeOwned`.
/// Zero-copy schemaless binary format from Google FlatBuffers.
///
/// Available when the `flexbuffers` feature is enabled.
#[cfg(feature = "flexbuffers")]
#[derive(Clone, Default)]
pub struct FlexbuffersSerializer;

#[cfg(feature = "flexbuffers")]
impl FlexbuffersSerializer {
	/// Creates a new Flexbuffers serializer.
	pub fn new() -> Self {
		Self
	}
}

#[cfg(feature = "flexbuffers")]
impl<T> MessageSerializer<T> for FlexbuffersSerializer
where T: Serialize + DeserializeOwned + 'static
{
	type SerializeError = flexbuffers::SerializationError;
	type DeserializeError = flexbuffers::DeserializationError;

	fn serialize(&self, data: &T) -> Result<Vec<u8>, Self::SerializeError> {
		flexbuffers::to_vec(data)
	}

	fn deserialize(&self, bytes: &[u8]) -> Result<T, Self::DeserializeError> {
		flexbuffers::from_slice(bytes)
	}
}

/// Text serializer for *bare* `Display`/`FromStr` payloads.
///
/// Serializes a value to its `Display` string and parses it back with
/// `FromStr`, carrying the bare value on the wire (`21.5`, `ON`, `255,0,0`)
/// rather than a framed struct. This is the shape most non-Rust MQTT systems
/// (Home Assistant, Tasmota, Homie, Zigbee2MQTT) speak — where `JsonSerializer`
/// would quote strings (`"21.5"`) and `BincodeSerializer` would length-prefix.
///
/// It reuses the exact `Display`/`FromStr` pair that topic parameters already
/// use, so `String`, all numbers, `bool`, and any user type that formats as a
/// delimited token (e.g. a `Color` printing `r,g,b`) round-trip as bare text.
///
/// `deserialize` trims surrounding whitespace before parsing, so a trailing
/// newline appended on the wire (`b"21.5\n"`) still parses. Note the resulting
/// asymmetry for `String` payloads: a value with leading/trailing spaces does
/// not round-trip (`" hi "` deserializes back to `"hi"`).
///
/// Always available — pulls no extra dependency.
#[derive(Clone, Default)]
pub struct TextSerializer;

impl TextSerializer {
	/// Creates a new text serializer.
	pub fn new() -> Self {
		Self
	}
}

/// Deserialization failure for [`TextSerializer`]: the payload was not UTF-8,
/// or `FromStr` rejected the text.
#[derive(Debug, thiserror::Error)]
pub enum TextDeserializeError<E: std::error::Error + 'static> {
	/// The payload bytes were not valid UTF-8.
	#[error("payload was not valid UTF-8: {0}")]
	Utf8(#[source] std::str::Utf8Error),
	/// `FromStr` failed to parse the (trimmed) text payload.
	#[error("failed to parse text payload: {0}")]
	Parse(#[source] E),
}

impl<T> MessageSerializer<T> for TextSerializer
where
	T: std::fmt::Display + std::str::FromStr + 'static,
	T::Err: std::error::Error + Send + Sync + 'static,
{
	type SerializeError = std::convert::Infallible;
	type DeserializeError = TextDeserializeError<T::Err>;

	fn serialize(&self, data: &T) -> Result<Vec<u8>, Self::SerializeError> {
		Ok(data.to_string().into_bytes())
	}

	fn deserialize(&self, bytes: &[u8]) -> Result<T, Self::DeserializeError> {
		let text =
			std::str::from_utf8(bytes).map_err(TextDeserializeError::Utf8)?;
		text.trim().parse().map_err(TextDeserializeError::Parse)
	}
}

/// Identity serializer for opaque byte payloads.
///
/// Passes bytes through unchanged in both directions — no framing, no
/// interpretation. Use it for tunnels, stream bridges, or any topic carrying an
/// already-encoded blob the client should not touch. Implemented for `Vec<u8>`
/// and [`bytes::Bytes`].
///
/// Always available — pulls no extra dependency.
#[derive(Clone, Default)]
pub struct RawBytesSerializer;

impl RawBytesSerializer {
	/// Creates a new raw-bytes serializer.
	pub fn new() -> Self {
		Self
	}
}

impl MessageSerializer<Vec<u8>> for RawBytesSerializer {
	type SerializeError = std::convert::Infallible;
	type DeserializeError = std::convert::Infallible;

	fn serialize(
		&self,
		data: &Vec<u8>,
	) -> Result<Vec<u8>, Self::SerializeError> {
		Ok(data.clone())
	}

	fn deserialize(
		&self,
		bytes: &[u8],
	) -> Result<Vec<u8>, Self::DeserializeError> {
		Ok(bytes.to_vec())
	}
}

impl MessageSerializer<bytes::Bytes> for RawBytesSerializer {
	type SerializeError = std::convert::Infallible;
	type DeserializeError = std::convert::Infallible;

	fn serialize(
		&self,
		data: &bytes::Bytes,
	) -> Result<Vec<u8>, Self::SerializeError> {
		Ok(data.to_vec())
	}

	fn deserialize(
		&self,
		bytes: &[u8],
	) -> Result<bytes::Bytes, Self::DeserializeError> {
		Ok(bytes::Bytes::copy_from_slice(bytes))
	}
}

#[cfg(test)]
mod tests {
	//! Round-trip tests (`serialize` → `deserialize` → equality) for the
	//! built-in serializers. Each test is gated by the same feature that gates
	//! the serializer it exercises. `protobuf` is intentionally not covered
	//! here — `ProtobufSerializer` requires a `prost::Message` type, which would
	//! need a generated/hand-written protobuf type beyond a minimal unit test.

	// Generic over any serializer (not serde-specific). Always compiled: the
	// always-on Text/RawBytes round-trip tests use it, so it is never dead.
	fn round_trip<S, T>(serializer: &S, value: &T)
	where
		S: super::MessageSerializer<T>,
		T: PartialEq + std::fmt::Debug,
	{
		let bytes = serializer
			.serialize(value)
			.expect("serialize should succeed");
		let restored = serializer
			.deserialize(&bytes)
			.expect("deserialize should succeed");
		assert_eq!(&restored, value, "round-trip must preserve the value");
	}

	// Shared message for the serde-based serializers. `serde` (with `derive`) is
	// a non-optional dependency of this crate, so this type always compiles.
	#[cfg(any(
		feature = "json",
		feature = "messagepack",
		feature = "cbor",
		feature = "postcard",
		feature = "ron",
		feature = "flexbuffers",
	))]
	#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq)]
	struct SerdeMsg {
		text: String,
		id: u32,
	}

	#[cfg(any(
		feature = "json",
		feature = "messagepack",
		feature = "cbor",
		feature = "postcard",
		feature = "ron",
		feature = "flexbuffers",
	))]
	fn serde_sample() -> SerdeMsg {
		SerdeMsg {
			text: "round-trip".to_string(),
			id: 42,
		}
	}

	#[cfg(feature = "bincode-serializer")]
	#[test]
	fn bincode_round_trip() {
		#[derive(bincode::Encode, bincode::Decode, Debug, PartialEq)]
		struct BincodeMsg {
			text: String,
			id: u32,
		}
		let msg = BincodeMsg {
			text: "round-trip".to_string(),
			id: 42,
		};
		round_trip(&super::BincodeSerializer::new(), &msg);
	}

	#[cfg(feature = "json")]
	#[test]
	fn json_round_trip() {
		round_trip(&super::JsonSerializer::new(), &serde_sample());
	}

	#[cfg(feature = "messagepack")]
	#[test]
	fn messagepack_round_trip() {
		round_trip(&super::MessagePackSerializer::new(), &serde_sample());
	}

	#[cfg(feature = "cbor")]
	#[test]
	fn cbor_round_trip() {
		round_trip(&super::CborSerializer::new(), &serde_sample());
	}

	#[cfg(feature = "postcard")]
	#[test]
	fn postcard_round_trip() {
		round_trip(&super::PostcardSerializer::new(), &serde_sample());
	}

	#[cfg(feature = "ron")]
	#[test]
	fn ron_round_trip() {
		round_trip(&super::RonSerializer::new(), &serde_sample());
	}

	#[cfg(feature = "flexbuffers")]
	#[test]
	fn flexbuffers_round_trip() {
		round_trip(&super::FlexbuffersSerializer::new(), &serde_sample());
	}

	// --- TextSerializer / RawBytesSerializer (always-on) ---

	// A user compound type carried as bare `r,g,b` text — the flagship shape
	// (Homie color) and proof the serializer works over any `Display + FromStr`.
	#[derive(Debug, PartialEq, Clone)]
	struct Color {
		r: u8,
		g: u8,
		b: u8,
	}

	impl std::fmt::Display for Color {
		fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
			write!(f, "{},{},{}", self.r, self.g, self.b)
		}
	}

	impl std::str::FromStr for Color {
		type Err = std::num::ParseIntError;

		fn from_str(s: &str) -> Result<Self, Self::Err> {
			let mut parts = s.split(',').map(|p| p.trim().parse::<u8>());
			let mut next = || parts.next().unwrap_or_else(|| "".parse::<u8>());
			Ok(Color {
				r: next()?,
				g: next()?,
				b: next()?,
			})
		}
	}

	#[test]
	fn text_round_trip() {
		let text = super::TextSerializer::new();
		round_trip(&text, &21.5_f64);
		round_trip(&text, &true);
		round_trip(&text, &"heating".to_string());
		round_trip(&text, &Color { r: 255, g: 0, b: 0 });
	}

	#[test]
	fn text_trims_trailing_newline() {
		let text = super::TextSerializer::new();
		let value: f64 = <super::TextSerializer as super::MessageSerializer<
			f64,
		>>::deserialize(&text, b"21.5\n")
		.expect("trailing newline should be trimmed before parsing");
		assert_eq!(value, 21.5);
	}

	#[test]
	fn text_rejects_non_utf8() {
		let text = super::TextSerializer::new();
		let err = <super::TextSerializer as super::MessageSerializer<f64>>::deserialize(
			&text,
			&[0xff, 0xfe],
		)
		.expect_err("invalid UTF-8 must fail");
		assert!(matches!(err, super::TextDeserializeError::Utf8(_)));
	}

	#[test]
	fn text_rejects_bad_parse() {
		let text = super::TextSerializer::new();
		let err = <super::TextSerializer as super::MessageSerializer<f64>>::deserialize(
			&text,
			b"not-a-number",
		)
		.expect_err("unparseable text must fail");
		assert!(matches!(err, super::TextDeserializeError::Parse(_)));
	}

	#[test]
	fn raw_bytes_round_trip() {
		let raw = super::RawBytesSerializer::new();
		round_trip(&raw, &vec![0u8, 1, 2, 255]);
		round_trip(&raw, &bytes::Bytes::from_static(&[7, 8, 9]));
	}
}
