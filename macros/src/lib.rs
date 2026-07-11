//! # MQTT Typed Client Macros
//!
//! This crate provides procedural macros for generating typed MQTT subscribers
//! and publishers with automatic topic parameter extraction and payload serialization.
//!
//! ## Overview
//!
//! The main macro `mqtt_topic` allows you to annotate a struct with
//! a topic pattern, automatically generating the necessary trait implementations
//! and helper methods for MQTT subscription and publishing.
//!
//! ## Features
//!
//! - **Topic Parameter Extraction**: Automatically extracts named parameters from MQTT topics
//! - **Type Safety**: Compile-time validation of struct fields against topic patterns
//! - **Flexible Payload Handling**: Support for custom payload types with automatic serialization
//! - **Optional Topic Access**: Include the full topic match information if needed
//! - **Dual Mode Generation**: Generate subscriber, publisher, or both methods
//! - **Generated Helper Methods**: Convenient subscription and publishing methods with pattern constants
//!
//! ## Quick Start
//!
//! ```rust,ignore
//! use mqtt_typed_client_macros::mqtt_topic;
//! use std::sync::Arc;
//! use mqtt_typed_client_core::topic::topic_match::TopicMatch;
//!
//! #[derive(Debug)]
//! #[mqtt_topic("sensors/{sensor_id}/temperature/{room}")]
//! struct TemperatureReading {
//!     sensor_id: u32,           // Extracted from {sensor_id} in topic
//!     room: String,             // Extracted from {room} in topic
//!     payload: f64,             // Message payload (temperature value)
//!     topic: Arc<TopicMatch>,   // Optional: full topic match info
//! }
//!
//! // Generated constants:
//! // TemperatureReading::TOPIC_PATTERN = "sensors/{sensor_id}/temperature/{room}"
//! // TemperatureReading::MQTT_PATTERN = "sensors/+/temperature/+"
//!
//! // Generated methods:
//! // let subscriber = TemperatureReading::subscribe(&client).await?;
//! // TemperatureReading::publish(&client, sensor_id, room, &data).await?;
//! ```
//!
//! ## Supported Field Types
//!
//! - **Topic Parameters**: Any field name matching a `{parameter}` in the topic pattern
//! - **`payload`**: The message payload, can be any deserializable type
//! - **`topic`**: Must be `Arc<TopicMatch>`, provides access to full topic information
//!
//! ## Topic Pattern Syntax
//!
//! - `{param_name}` - Named parameter that becomes a struct field
//! - `+` - Anonymous single-level wildcard (not extracted)
//! - `#` - Anonymous multi-level wildcard (not extracted, must be last)
//! - `{param_name:#}` - Named multi-level wildcard (extracted as string)
//!
//! ### ⚠️ Publisher Limitations
//!
//! **Multi-level wildcards (`#` or `{param:#}`) are not supported for publishers**
//! because they represent variable-length topic segments that cannot be constructed
//! from fixed parameters.
//!
//! ```rust,ignore
//! use mqtt_typed_client_macros::mqtt_topic;
//!
//! // ✅ This works for both subscriber and publisher
//! #[mqtt_topic("sensors/{sensor_id}/data")]
//! struct SensorData { sensor_id: u32, payload: f64 }
//!
//! // ✅ This works for subscriber only
//! #[mqtt_topic("alerts/{category}/#", subscriber)]
//! struct Alert { category: String, payload: String }
//!
//! // ❌ This will cause a compile error
//! // #[mqtt_topic("events/{event_type}/{details:#}")]
//! // struct Event { /* ... */ }
//!
//! // 🔧 Solution: Use separate structs
//! #[mqtt_topic("events/{event_type}/{details:#}", subscriber)]  
//! struct EventReceived { event_type: String, details: String, payload: Vec<u8> }
//!
//! #[mqtt_topic("events/{event_type}", publisher)]
//! struct EventToSend { event_type: String, payload: Vec<u8> }
//! ```

mod analysis;
#[cfg(test)]
mod analysis_test;
mod codegen;
#[cfg(test)]
mod codegen_test;
mod codegen_typed_client;
#[cfg(test)]
mod lib_test;
mod naming;

use mqtt_typed_client_core::topic::CacheStrategy;
use mqtt_typed_client_core::topic::topic_pattern_path::TopicPatternPath;
use proc_macro::TokenStream;
use syn::{LitStr, parse_macro_input};

// Re-export key types for testing and advanced usage
// pub use analysis::{StructAnalysisContext, TopicParam};
// pub use codegen::{CodeGenerator, GenerationInfo};

/// Generate a typed MQTT subscriber and/or publisher from a struct and topic pattern
///
/// This macro analyzes the annotated struct and generates:
/// 1. `FromMqttMessage` trait implementation for message conversion (if subscriber enabled)
/// 2. Helper constants (`TOPIC_PATTERN`, `MQTT_PATTERN`)
/// 3. Async `subscribe()` method for easy subscription (if subscriber enabled)
/// 4. `publish()` and `get_publisher()` methods for publishing (if publisher enabled)
///
/// ## Arguments
///
/// The macro takes a topic pattern string and optional mode flags:
/// - `#[mqtt_topic("pattern")]` - Generate both subscriber and publisher (default)
/// - `#[mqtt_topic("pattern", subscriber)]` - Generate only subscriber
/// - `#[mqtt_topic("pattern", publisher)]` - Generate only publisher
/// - `#[mqtt_topic("pattern", subscriber, publisher)]` - Generate both (explicit)
///
/// The pattern can include:
/// - Literal segments: `sensors`, `data`, `status`
/// - Named wildcards: `{sensor_id}`, `{room}`, `{device_type}`
/// - Anonymous wildcards: `+` (single level), `#` (multi-level, subscriber-only)
///
/// ## Struct Requirements
///
/// The annotated struct must:
/// - Be a struct with named fields
/// - Only contain fields that correspond to:
///   - Topic parameters (matching `{param}` names in the pattern)
///   - `payload` field (optional, for message data)
///   - `topic` field (optional, must be `Arc<TopicMatch>`)
///
/// ## Generated Code
///
/// For a struct annotated with `#[mqtt_topic("sensors/{id}/data")]`:
///
/// ```rust,ignore,ignore
/// // Subscriber functionality (if enabled)
/// impl<DE> FromMqttMessage<PayloadType, DE> for YourStruct {
///     fn from_mqtt_message(
///         topic: Arc<TopicMatch>,
///         payload: PayloadType,
///     ) -> Result<Self, MessageConversionError<DE>> {
///         // Parameter extraction and struct construction
///     }
/// }
///
/// impl YourStruct {
///     pub const TOPIC_PATTERN: &'static str = "sensors/{id}/data";
///     pub const MQTT_PATTERN: &'static str = "sensors/+/data";
///     
///     // Subscriber methods (if enabled)
///     pub async fn subscribe<F>(client: &MqttClient<F>) -> Result<...> {
///         // Subscription logic
///     }
///     
///     // Publisher methods (if enabled)
///     pub async fn publish<F>(client: &MqttClient<F>, id: ParamType, data: &PayloadType) -> Result<...> {
///         // Publishing logic
///     }
///     
///     pub fn get_publisher<F>(client: &MqttClient<F>, id: ParamType) -> Result<...> {
///         // Publisher creation
///     }
/// }
/// ```
///
/// ## Examples
///
/// ### Basic Usage (Both Modes)
/// ```rust,ignore
/// # use mqtt_typed_client_macros::mqtt_topic;
/// #[derive(Debug)]
/// #[mqtt_topic("sensors/{sensor_id}/temperature")]
/// struct TemperatureReading {
///     sensor_id: u32,
///     payload: f64,
/// }
/// ```
///
/// ### Subscriber Only
/// ```rust,ignore
/// # use mqtt_typed_client_macros::mqtt_topic;
/// # use std::sync::Arc;
/// # use mqtt_typed_client_core::topic::topic_match::TopicMatch;
/// #[derive(Debug)]
/// #[mqtt_topic("devices/{device_id}/status/#", subscriber)]
/// struct DeviceStatus {
///     device_id: String,
///     payload: Vec<u8>,
///     topic: Arc<TopicMatch>,  // Access to full topic match
/// }
/// ```
///
/// ### Publisher Only
/// ```rust,ignore
/// # use mqtt_typed_client_macros::mqtt_topic;
/// #[derive(Debug)]
/// #[mqtt_topic("commands/{service}/{action}", publisher)]
/// struct Command {
///     service: String,
///     action: String,
///     payload: String,
/// }
/// ```
///
/// ### Multiple Parameters
/// ```rust,ignore
/// # use mqtt_typed_client_macros::mqtt_topic;
/// #[derive(Debug)]
/// #[mqtt_topic("buildings/{building}/floors/{floor}/rooms/{room}/sensors/{sensor_id}")]
/// struct SensorReading {
///     building: String,
///     floor: u32,
///     room: String,
///     sensor_id: u32,
///     payload: Vec<u8>,
/// }
/// ```
///
/// ### No Payload
/// ```rust,ignore
/// # use mqtt_typed_client_macros::mqtt_topic;
/// #[derive(Debug)]
/// #[mqtt_topic("heartbeat/{service_name}")]
/// struct Heartbeat {
///     service_name: String,
///     // No payload field - will default to Vec<u8>
/// }
/// ```
///
/// ### Custom Serializers
///
/// Specify a custom serializer for specific message types when you need
/// different serialization formats within the same MQTT session:
///
/// ```rust,ignore
/// # use mqtt_typed_client_macros::mqtt_topic;
/// # use mqtt_typed_client::{JsonSerializer, MessagePackSerializer};
/// # use serde::{Serialize, Deserialize};
///
/// // Modern messages use default client serializer (e.g., Bincode)
/// #[mqtt_topic("v2/sensors/{id}/data")]
/// struct ModernSensor {
///     id: u32,
///     payload: SensorData,
/// }
///
/// // Legacy systems require JSON
/// #[mqtt_topic("legacy/devices/{id}/status", serializer = JsonSerializer)]
/// struct LegacyDevice {
///     id: String,
///     payload: DeviceStatus,
/// }
/// ```
///
/// **Use cases for custom serializers:**
/// - Integrating with legacy systems using different formats (JSON, XML)
/// - Optimizing specific message types (binary formats for high-frequency data)
/// - Interoperability with external services that expect specific formats
/// - Mixed protocols in IoT systems (some devices use JSON, others use MessagePack)
///
/// **Requirements:**
/// - The custom serializer must implement `MessageSerializer<PayloadType>`
/// - The serializer must be `Default + Clone + Send + Sync + 'static`
///
/// The typed client (`client.your_topic()...`) is generated for custom-serializer
/// topics too: the facade stays generic over the parent client's `F`, and the
/// generated methods return the concrete serializer `S` and swap to it via
/// `clone_with_serializer::<S>()`, exactly as the static methods do.
///
/// ## Error Handling
///
/// The macro performs compile-time validation and will produce helpful error
/// messages for common issues:
///
/// - Unknown fields that don't match topic parameters
/// - Invalid topic patterns (e.g., `#` not at the end)
/// - Incorrect type for `topic` field
/// - Non-struct types or structs without named fields
/// - Publisher mode with `#` wildcards (not supported)
///
/// ## Runtime Behavior
///
/// ### Subscriber
/// When messages are received:
/// 1. Topic is matched against the pattern
/// 2. Named parameters are extracted and parsed to their field types
/// 3. Payload is deserialized to the payload field type
/// 4. Struct is constructed with all extracted values
///
/// ### Publisher
/// When publishing messages:
/// 1. Topic parameters are provided as method arguments
/// 2. Topic string is constructed from the pattern
/// 3. Payload is serialized and published
///
/// If parameter parsing fails (e.g., non-numeric string for `u32` field),
/// a `MessageConversionError` is returned.
#[proc_macro_attribute]
pub fn mqtt_topic(args: TokenStream, input: TokenStream) -> TokenStream {
	let input_struct = parse_macro_input!(input as syn::DeriveInput);

	let macro_args = match parse_macro_args(args) {
		| Ok(args) => args,
		| Err(err) => return err.to_compile_error().into(),
	};

	match generate_mqtt_code(macro_args, &input_struct) {
		| Ok(tokens) => tokens.into(),
		| Err(err) => err.to_compile_error().into(),
	}
}

/// Main orchestration function that coordinates analysis and code generation
///
/// Ties together the analysis and code generation phases.
///
/// This function ties together the analysis and code generation phases:
/// 1. Parse and validate the topic pattern
/// 2. Analyze the struct against the pattern
/// 3. Generate the complete implementation
///
/// # Error Handling
///
/// All errors are converted to `syn::Error` with appropriate spans and
/// descriptive messages for the best possible compile-time diagnostics.
fn generate_mqtt_code(
	macro_args: MacroArgs,
	input_struct: &syn::DeriveInput,
) -> Result<proc_macro2::TokenStream, syn::Error> {
	// Analyze the struct against the pattern
	let context = analysis::StructAnalysisContext::analyze(
		input_struct,
		&macro_args.pattern,
	)?;

	// Generate the complete implementation
	let generator = codegen::CodeGenerator::new(context, macro_args);
	generator.generate_complete_implementation(input_struct)
}

/// One parsed argument after the leading pattern literal: either a bare mode
/// flag (`subscriber` / `publisher`) or a `key = <Type>` pair (`serializer =`,
/// `response =`). Both values are full [`syn::Type`]s, so `response = Result<T,
/// E>` and `serializer = Foo<Bar>` parse — the leading `Punctuated<Expr>`
/// grammar could not express either.
enum ArgItem {
	Flag(syn::Ident),
	// `Box` the type: it dwarfs the `Flag` variant (clippy large_enum_variant).
	KeyValue {
		key: syn::Ident,
		value: Box<syn::Type>,
	},
}

/// Raw, syntactically-parsed macro arguments: the pattern literal plus a
/// comma-separated list of flags / key-value pairs, in any order, trailing
/// comma allowed. Semantic validation happens in [`build_macro_args`].
struct RawMacroArgs {
	pattern: LitStr,
	items: Vec<ArgItem>,
}

impl syn::parse::Parse for RawMacroArgs {
	fn parse(input: syn::parse::ParseStream) -> syn::Result<Self> {
		let pattern: LitStr = input.parse().map_err(|_| {
			syn::Error::new(
				input.span(),
				"First argument must be a string literal containing the topic \
				 pattern",
			)
		})?;

		let mut items = Vec::new();
		while !input.is_empty() {
			input.parse::<syn::Token![,]>()?;
			// Tolerate a trailing comma.
			if input.is_empty() {
				break;
			}
			let key: syn::Ident = input.parse()?;
			if input.peek(syn::Token![=]) {
				input.parse::<syn::Token![=]>()?;
				// Full type: handles generics (`Foo<Bar>`) and `Result<T, E>`.
				let value: syn::Type = input.parse()?;
				items.push(ArgItem::KeyValue {
					key,
					value: Box::new(value),
				});
			} else {
				items.push(ArgItem::Flag(key));
			}
		}

		Ok(RawMacroArgs { pattern, items })
	}
}

/// Parse macro arguments: pattern string, optional mode flags, and optional
/// `serializer = Type`. Thin wrapper over [`parse_macro_args2`] that bridges the
/// `proc_macro` token stream to `proc_macro2` (the testable form).
fn parse_macro_args(args: TokenStream) -> Result<MacroArgs, syn::Error> {
	parse_macro_args2(args.into())
}

/// The parse + semantic-validation pipeline over a `proc_macro2` token stream,
/// so it is reachable from unit tests (the `proc_macro` entry point is not).
fn parse_macro_args2(
	args: proc_macro2::TokenStream,
) -> Result<MacroArgs, syn::Error> {
	if args.is_empty() {
		return Err(syn::Error::new(
			proc_macro2::Span::call_site(),
			"mqtt_topic macro requires at least a topic pattern string",
		));
	}
	build_macro_args(syn::parse2::<RawMacroArgs>(args)?)
}

/// Turn syntactically-parsed [`RawMacroArgs`] into validated [`MacroArgs`]:
/// resolve modes, reject unknown keys / bad combinations, and check the
/// publisher-vs-`#`-wildcard rule.
fn build_macro_args(raw: RawMacroArgs) -> Result<MacroArgs, syn::Error> {
	let RawMacroArgs { pattern, items } = raw;
	let topic_pattern = parse_topic_pattern(&pattern)?;

	let mut explicit_modes = Vec::new();
	let mut custom_serializer: Option<syn::Type> = None;
	let mut response: Option<syn::Type> = None;

	for item in items {
		match item {
			| ArgItem::Flag(ident) if ident == "subscriber" => {
				explicit_modes.push("subscriber");
			}
			| ArgItem::Flag(ident) if ident == "publisher" => {
				explicit_modes.push("publisher");
			}
			| ArgItem::Flag(ident) => {
				return Err(syn::Error::new_spanned(
					ident,
					"Invalid argument. Supported: 'subscriber', 'publisher', \
					 'serializer = Type', or 'response = Type'",
				));
			}
			| ArgItem::KeyValue { key, value } if key == "serializer" => {
				custom_serializer = Some(*value);
			}
			| ArgItem::KeyValue { key, value } if key == "response" => {
				response = Some(*value);
			}
			| ArgItem::KeyValue { key, .. } => {
				return Err(syn::Error::new_spanned(
					key,
					"Unknown attribute parameter. Supported: 'serializer', \
					 'response'",
				));
			}
		}
	}

	if explicit_modes.len() > 2 {
		return Err(syn::Error::new(
			proc_macro2::Span::call_site(),
			"Too many arguments. Only 'subscriber' and 'publisher' flags are \
			 allowed",
		));
	}

	// `response =` marks an RPC endpoint: the plain publish/subscribe surface is
	// suppressed by DEFAULT (a plain publish would omit response_topic /
	// correlation_data — a silent footgun), and the `subscriber` / `publisher`
	// flags flip to the opt-in that re-adds each plain side. Without `response =`
	// the default stays "generate both".
	let is_rpc = response.is_some();
	let (mut generate_subscriber, mut generate_publisher) =
		if is_rpc { (false, false) } else { (true, true) };
	if !explicit_modes.is_empty() {
		generate_subscriber = explicit_modes.contains(&"subscriber");
		generate_publisher = explicit_modes.contains(&"publisher");
	}

	// Validate configuration. Under `response =`, having no plain surface is the
	// normal case (the RPC surface is generated separately), so the "at least
	// one" rule only applies to non-RPC topics.
	if !(is_rpc || generate_subscriber || generate_publisher) {
		return Err(syn::Error::new(
			proc_macro2::Span::call_site(),
			"At least one of 'subscriber' or 'publisher' must be enabled",
		));
	}

	// An RPC request topic must be a concrete, publishable topic: `call` formats
	// it from the bound parameters exactly like a publisher, so `#` (a
	// variable-length path) cannot be resolved.
	if is_rpc && topic_pattern.contains_hash() {
		return Err(syn::Error::new_spanned(
			&pattern,
			"An RPC request topic (`response = ...`) cannot contain a '#' \
			 wildcard: `call` must format a concrete topic from the bound \
			 parameters, which '#' (a variable-length path) cannot express.",
		));
	}

	// Check for multi-level wildcards if publisher is requested
	if generate_publisher && topic_pattern.contains_hash() {
		#[rustfmt::skip]
		return Err(syn::Error::new_spanned(
			&pattern,
			format!(
				"Cannot generate publisher methods for patterns with '#' wildcards.\n\n\
				 Solutions:\n\
				   • Use subscriber-only mode: #[mqtt_topic(\"{}\", subscriber)]\n\
				   • Create separate structs for different purposes:\n\n\
				     #[mqtt_topic(\"{}\", subscriber)]\n\
				     struct EventReceived {{ /* fields */ }}\n\n\
				     #[mqtt_topic(\"events/{{category}}\", publisher)]\n\
				     struct EventToSend {{ /* fields */ }}\n\n\
				 Why: Publishers need concrete topic strings, but '#' represents \n\
				 variable-length paths that cannot be determined at compile time.",
				topic_pattern.topic_pattern(),
				topic_pattern.topic_pattern()
			),
		));
	}

	let macro_args = MacroArgs {
		pattern: topic_pattern,
		generate_subscriber,
		generate_publisher,
		generate_typed_client: true, // Enable by default
		generate_last_will: generate_publisher, // Enable if publisher is requested
		custom_serializer,
		response,
	};

	Ok(macro_args)
}

/// Parse and validate a topic pattern string
///
/// Converts string literal into validated TopicPatternPath with syntax validation.
///
/// Converts a string literal from the macro arguments into a validated
/// `TopicPatternPath`, checking for syntax errors and invalid wildcard usage.
///
/// # Arguments
/// * `topic_pattern_str` - String literal from macro arguments
///
/// # Returns
/// * `Ok(TopicPatternPath)` - Valid pattern ready for analysis
/// * `Err(syn::Error)` - Parse error with helpful message and correct span
///
/// # Validation
/// - Empty patterns are rejected
/// - `#` wildcards must be at the end
/// - Named parameters cannot be duplicated
/// - Wildcard syntax must be correct
fn parse_topic_pattern(
	topic_pattern_str: &LitStr,
) -> Result<TopicPatternPath, syn::Error> {
	TopicPatternPath::new_from_string(
		topic_pattern_str.value(),
		CacheStrategy::NoCache,
	)
	.map_err(|err| {
		syn::Error::new_spanned(
			topic_pattern_str,
			format!("Invalid topic pattern: {err}"),
		)
	})
}

/// Macro configuration arguments
#[derive(Debug)]
struct MacroArgs {
	pattern: TopicPatternPath,
	generate_subscriber: bool,
	generate_publisher: bool,
	generate_typed_client: bool,
	generate_last_will: bool,
	custom_serializer: Option<syn::Type>,
	/// Present when the topic is an RPC endpoint (`response = Type`); carries the
	/// declared reply type.
	response: Option<syn::Type>,
}

#[cfg(test)]
mod parser_tests {
	use quote::quote;

	use super::*;

	#[test]
	fn bare_pattern_defaults_to_both_modes() {
		let args = parse_macro_args2(quote!("a/{id}")).expect("parses");
		assert!(args.generate_subscriber && args.generate_publisher);
		assert!(args.custom_serializer.is_none());
	}

	#[test]
	fn single_flag_restricts_mode() {
		let args = parse_macro_args2(quote!("a/{id}", subscriber)).unwrap();
		assert!(args.generate_subscriber && !args.generate_publisher);
	}

	#[test]
	fn serializer_accepts_a_simple_path() {
		let args =
			parse_macro_args2(quote!("a/b", serializer = JsonSerializer))
				.unwrap();
		assert!(args.custom_serializer.is_some());
	}

	#[test]
	fn serializer_now_accepts_a_generic_type() {
		// The old `Punctuated<Expr>` grammar rejected this ("must be a simple
		// path"); the custom parser accepts a full `syn::Type`.
		let args =
			parse_macro_args2(quote!("a/b", serializer = Custom<Foo>)).unwrap();
		assert!(args.custom_serializer.is_some());
	}

	#[test]
	fn trailing_comma_is_tolerated() {
		parse_macro_args2(quote!("a/b", subscriber,))
			.expect("trailing comma ok");
	}

	#[test]
	fn flags_and_kv_compose_in_any_order() {
		let args = parse_macro_args2(quote!(
			"a/b",
			serializer = JsonSerializer,
			publisher
		))
		.unwrap();
		assert!(!args.generate_subscriber && args.generate_publisher);
		assert!(args.custom_serializer.is_some());
	}

	#[test]
	fn unknown_key_and_flag_are_rejected() {
		assert!(parse_macro_args2(quote!("a/b", bogus = Foo)).is_err());
		assert!(parse_macro_args2(quote!("a/b", frobnicate)).is_err());
	}

	#[test]
	fn non_string_first_arg_is_rejected() {
		assert!(parse_macro_args2(quote!(subscriber)).is_err());
	}

	#[test]
	fn response_marks_rpc_and_suppresses_plain_surface() {
		let args = parse_macro_args2(quote!("dev/{id}/rpc", response = Reply))
			.unwrap();
		assert!(args.response.is_some());
		// Plain publish/subscribe default off for an RPC topic.
		assert!(!args.generate_subscriber && !args.generate_publisher);
		assert!(!args.generate_last_will);
	}

	#[test]
	fn response_flag_reenables_one_plain_side() {
		let args = parse_macro_args2(quote!(
			"dev/{id}/rpc",
			response = Reply,
			publisher
		))
		.unwrap();
		assert!(args.response.is_some());
		assert!(args.generate_publisher && !args.generate_subscriber);
	}

	#[test]
	fn response_accepts_a_result_type_semantically() {
		let args =
			parse_macro_args2(quote!("dev/rpc", response = Result<Ok, Err>))
				.unwrap();
		assert!(args.response.is_some());
	}

	#[test]
	fn rpc_topic_rejects_hash_wildcard() {
		// `call` must format a concrete topic, which `#` cannot express.
		assert!(parse_macro_args2(quote!("dev/#", response = Reply)).is_err());
	}

	#[test]
	fn grammar_parses_response_with_a_result_type() {
		// `response = Result<T, E>` does not parse as an expression (the `<` is a
		// comparison); it parses only as a `syn::Type`. This is the grammar
		// upgrade RPC needs; semantic handling of `response =` lands with codegen.
		let raw: RawMacroArgs =
			syn::parse2(quote!("a/b", response = Result<Reply, Err>))
				.expect("grammar accepts response = Result<..>");
		assert!(matches!(
			raw.items.as_slice(),
			[ArgItem::KeyValue { key, .. }] if key == "response"
		));
	}
}

#[cfg(test)]
mod test_helpers {
	use super::*;

	pub fn create_test_macro_args() -> MacroArgs {
		let topic_pattern = TopicPatternPath::new_from_string(
			"sensors/{sensor_id}/temp".to_string(),
			CacheStrategy::NoCache,
		)
		.unwrap();

		MacroArgs {
			pattern: topic_pattern,
			generate_subscriber: true,
			generate_publisher: true,
			generate_typed_client: true,
			generate_last_will: true,
			custom_serializer: None,
			response: None,
		}
	}
}
