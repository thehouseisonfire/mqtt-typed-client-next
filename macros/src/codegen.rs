//! Code generation logic
//!
//! This module handles the generation of Rust code based on the analyzed struct
//! and topic pattern information. It generates trait implementations and helper
//! methods for MQTT topic subscribers.

use quote::{format_ident, quote};

use crate::{
	MacroArgs,
	analysis::{StructAnalysisContext, TopicParam},
};

/// Handles all code generation for MQTT topic subscribers
///
/// Takes validated analysis context and generates the necessary Rust code
/// including trait implementations and helper methods.
pub struct CodeGenerator {
	pub context: StructAnalysisContext,
	macro_args: MacroArgs,
}

impl CodeGenerator {
	/// Create a new code generator with the given analysis context
	pub fn new(context: StructAnalysisContext, macro_args: MacroArgs) -> Self {
		Self {
			context,
			macro_args,
		}
	}

	/// Check if subscriber code should be generated
	pub fn should_generate_subscriber(&self) -> bool {
		self.macro_args.generate_subscriber
	}

	/// Check if publisher code should be generated
	pub fn should_generate_publisher(&self) -> bool {
		self.macro_args.generate_publisher
	}

	/// Check if typed client code should be generated
	pub fn should_generate_typed_client(&self) -> bool {
		self.macro_args.generate_typed_client
	}

	/// The custom serializer type when the user wrote `serializer = ...`, else
	/// `None`. `None` keeps the facade generic over the parent client's `F`;
	/// `Some(S)` makes the generated methods return the concrete `S` and swap to
	/// it via `clone_with_serializer::<S>()`, exactly as the static methods do.
	pub fn custom_serializer(&self) -> Option<&syn::Type> {
		self.macro_args.custom_serializer.as_ref()
	}

	/// Check if last will code should be generated
	pub fn should_generate_last_will(&self) -> bool {
		self.macro_args.generate_last_will
	}

	/// The declared reply type when the topic is an RPC endpoint
	/// (`response = Type`), else `None`.
	pub fn response_type(&self) -> Option<&syn::Type> {
		self.macro_args.response.as_ref()
	}

	/// Whether this topic is an RPC endpoint (`response = Type` was given).
	pub fn is_rpc(&self) -> bool {
		self.macro_args.response.is_some()
	}

	/// Generate complete implementation including original struct, traits, and helper methods
	///
	/// # Arguments
	/// * `input_struct` - The original struct definition to preserve
	/// * `topic_pattern` - The topic pattern for generating constants and methods
	///
	/// # Returns
	/// Complete token stream ready for macro expansion
	pub fn generate_complete_implementation(
		&self,
		input_struct: &syn::DeriveInput,
	) -> Result<proc_macro2::TokenStream, syn::Error> {
		let struct_name = &input_struct.ident;
		let names =
			crate::naming::TypedClientNames::from_struct_name(struct_name);
		let module_name = format_ident!("{}", names.method_name);

		// Each function handles its own generation logic and flags
		let from_mqtt_impl = self.generate_from_mqtt_impl(struct_name)?;
		let subscriber_methods = self.generate_subscriber_methods();
		let subscription_for_bind_extension =
			self.generate_subscription_for_bind_extension(struct_name);

		let publisher_methods = self.generate_publisher_methods()?;
		let last_will_methods = self.generate_last_will_methods();
		let rpc_methods = self.generate_rpc_methods();

		let typed_client_extension =
			self.generate_typed_client_extension(struct_name);

		let constants = self.generate_constants();
		let builder_methods = self.generate_builder_methods();

		Ok(quote! {
			#input_struct
			pub mod #module_name {
				use super::*;
				#from_mqtt_impl
				#typed_client_extension
				#subscription_for_bind_extension

				impl #struct_name {
					#constants
					#builder_methods
					#subscriber_methods
					#publisher_methods
					#last_will_methods
					#rpc_methods
				}
			}
			pub use #module_name::*;
		})
	}

	/// Generate the `FromMqttMessage` trait implementation
	///
	/// Creates an implementation that can convert from MQTT topic and payload
	/// into the user's struct, extracting topic parameters and handling
	/// payload deserialization.
	fn generate_from_mqtt_impl(
		&self,
		struct_name: &syn::Ident,
	) -> Result<proc_macro2::TokenStream, syn::Error> {
		// The RPC responder decodes requests via `FromMqttMessage`, so generate it
		// for an RPC topic even when the plain subscriber surface is suppressed.
		if !(self.should_generate_subscriber() || self.is_rpc()) {
			return Ok(quote! {});
		}

		let param_extractions = self.generate_subscriber_param_extractions();
		let field_assignments = self.generate_subscriber_field_assignments();
		let payload_type = self.get_payload_type_token();
		// Bind `meta` only when the struct declares a `meta` field; otherwise
		// take it as `_meta` to avoid an unused-variable warning.
		let meta_param = if self.context.has_meta_field {
			quote! { meta }
		} else {
			quote! { _meta }
		};

		Ok(quote! {
			impl<DE> ::mqtt_typed_client_core::FromMqttMessage<#payload_type, DE> for #struct_name {
				fn from_mqtt_message(
					topic: ::std::sync::Arc<::mqtt_typed_client_core::topic::topic_match::TopicMatch>,
					#meta_param: ::std::sync::Arc<::mqtt_typed_client_core::MessageMeta>,
					payload: #payload_type,
				) -> ::std::result::Result<Self, ::mqtt_typed_client_core::MessageConversionError<DE>> {
					#(#param_extractions)*

					Ok(Self {
						#(#field_assignments)*
					})
				}
			}
		})
	}

	/// Generate default pattern and subscription builder methods
	fn generate_builder_methods(&self) -> proc_macro2::TokenStream {
		// `default_pattern()` is identical regardless of serializer; only the
		// `subscription` builder differs: a concrete serializer type with extra
		// bounds vs the parent client's generic `F`.
		let (serializer_ty, client_expr, extra_bounds) =
			if let Some(s) = &self.macro_args.custom_serializer {
				(
					quote! { #s },
					quote! { client.clone_with_serializer::<#s>() },
					quote! { , #s: Default + Clone + Send + Sync + 'static },
				)
			} else {
				(quote! { F }, quote! { client.clone() }, quote! {})
			};

		quote! {
			/// Get default topic pattern for this message type
			pub fn default_pattern() -> &'static ::mqtt_typed_client_core::TopicPatternPath {
				use std::sync::OnceLock;
				static PATTERN: OnceLock<::mqtt_typed_client_core::TopicPatternPath> = OnceLock::new();
				PATTERN.get_or_init(|| {
					::mqtt_typed_client_core::TopicPatternPath::new_from_string(
						Self::TOPIC_PATTERN,
						::mqtt_typed_client_core::CacheStrategy::NoCache
					).expect("Built-in pattern must be valid")
				})
			}

			/// Create subscription builder
			pub fn subscription<F>(
				client: &::mqtt_typed_client_core::MqttClient<F>,
			) -> ::mqtt_typed_client_core::SubscriptionBuilder<Self, #serializer_ty>
			where
				F: Clone #extra_bounds
			{
				::mqtt_typed_client_core::SubscriptionBuilder::new(
					#client_expr,
					Self::default_pattern().clone()
				)
			}
		}
	}

	/// Generate topic pattern constants
	fn generate_constants(&self) -> proc_macro2::TokenStream {
		let topic_pattern = &self.macro_args.pattern;
		let topic_pattern_literal = topic_pattern.topic_pattern().to_string();
		let mqtt_pattern_literal = topic_pattern.mqtt_pattern().to_string();
		quote! {
				pub const TOPIC_PATTERN: &'static str = #topic_pattern_literal;
				pub const MQTT_PATTERN: &'static str = #mqtt_pattern_literal;
		}
	}
	/// Generate subscriber methods
	fn generate_subscriber_methods(&self) -> proc_macro2::TokenStream {
		if !self.should_generate_subscriber() {
			return quote! {};
		}
		let payload_type = self.get_payload_type_token();

		// Only the serializer type and its bounds differ: a concrete serializer
		// (bounded with `'static`, with `F: Clone`) vs bounding the generic `F`
		// directly. The method body is identical.
		let (serializer_ty, where_clause) =
			if let Some(s) = &self.macro_args.custom_serializer {
				(
					quote! { #s },
					quote! {
						where
							F: Clone,
							#s: ::std::default::Default
								+ ::std::clone::Clone
								+ ::std::marker::Send
								+ ::std::marker::Sync
								+ 'static
								+ ::mqtt_typed_client_core::MessageSerializer<#payload_type>,
					},
				)
			} else {
				(
					quote! { F },
					quote! {
						where
							F: ::std::default::Default
								+ ::std::clone::Clone
								+ ::std::marker::Send
								+ ::std::marker::Sync
								+ ::mqtt_typed_client_core::MessageSerializer<#payload_type>,
					},
				)
			};

		quote! {
			/// Subscribe using the topic's default configuration
			pub async fn subscribe<F>(
				client: &::mqtt_typed_client_core::MqttClient<F>,
			) -> ::std::result::Result<
				::mqtt_typed_client_core::MqttTopicSubscriber<Self, #payload_type, #serializer_ty>,
				::mqtt_typed_client_core::MqttClientError,
			>
			#where_clause
			{
				Self::subscription(client).subscribe().await
			}
		}
	}

	/// Generate publisher methods
	fn generate_publisher_methods(
		&self,
	) -> Result<proc_macro2::TokenStream, syn::Error> {
		if !self.should_generate_publisher() {
			return Ok(quote! {});
		}

		let payload_type = self.get_payload_type_token();
		let method_params = self.get_publisher_method_params();
		let (format_string, format_args) = self.get_topic_format_and_args();

		// The three publisher methods differ only in: the serializer type token
		// (`F` vs a concrete type), how the serializer-aware client is obtained
		// (bare `client` vs `client.clone_with_serializer::<S>()`), and the
		// where-clause bounds. The method bodies are otherwise identical.
		let (serializer_ty, client_expr, where_clause) = if let Some(s) =
			&self.macro_args.custom_serializer
		{
			(
				quote! { #s },
				quote! { client.clone_with_serializer::<#s>() },
				quote! {
					where
						F: Clone,
						#s: Default + Clone + Send + Sync + 'static + ::mqtt_typed_client_core::MessageSerializer<#payload_type>,
				},
			)
		} else {
			(
				quote! { F },
				quote! { client },
				quote! {
					where
						F: ::mqtt_typed_client_core::MessageSerializer<#payload_type>,
				},
			)
		};

		// Suppress clippy::ptr_arg for generated methods that may take &Vec<T> or &String
		// parameters. These warnings are not actionable in macro-generated code since
		// the parameter types are derived from user struct fields.
		Ok(quote! {
			/// Publish message to default topic
			#[allow(clippy::ptr_arg)]
			pub async fn publish<F>(
				client: &::mqtt_typed_client_core::MqttClient<F>,
				#(#method_params,)*
				data: &#payload_type,
			) -> ::std::result::Result<
				::mqtt_typed_client_core::PublishReceipt,
				::mqtt_typed_client_core::MqttClientError,
			>
			#where_clause
			{
				Self::get_publisher(client #(, #format_args)*)?.publish(data).await
			}

			/// Publish message to default topic with per-publish options
			#[allow(clippy::ptr_arg)]
			pub async fn publish_with<F>(
				client: &::mqtt_typed_client_core::MqttClient<F>,
				#(#method_params,)*
				data: &#payload_type,
				options: ::mqtt_typed_client_core::PublishOptions,
			) -> ::std::result::Result<
				::mqtt_typed_client_core::PublishReceipt,
				::mqtt_typed_client_core::MqttClientError,
			>
			#where_clause
			{
				Self::get_publisher(client #(, #format_args)*)?
					.publish_with(data, options)
					.await
			}

			/// Get publisher for default topic
			pub fn get_publisher<F>(
				client: &::mqtt_typed_client_core::MqttClient<F>,
				#(#method_params,)*
			) -> ::std::result::Result<
				::mqtt_typed_client_core::MqttPublisher<#payload_type, #serializer_ty>,
				::mqtt_typed_client_core::TopicError,
			>
			#where_clause
			{
				let topic = format!(#format_string #(, #format_args)*);
				#client_expr.get_publisher::<#payload_type>(&topic)
			}

			pub fn get_publisher_to<F>(
				client: &::mqtt_typed_client_core::MqttClient<F>,
				custom_pattern: impl TryInto <
					::mqtt_typed_client_core::TopicPatternPath,
					Error = ::mqtt_typed_client_core::TopicPatternError,
				>,
				#(#method_params,)*
			) -> ::std::result::Result<
				::mqtt_typed_client_core::MqttPublisher<#payload_type, #serializer_ty>,
				::mqtt_typed_client_core::TopicError,
			>
			#where_clause
			{
				let custom_pattern = custom_pattern.try_into()?;
				let default_pattern = Self::default_pattern();

				let validated_pattern = default_pattern
					.check_pattern_compatibility(custom_pattern)?;

				let topic =
					validated_pattern.format_topic(&[#(&#format_args as &dyn ::std::fmt::Display),*])?;

				#client_expr.get_publisher::<#payload_type>(&topic)
			}
		})
	}

	/// Generate last will methods
	pub fn generate_last_will_methods(&self) -> proc_macro2::TokenStream {
		if !self.should_generate_last_will() {
			return quote! {};
		}

		let payload_type = self.get_payload_type_token();
		let method_params = self.get_publisher_method_params();
		let (format_string, format_args) = self.get_topic_format_and_args();

		quote! {
			/// Create Last Will message for default topic pattern
			pub fn last_will(
				#(#method_params,)*
				payload: #payload_type,
			) -> ::mqtt_typed_client_core::TypedLastWill<#payload_type> {
				let topic = format!(#format_string #(, #format_args)*);
				::mqtt_typed_client_core::TypedLastWill::new(topic, payload)
			}

			/// Create Last Will message for custom topic pattern
			pub fn last_will_to(
				custom_pattern: impl TryInto <
					::mqtt_typed_client_core::TopicPatternPath,
					Error = ::mqtt_typed_client_core::TopicPatternError,
				>,
				#(#method_params,)*
				payload: #payload_type,
			) -> ::std::result::Result <
				::mqtt_typed_client_core::TypedLastWill<#payload_type>,
				::mqtt_typed_client_core::TopicError,
			> {
				let custom_pattern = custom_pattern.try_into()?;
				let default_pattern = Self::default_pattern();

				let validated_pattern = default_pattern
					.check_pattern_compatibility(custom_pattern)?;

				let topic = validated_pattern
					.format_topic(&[#(&#format_args as &dyn ::std::fmt::Display),*])?;

				Ok(::mqtt_typed_client_core::TypedLastWill::new(topic, payload))
			}
		}
	}

	/// Generate the RPC surface (`call` / `call_with` / `responder`) for a topic
	/// declared with `response = Type`. Empty for non-RPC topics.
	///
	/// The body inlines publisher acquisition via the core
	/// `MqttClient::get_publisher` rather than `Self::get_publisher`, so RPC does
	/// not depend on the plain publisher surface (which `response =` suppresses).
	/// The reply is decoded with the TOPIC's serializer: the concrete `S` for
	/// `serializer = S` topics (`S::default()`), the caller's `F` otherwise.
	pub fn generate_rpc_methods(&self) -> proc_macro2::TokenStream {
		let Some(response_ty) = self.response_type() else {
			return quote! {};
		};
		let payload_type = self.get_payload_type_token();
		let method_params = self.get_publisher_method_params();
		let (format_string, format_args) = self.get_topic_format_and_args();

		// The serializer that (de)serializes this topic: concrete `S` for
		// `serializer = S`, the caller's `F` otherwise. `publisher_client_expr`
		// yields a client whose serializer is that one (mirroring the static
		// publisher path); `decode_serializer_expr` is a `&Serializer` used to
		// decode the reply; `responder_client_expr` swaps the responder's client.
		let (
			serializer_ty,
			publisher_client_expr,
			decode_serializer_expr,
			responder_client_expr,
			where_clause,
		) = if let Some(s) = &self.macro_args.custom_serializer {
			(
				quote! { #s },
				quote! { rpc.client().clone_with_serializer::<#s>() },
				quote! { &<#s as ::std::default::Default>::default() },
				quote! { client.clone_with_serializer::<#s>() },
				quote! {
					where
						F: ::std::clone::Clone,
						#s: ::std::default::Default
							+ ::std::clone::Clone
							+ ::std::marker::Send
							+ ::std::marker::Sync
							+ 'static
							+ ::mqtt_typed_client_core::MessageSerializer<#payload_type>
							+ ::mqtt_typed_client_core::MessageSerializer<#response_ty>,
				},
			)
		} else {
			(
				quote! { F },
				quote! { rpc.client() },
				quote! { rpc.serializer() },
				quote! { client.clone() },
				quote! {
					where
						F: ::std::default::Default
							+ ::std::clone::Clone
							+ ::std::marker::Send
							+ ::std::marker::Sync
							+ 'static
							+ ::mqtt_typed_client_core::MessageSerializer<#payload_type>
							+ ::mqtt_typed_client_core::MessageSerializer<#response_ty>,
				},
			)
		};

		let decode_err = quote! {
			<#serializer_ty as ::mqtt_typed_client_core::MessageSerializer<#response_ty>>::DeserializeError
		};

		// The serve* methods add handler/future + receive/spawn bounds on top of
		// the shared RPC where-clause (which ends in a trailing comma, so this
		// splices into a single `where`). Static layer → message type is `Self`.
		let serve_extra = serve_extra_bounds(
			quote! { Self },
			&payload_type,
			response_ty,
			&serializer_ty,
		);
		let serve_where = quote! { #where_clause #serve_extra };
		let share_group_param = quote! {
			group: impl ::std::convert::TryInto<
				::mqtt_typed_client_core::ShareGroup,
				Error: ::std::convert::Into<::mqtt_typed_client_core::MqttClientError>,
			>
		};

		quote! {
			/// RPC: publish the request and await the typed reply.
			#[allow(clippy::ptr_arg)]
			pub async fn call<F>(
				rpc: &::mqtt_typed_client_core::MqttRpcCaller<F>,
				#(#method_params,)*
				data: &#payload_type,
			) -> ::std::result::Result<
				#response_ty,
				::mqtt_typed_client_core::RequestError<#decode_err>,
			>
			#where_clause
			{
				Self::call_with(
					rpc #(, #format_args)*, data,
					::mqtt_typed_client_core::CallOptions::default(),
				).await
			}

			/// RPC: publish the request with per-call options and await the reply.
			#[allow(clippy::ptr_arg)]
			pub async fn call_with<F>(
				rpc: &::mqtt_typed_client_core::MqttRpcCaller<F>,
				#(#method_params,)*
				data: &#payload_type,
				options: ::mqtt_typed_client_core::CallOptions,
			) -> ::std::result::Result<
				#response_ty,
				::mqtt_typed_client_core::RequestError<#decode_err>,
			>
			#where_clause
			{
				let __timeout = options.timeout_or(rpc.default_timeout());
				let __pending = rpc.register();
				let __publish_options = options
					.into_publish_options()
					.response_topic(rpc.response_topic())
					.correlation_data(__pending.token_bytes().to_vec())
					.build();
				let __topic = format!(#format_string #(, #format_args)*);
				let _ = #publisher_client_expr
					.get_publisher::<#payload_type>(&__topic)
					.map_err(|e| ::mqtt_typed_client_core::RequestError::Client(e.into()))?
					.publish_with(data, __publish_options)
					.await
					.map_err(::mqtt_typed_client_core::RequestError::Client)?;
				let __payload = __pending
					.await_reply(__timeout)
					.await
					.map_err(::mqtt_typed_client_core::RequestError::widen)?;
				let __payload_bytes: &[u8] = &__payload;
				<#serializer_ty as ::mqtt_typed_client_core::MessageSerializer<#response_ty>>::deserialize(
					#decode_serializer_expr,
					__payload_bytes,
				)
				.map_err(::mqtt_typed_client_core::RequestError::Decode)
			}

			/// RPC: subscribe to the request topic and yield reply-capable
			/// requests. Each request's `respond` publishes the reply to the
			/// requester's response topic, echoing its correlation token.
			pub async fn responder<F>(
				client: &::mqtt_typed_client_core::MqttClient<F>,
			) -> ::std::result::Result<
				::mqtt_typed_client_core::MqttRpcResponder<Self, #payload_type, #response_ty, #serializer_ty>,
				::mqtt_typed_client_core::MqttClientError,
			>
			#where_clause
			{
				::mqtt_typed_client_core::MqttRpcResponder::new(
					#responder_client_expr,
					Self::MQTT_PATTERN,
				).await
			}

			/// RPC: build a responder that joins a shared-subscription group, so
			/// the broker load-balances requests across every member (see
			/// `serve_shared`). Scale across separate connections/processes.
			pub async fn responder_shared<F>(
				client: &::mqtt_typed_client_core::MqttClient<F>,
				#share_group_param,
			) -> ::std::result::Result<
				::mqtt_typed_client_core::MqttRpcResponder<Self, #payload_type, #response_ty, #serializer_ty>,
				::mqtt_typed_client_core::MqttClientError,
			>
			#where_clause
			{
				::mqtt_typed_client_core::MqttRpcResponder::new_shared(
					#responder_client_expr,
					Self::MQTT_PATTERN,
					group,
				).await
			}

			/// RPC: run this endpoint as a service — loop over requests, call
			/// `handler` on each, and publish its reply automatically. Runs until
			/// the connection closes. See `serve_with` to tune concurrency.
			pub async fn serve<F, __H, __Fut>(
				client: &::mqtt_typed_client_core::MqttClient<F>,
				handler: __H,
			) -> ::std::result::Result<(), ::mqtt_typed_client_core::MqttClientError>
			#serve_where
			{
				Self::responder(client).await?.serve(handler).await
			}

			/// RPC: like `serve`, joining a shared-subscription group so the broker
			/// load-balances requests across every member. Run N processes to scale
			/// a typed RPC service horizontally.
			pub async fn serve_shared<F, __H, __Fut>(
				client: &::mqtt_typed_client_core::MqttClient<F>,
				#share_group_param,
				handler: __H,
			) -> ::std::result::Result<(), ::mqtt_typed_client_core::MqttClientError>
			#serve_where
			{
				Self::responder_shared(client, group).await?.serve(handler).await
			}

			/// RPC: `serve` with explicit `ServeOptions` (concurrency limit, reply
			/// publish options).
			pub async fn serve_with<F, __H, __Fut>(
				client: &::mqtt_typed_client_core::MqttClient<F>,
				handler: __H,
				options: ::mqtt_typed_client_core::ServeOptions,
			) -> ::std::result::Result<(), ::mqtt_typed_client_core::MqttClientError>
			#serve_where
			{
				Self::responder(client).await?.serve_with(handler, options).await
			}

			/// RPC: `serve_shared` with explicit `ServeOptions`.
			pub async fn serve_shared_with<F, __H, __Fut>(
				client: &::mqtt_typed_client_core::MqttClient<F>,
				#share_group_param,
				handler: __H,
				options: ::mqtt_typed_client_core::ServeOptions,
			) -> ::std::result::Result<(), ::mqtt_typed_client_core::MqttClientError>
			#serve_where
			{
				Self::responder_shared(client, group)
					.await?
					.serve_with(handler, options)
					.await
			}
		}
	}

	/// Generate typed client extension
	pub fn generate_typed_client_extension(
		&self,
		struct_name: &syn::Ident,
	) -> proc_macro2::TokenStream {
		if !self.should_generate_typed_client() {
			return quote! {};
		}

		let generator = crate::codegen_typed_client::TypedClientGenerator::new(
			self,
			struct_name,
		);
		generator.generate_complete_typed_client()
	}

	/// Generate subscription filter extension
	pub fn generate_subscription_for_bind_extension(
		&self,
		struct_name: &syn::Ident,
	) -> proc_macro2::TokenStream {
		if !self.should_generate_subscriber() {
			return quote! {};
		}
		let trait_name = format_ident!("{}SubscriptionBuilderExt", struct_name);
		let (for_defs, for_methods): (Vec<_>, Vec<_>) =
			self.generate_for_methods().into_iter().unzip();

		quote! {
			/// Extension trait for binding subscription to builder parameters
			pub trait #trait_name<F> {
				#(#for_defs)*
			}

			impl<F: Clone> #trait_name<F> for ::mqtt_typed_client_core::SubscriptionBuilder<#struct_name, F> {
				#(#for_methods)*
			}
		}
	}

	/// Generate filter methods with full implementations
	fn generate_for_methods(
		&self,
	) -> Vec<(proc_macro2::TokenStream, proc_macro2::TokenStream)> {
		self.context
			.topic_params
			.iter()
			.map(|param| self.generate_single_for_method(param))
			.collect()
	}

	/// Generate complete filter method with body
	fn generate_single_for_method(
		&self,
		param: &TopicParam,
	) -> (proc_macro2::TokenStream, proc_macro2::TokenStream) {
		let method_name =
			format_ident!("for_{}", param.get_publisher_param_name());
		let param_type = param.get_publisher_param_type();
		let param_key = param.get_publisher_param_name();

		let declaration = quote! {
			fn #method_name(self, value: #param_type) -> Self;
		};
		let body = quote! {
			fn #method_name(self, value: #param_type) -> Self
			{
				self.bind_parameter(#param_key, value.to_string()).unwrap()
			}
		};
		(declaration, body)
	}

	/// Generate code to extract topic parameters from the matched topic
	///
	/// For each topic parameter in the struct, generates a call to
	/// `extract_topic_parameter` with the correct wildcard index.
	///
	/// # Example output
	/// ```rust,ignore
	/// let sensor_id = ::mqtt_typed_client_core::extract_topic_parameter(
	///     &topic,
	///     0,
	///     "sensor_id"
	/// )?;
	/// let room = ::mqtt_typed_client_core::extract_topic_parameter(
	///     &topic,
	///     1,
	///     "room"
	/// )?;
	/// ```
	fn generate_subscriber_param_extractions(
		&self,
	) -> Vec<proc_macro2::TokenStream> {
		self.context
			.topic_params
			.iter()
			.filter(|param| param.is_struct_field())
			.map(|param| self.generate_single_param_extraction(param))
			.collect()
	}

	/// Generate code to extract a single topic parameter
	fn generate_single_param_extraction(
		&self,
		param: &TopicParam,
	) -> proc_macro2::TokenStream {
		let param_ident = format_ident!("{}", param.name.as_ref().unwrap());
		let param_index = param.wildcard_index;
		let param_name = &param.name;

		quote! {
			let #param_ident = ::mqtt_typed_client_core::extract_topic_parameter(
				&topic,
				#param_index,
				#param_name
			)?;
		}
	}

	/// Generate field assignments for the struct constructor
	///
	/// Creates assignments for all fields: topic parameters, payload, and topic.
	/// The order matches the order fields appear in the struct.
	///
	/// # Example output
	/// ```rust,ignore
	/// Ok(Self {
	///     sensor_id,
	///     room,
	///     payload,
	///     topic,
	/// })
	/// ```
	fn generate_subscriber_field_assignments(
		&self,
	) -> Vec<proc_macro2::TokenStream> {
		let mut assignments = Vec::new();

		// Add topic parameter fields
		self.context
			.topic_params
			.iter()
			.filter(|param| param.is_struct_field())
			.for_each(|param| {
				let param_ident =
					format_ident!("{}", param.name.as_ref().unwrap());
				assignments.push(quote! { #param_ident, });
			});

		// Add payload field if present
		if self.context.payload_type.is_some() {
			assignments.push(quote! { payload, });
		}

		// Add topic field if present. Arc-adaptive: a bare `TopicMatch` field is
		// filled via `Arc::unwrap_or_clone` (free when this subscriber is alone,
		// a deep clone otherwise); an `Arc<TopicMatch>` field moves the shared
		// Arc in as-is.
		if self.context.has_topic_field {
			if self.context.topic_field_owned {
				assignments.push(quote! {
					topic: ::std::sync::Arc::unwrap_or_clone(topic),
				});
			} else {
				assignments.push(quote! { topic, });
			}
		}

		// Add meta field if present (same Arc-adaptive rule as `topic`).
		if self.context.has_meta_field {
			if self.context.meta_field_owned {
				assignments.push(quote! {
					meta: ::std::sync::Arc::unwrap_or_clone(meta),
				});
			} else {
				assignments.push(quote! { meta, });
			}
		}

		assignments
	}

	/// Get parameters for publisher methods
	pub fn get_publisher_method_params(&self) -> Vec<proc_macro2::TokenStream> {
		self.context
			.topic_params
			.iter()
			.map(|param| {
				let param_name = param.get_publisher_param_name();
				let param_type = param.get_publisher_param_type();
				let param_ident = format_ident!("{}", param_name);
				quote! { #param_ident: #param_type }
			})
			.collect()
	}

	/// Get format arguments for topic string construction
	pub fn get_topic_format_and_args(
		&self,
	) -> (String, Vec<proc_macro2::TokenStream>) {
		let mut format_parts = Vec::new();
		let mut param_args = Vec::new();
		let mut param_index = 0;

		for item in self.macro_args.pattern.iter() {
			if item.is_wildcard() {
				format_parts.push("{}");
				if let Some(param) = self.context.topic_params.get(param_index)
				{
					let param_name = param.get_publisher_param_name();
					let param_ident = format_ident!("{}", param_name);
					param_args.push(quote! { #param_ident });
					param_index += 1;
				}
			} else {
				format_parts.push(item.as_str());
			}
		}

		let format_string = format_parts.join("/");
		(format_string, param_args)
	}

	/// Get the payload type token, defaulting to `Vec<u8>` if no payload field
	///
	/// This handles the case where a struct doesn't have a payload field
	/// but still needs to work with the trait system.
	pub fn get_payload_type_token(&self) -> proc_macro2::TokenStream {
		self.context
			.payload_type
			.as_ref()
			.map(|ty| quote! { #ty })
			.unwrap_or_else(|| quote! { Vec<u8> })
	}
}

/// The extra `where`-predicates a generated `serve*` method carries on top of the
/// shared RPC where-clause: the handler/future bounds plus the receive/spawn
/// bounds. Built once and reused by both the static (`generate_rpc_methods`,
/// `message_ty = Self`) and facade (`rpc_tokens`, `message_ty = the topic
/// struct`) layers, so the two never drift.
///
/// The `FromMqttMessage` error param MUST name
/// `<#serializer_ty as MessageSerializer<#payload_type>>::DeserializeError`, not
/// `F::DeserializeError`: for a `serializer = S` topic the responder's serializer
/// is the concrete `S`, and the bare form would be E0221-ambiguous under two
/// `MessageSerializer` bounds. These predicates are appended after the shared
/// where-clause (which ends in a trailing comma), keeping a single `where`.
pub(crate) fn serve_extra_bounds(
	message_ty: impl quote::ToTokens,
	payload_type: impl quote::ToTokens,
	response_ty: impl quote::ToTokens,
	serializer_ty: impl quote::ToTokens,
) -> proc_macro2::TokenStream {
	quote! {
		#message_ty: ::mqtt_typed_client_core::FromMqttMessage<
				#payload_type,
				<#serializer_ty as ::mqtt_typed_client_core::MessageSerializer<#payload_type>>::DeserializeError,
			> + ::std::marker::Send + 'static,
		#response_ty: ::std::marker::Send + ::std::marker::Sync + 'static,
		#payload_type: ::std::marker::Send + ::std::marker::Sync + 'static,
		__H: ::std::ops::Fn(#message_ty) -> __Fut
			+ ::std::marker::Send + ::std::marker::Sync + 'static,
		__Fut: ::std::future::Future<Output = #response_ty>
			+ ::std::marker::Send + 'static,
	}
}
