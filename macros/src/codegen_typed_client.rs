//! Code generation for typed MQTT clients

use quote::{format_ident, quote};

use crate::{codegen::CodeGenerator, naming::TypedClientNames};

/// Serializer tokens that let the facade work for both the default (generic
/// `F`) and the `serializer = S` (concrete `S`) cases, mirroring the token
/// substitution the static methods in `codegen.rs` already do.
struct FacadeSerializer {
	/// `F` (default) or the concrete `S` (custom): the serializer that actually
	/// (de)serializes this topic's payload, and the one the return types name.
	ty: proc_macro2::TokenStream,
	/// Bound on the facade `impl` block and the ext impl. Full
	/// `MessageSerializer` for the default; just `Clone` for a custom
	/// serializer, because the payload is handled by the concrete `S`, not `F`
	/// (`F` is only the parent client's transport serializer here).
	where_clause: proc_macro2::TokenStream,
	/// Bound on the ext trait's associated `Serializer` type; empty for custom.
	assoc_bound: proc_macro2::TokenStream,
}

/// Generates typed client extensions for MQTT message types
pub struct TypedClientGenerator<'a> {
	code_generator: &'a CodeGenerator,
	names: TypedClientNames,
	struct_name: syn::Ident,
}

impl<'a> TypedClientGenerator<'a> {
	/// Create new generator with code generator reference and struct name
	pub fn new(
		code_generator: &'a CodeGenerator,
		struct_name: &syn::Ident,
	) -> Self {
		let names = TypedClientNames::from_struct_name(struct_name);
		Self {
			code_generator,
			names,
			struct_name: struct_name.clone(),
		}
	}

	/// Resolve the serializer tokens for this topic's facade (default `F` vs a
	/// concrete `serializer = S`).
	fn facade_serializer(&self) -> FacadeSerializer {
		let payload_type = self.code_generator.get_payload_type_token();
		match self.code_generator.custom_serializer() {
			| Some(s) => FacadeSerializer {
				ty: quote! { #s },
				where_clause: quote! { where F: ::std::clone::Clone },
				assoc_bound: quote! {},
			},
			| None => FacadeSerializer {
				ty: quote! { F },
				where_clause: quote! {
					where F: ::mqtt_typed_client_core::MessageSerializer<#payload_type>
				},
				assoc_bound: quote! {
					: ::mqtt_typed_client_core::MessageSerializer<#payload_type>
				},
			},
		}
	}

	/// Generate complete typed client implementation
	pub fn generate_complete_typed_client(&self) -> proc_macro2::TokenStream {
		let client_struct = self.generate_typed_client_struct();
		let client_impl = self.generate_typed_client_impl();
		let extension_trait = self.generate_extension_trait();
		let extension_impl = self.generate_extension_impl();
		let rpc_caller_facade = if self.code_generator.is_rpc() {
			self.generate_rpc_caller_facade()
		} else {
			quote! {}
		};

		quote! {
			#client_struct
			#client_impl
			#extension_trait
			#extension_impl
			#rpc_caller_facade
		}
	}

	/// RPC serializer tokens for the facade: the serializer that names the return
	/// types (`F` default / concrete `S`), the shared RPC where-clause (the same
	/// bounds the static `call`/`responder` carry), and the reply decode-error
	/// type. Only meaningful when the topic is an RPC endpoint.
	fn rpc_tokens(
		&self,
	) -> (
		proc_macro2::TokenStream,
		proc_macro2::TokenStream,
		proc_macro2::TokenStream,
	) {
		let payload_type = self.code_generator.get_payload_type_token();
		let response_ty = self
			.code_generator
			.response_type()
			.expect("rpc_tokens called on a non-RPC topic");

		let (serializer_ty, where_clause) =
			match self.code_generator.custom_serializer() {
				| Some(s) => (
					quote! { #s },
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
				),
				| None => (
					quote! { F },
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
				),
			};

		let decode_err = quote! {
			<#serializer_ty as ::mqtt_typed_client_core::MessageSerializer<#response_ty>>::DeserializeError
		};
		(serializer_ty, where_clause, decode_err)
	}

	/// The server-side facade methods on `XClient<F>` (next to `subscribe`):
	/// `responder`/`responder_shared` and the `serve`/`serve_shared`(`_with`)
	/// service drivers. Each delegates to the static `Foo::*`.
	fn generate_facade_responder(&self) -> proc_macro2::TokenStream {
		let payload_type = self.code_generator.get_payload_type_token();
		let response_ty = self.code_generator.response_type().expect("rpc");
		let struct_name = &self.struct_name;
		let (serializer_ty, where_clause, _decode_err) = self.rpc_tokens();

		// serve* carry the handler/future + receive/spawn bounds on top of the
		// shared RPC where-clause; facade layer → message type is the topic struct.
		let serve_extra = crate::codegen::serve_extra_bounds(
			quote! { #struct_name },
			&payload_type,
			response_ty,
			&serializer_ty,
		);
		let serve_where = quote! { #where_clause #serve_extra };
		let responder_ty = quote! {
			::mqtt_typed_client_core::MqttRpcResponder<#struct_name, #payload_type, #response_ty, #serializer_ty>
		};
		let share_group_param = quote! {
			group: impl ::std::convert::TryInto<
				::mqtt_typed_client_core::ShareGroup,
				Error: ::std::convert::Into<::mqtt_typed_client_core::MqttClientError>,
			>
		};

		quote! {
			pub async fn responder(
				&self,
			) -> ::std::result::Result<
				#responder_ty,
				::mqtt_typed_client_core::MqttClientError,
			>
			#where_clause
			{
				#struct_name::responder(&self.client).await
			}

			/// Build a responder that joins a shared-subscription group (see
			/// `serve_shared`); scale across separate connections/processes.
			pub async fn responder_shared(
				&self,
				#share_group_param,
			) -> ::std::result::Result<
				#responder_ty,
				::mqtt_typed_client_core::MqttClientError,
			>
			#where_clause
			{
				#struct_name::responder_shared(&self.client, group).await
			}

			/// Run this endpoint as a service: loop over requests, call `handler`
			/// on each, publish the reply automatically. Runs until the connection
			/// closes.
			///
			/// Takes `self` by value (the facade owns a cheap client clone), so the
			/// returned future is `'static` and can be `tokio::spawn`ed directly:
			/// `tokio::spawn(client.foo().serve(handler))`.
			///
			/// Each request runs on its own task with bounded concurrency (default
			/// 32). If your handler drives a single non-shareable resource (a serial
			/// port, one device), use `serve_with` with `concurrency_limit(1)`. A
			/// `!Send`/borrowing capture won't compile — clone owned state (e.g.
			/// an `Arc`) into the handler.
			pub async fn serve<__H, __Fut>(
				self,
				handler: __H,
			) -> ::std::result::Result<(), ::mqtt_typed_client_core::MqttClientError>
			#serve_where
			{
				#struct_name::serve(&self.client, handler).await
			}

			/// Like `serve`, joining a shared-subscription group so the broker
			/// load-balances requests across every member. Run N processes to scale
			/// a typed RPC service horizontally.
			///
			/// This is not a work queue: a failed or panicking handler does not
			/// redeliver to another member — reliability comes from the caller
			/// timing out and retrying — and cross-member ordering is not provided.
			/// One responder per client + topic; scale across separate
			/// connections/processes, never two serves on one connection.
			pub async fn serve_shared<__H, __Fut>(
				self,
				#share_group_param,
				handler: __H,
			) -> ::std::result::Result<(), ::mqtt_typed_client_core::MqttClientError>
			#serve_where
			{
				#struct_name::serve_shared(&self.client, group, handler).await
			}

			/// `serve` with explicit `ServeOptions` (concurrency limit, reply
			/// publish options).
			pub async fn serve_with<__H, __Fut>(
				self,
				handler: __H,
				options: ::mqtt_typed_client_core::ServeOptions,
			) -> ::std::result::Result<(), ::mqtt_typed_client_core::MqttClientError>
			#serve_where
			{
				#struct_name::serve_with(&self.client, handler, options).await
			}

			/// `serve_shared` with explicit `ServeOptions`.
			pub async fn serve_shared_with<__H, __Fut>(
				self,
				#share_group_param,
				handler: __H,
				options: ::mqtt_typed_client_core::ServeOptions,
			) -> ::std::result::Result<(), ::mqtt_typed_client_core::MqttClientError>
			#serve_where
			{
				#struct_name::serve_shared_with(&self.client, group, handler, options).await
			}
		}
	}

	/// The caller-side facade: `XCaller<F>` (owns a cloned `MqttRpcCaller<F>`)
	/// plus an `XRpcExt` trait impl'd for `MqttRpcCaller<F>`, giving
	/// `rpc.foo().call(..)`. Mirrors `XExt` / `client.foo()` on the caller.
	fn generate_rpc_caller_facade(&self) -> proc_macro2::TokenStream {
		let payload_type = self.code_generator.get_payload_type_token();
		let response_ty = self.code_generator.response_type().expect("rpc");
		let struct_name = &self.struct_name;
		let caller_struct = &self.names.caller_struct;
		let rpc_ext = &self.names.rpc_extension_trait;
		let method_name = format_ident!("{}", self.names.method_name);
		let method_params = self.code_generator.get_publisher_method_params();
		let (_, param_args) = self.code_generator.get_topic_format_and_args();
		let (_serializer_ty, where_clause, decode_err) = self.rpc_tokens();

		quote! {
			#[derive(Clone)]
			pub struct #caller_struct<F> {
				rpc: ::mqtt_typed_client_core::MqttRpcCaller<F>,
			}

			impl<F> #caller_struct<F> {
				/// RPC call through the facade; mirrors `client.foo().publish(..)`.
				#[allow(clippy::ptr_arg)]
				pub async fn call(
					&self,
					#(#method_params,)*
					data: &#payload_type,
				) -> ::std::result::Result<
					#response_ty,
					::mqtt_typed_client_core::RequestError<#decode_err>,
				>
				#where_clause
				{
					#struct_name::call(&self.rpc #(, #param_args)*, data).await
				}

				/// RPC call with per-call options.
				#[allow(clippy::ptr_arg)]
				pub async fn call_with(
					&self,
					#(#method_params,)*
					data: &#payload_type,
					options: ::mqtt_typed_client_core::CallOptions,
				) -> ::std::result::Result<
					#response_ty,
					::mqtt_typed_client_core::RequestError<#decode_err>,
				>
				#where_clause
				{
					#struct_name::call_with(&self.rpc #(, #param_args)*, data, options).await
				}
			}

			/// Caller-side extension: `rpc.#method_name()` yields the RPC facade.
			pub trait #rpc_ext<F> {
				fn #method_name(&self) -> #caller_struct<F>;
			}

			impl<F> #rpc_ext<F> for ::mqtt_typed_client_core::MqttRpcCaller<F> {
				fn #method_name(&self) -> #caller_struct<F> {
					#caller_struct { rpc: ::std::clone::Clone::clone(self) }
				}
			}
		}
	}

	/// Generate typed client struct: `SensorMessageClient<F>`
	fn generate_typed_client_struct(&self) -> proc_macro2::TokenStream {
		let client_struct = &self.names.client_struct;

		quote! {
			#[derive(Clone)]
			pub struct #client_struct<F> {
				client: ::mqtt_typed_client_core::MqttClient<F>,
			}
		}
	}

	/// Generate implementation block for typed client
	fn generate_typed_client_impl(&self) -> proc_macro2::TokenStream {
		let client_struct = &self.names.client_struct;

		let publisher_methods =
			if self.code_generator.should_generate_publisher() {
				self.generate_all_publisher_methods()
			} else {
				quote! {}
			};
		let subscribe_method =
			if self.code_generator.should_generate_subscriber() {
				self.generate_subscribe_method()
			} else {
				quote! {}
			};
		let responder_method = if self.code_generator.is_rpc() {
			self.generate_facade_responder()
		} else {
			quote! {}
		};
		let where_clause = self.facade_serializer().where_clause;
		quote! {
			impl<F> #client_struct<F>
				#where_clause
			{
				#publisher_methods
				#subscribe_method
				#responder_method
			}
		}
	}

	/// Generate extension trait: `SensorMessageExt`
	fn generate_extension_trait(&self) -> proc_macro2::TokenStream {
		let extension_trait = &self.names.extension_trait;
		let client_struct = &self.names.client_struct;
		let method_name = format_ident!("{}", self.names.method_name);
		let assoc_bound = self.facade_serializer().assoc_bound;

		quote! {
			pub trait #extension_trait
			{
				type Serializer #assoc_bound;
				fn #method_name(&self) -> #client_struct<Self::Serializer>;
			}
		}
	}

	/// Generate extension trait implementation for MqttClient
	fn generate_extension_impl(&self) -> proc_macro2::TokenStream {
		let extension_trait = &self.names.extension_trait;
		let client_struct = &self.names.client_struct;
		let method_name = format_ident!("{}", self.names.method_name);
		let where_clause = self.facade_serializer().where_clause;

		quote! {
			impl<F> #extension_trait for ::mqtt_typed_client_core::MqttClient<F>
				#where_clause
			{
				type Serializer = F;
				fn #method_name(&self) -> #client_struct<F> {
					#client_struct {
						client: self.clone(),
					}
				}
			}
		}
	}

	/// Generate all publisher methods for typed client
	fn generate_all_publisher_methods(&self) -> proc_macro2::TokenStream {
		let payload_type = self.code_generator.get_payload_type_token();
		let method_params = self.code_generator.get_publisher_method_params();
		let struct_name = &self.struct_name;
		let serializer_ty = self.facade_serializer().ty;

		// Reuse existing logic for parameter arguments
		let (_, param_args) = self.code_generator.get_topic_format_and_args();

		quote! {
			#[allow(clippy::ptr_arg)]
			pub async fn publish(
				&self,
				#(#method_params,)*
				data: &#payload_type,
			) -> ::std::result::Result<
				::mqtt_typed_client_core::PublishReceipt,
				::mqtt_typed_client_core::MqttClientError,
			> {
				#struct_name::publish(&self.client #(, #param_args)*, data).await
			}

			#[allow(clippy::ptr_arg)]
			pub async fn publish_with(
				&self,
				#(#method_params,)*
				data: &#payload_type,
				options: ::mqtt_typed_client_core::PublishOptions,
			) -> ::std::result::Result<
				::mqtt_typed_client_core::PublishReceipt,
				::mqtt_typed_client_core::MqttClientError,
			> {
				#struct_name::publish_with(&self.client #(, #param_args)*, data, options).await
			}

			pub fn get_publisher(
				&self,
				#(#method_params,)*
			) -> ::std::result::Result<
				::mqtt_typed_client_core::MqttPublisher<#payload_type, #serializer_ty>,
				::mqtt_typed_client_core::TopicError,
			> {
				#struct_name::get_publisher(&self.client #(, #param_args)*)
			}

			pub fn get_publisher_to(
				&self,
				custom_pattern: impl TryInto<
					::mqtt_typed_client_core::TopicPatternPath,
					Error = ::mqtt_typed_client_core::TopicPatternError,
				>,
				#(#method_params,)*
			) -> ::std::result::Result<
				::mqtt_typed_client_core::MqttPublisher<#payload_type, #serializer_ty>,
				::mqtt_typed_client_core::TopicError,
			> {
				#struct_name::get_publisher_to(&self.client, custom_pattern #(, #param_args)*)
			}
		}
	}

	/// Generate subscribe method for typed client
	fn generate_subscribe_method(&self) -> proc_macro2::TokenStream {
		let payload_type = self.code_generator.get_payload_type_token();
		let struct_name = &self.struct_name;
		let serializer_ty = self.facade_serializer().ty;

		// For the default (`serializer_ty == F`) keep the explicit
		// `FromMqttMessage` bound. For a custom serializer `F` is only the
		// transport serializer (bounded `Clone`, not `MessageSerializer`), so
		// `F::DeserializeError` would not resolve; the static `subscribe` and the
		// blanket `impl<DE> FromMqttMessage` cover the requirement instead.
		let subscribe_where = match self.code_generator.custom_serializer() {
			| Some(_) => quote! {},
			| None => quote! {
				where
					#struct_name: ::mqtt_typed_client_core::FromMqttMessage<#payload_type, F::DeserializeError>,
			},
		};

		quote! {
			pub async fn subscribe(
				&self,
			) -> ::std::result::Result<
				::mqtt_typed_client_core::MqttTopicSubscriber<#struct_name, #payload_type, #serializer_ty>,
				::mqtt_typed_client_core::MqttClientError,
			>
			#subscribe_where
			{
				#struct_name::subscribe(&self.client).await
			}

			pub fn subscription(&self) -> ::mqtt_typed_client_core::SubscriptionBuilder<#struct_name, #serializer_ty>
			{
				#struct_name::subscription(&self.client)
			}
		}
	}
}

#[cfg(test)]
mod tests {
	use quote::format_ident;

	use super::*;
	use crate::analysis::StructAnalysisContext;

	fn create_test_code_generator() -> crate::codegen::CodeGenerator {
		let context = StructAnalysisContext::from_components(
			Some(syn::parse_quote! { f64 }),
			false,
			vec![],
		);
		let macro_args = crate::test_helpers::create_test_macro_args();
		crate::codegen::CodeGenerator::new(context, macro_args)
	}

	fn create_test_struct_name() -> syn::Ident {
		quote::format_ident!("TestMessage")
	}

	#[test]
	fn test_typed_client_names_generation() {
		let code_generator = create_test_code_generator();
		let struct_name = format_ident!("SensorMessage");
		let generator =
			TypedClientGenerator::new(&code_generator, &struct_name);

		assert_eq!(generator.names.method_name, "sensor_message");
		assert_eq!(
			generator.names.client_struct.to_string(),
			"SensorMessageClient"
		);
		assert_eq!(
			generator.names.extension_trait.to_string(),
			"SensorMessageExt"
		);
	}

	#[test]
	fn test_generate_typed_client_struct() {
		let code_generator = create_test_code_generator();
		let struct_name = create_test_struct_name();
		let generator =
			TypedClientGenerator::new(&code_generator, &struct_name);

		let result = generator.generate_typed_client_struct();
		let expected = quote! {
			#[derive(Clone)]
			pub struct TestMessageClient<F> {
				client: ::mqtt_typed_client_core::MqttClient<F>,
			}
		};

		assert_eq!(result.to_string(), expected.to_string());
	}
}
