// Copyright 2025 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Google Cloud Client Libraries for Rust - Storage
//!
//! This crate contains traits, types, and functions to interact with [Google
//! Cloud Storage]. Most applications will use the structs defined in the
//! [client] module. More specifically:
//!
//! * [Storage][client::Storage]
//! * [StorageControl][client::StorageControl]
//! * [SignedUrlBuilder][builder::storage::SignedUrlBuilder]
//!
//! **NOTE:** This crate used to contain a different implementation, with a
//! different surface. [@yoshidan](https://github.com/yoshidan) generously
//! donated the crate name to Google. Their crate continues to live as
//! [gcloud-storage].
//!
//! # Features
//!
//! - `default-rustls-provider`: enabled by default. Use the default rustls crypto
//!   provider ([aws-lc-rs]) for TLS and authentication. Applications with specific
//!   requirements for cryptography (such as exclusively using the [ring] crate)
//!   should disable this default and call
//!   `rustls::crypto::CryptoProvider::install_default()`.
//! - `unstable-stream`: enable the (unstable) features to convert several types to
//!   a `future::Stream`.
//!
//! [aws-lc-rs]: https://crates.io/crates/aws-lc-rs
//! [gcloud-storage]: https://crates.io/crates/gcloud-storage
//! [Google Cloud Storage]: https://cloud.google.com/storage
//! [ring]: https://crates.io/crates/ring

#![cfg_attr(docsrs, feature(doc_cfg))]

pub use google_cloud_gax::Result;
pub use google_cloud_gax::error::Error;
// Define some shortcuts for imported crates.
pub(crate) use google_cloud_gax::client_builder::ClientBuilder;
pub(crate) use google_cloud_gax::client_builder::Result as ClientBuilderResult;
pub(crate) use google_cloud_gax::client_builder::internal::ClientFactory;
pub(crate) use google_cloud_gax::client_builder::internal::new_builder as new_client_builder;
pub(crate) use google_cloud_gax::options::RequestOptions;
pub(crate) use google_cloud_gax::options::internal::RequestBuilder;
pub(crate) use google_cloud_gax::response::Response;

#[cfg(google_cloud_unstable_storage_bidi)]
#[cfg_attr(docsrs, doc(cfg(feature = "unstable-stream")))]
pub mod appendable_object_writer;
pub mod backoff_policy;
pub mod object_descriptor;
#[cfg(google_cloud_unstable_storage_parallel_upload)]
#[cfg_attr(docsrs, doc(cfg(google_cloud_unstable_storage_parallel_upload)))]
pub mod parallel_upload_session;
pub mod read_object;
pub mod read_resume_policy;
pub mod retry_policy;
pub mod signed_url;
#[cfg(google_cloud_unstable_storage_parallel_upload)]
#[cfg_attr(docsrs, doc(cfg(google_cloud_unstable_storage_parallel_upload)))]
pub use crate::storage::parallel_upload::source as parallel_upload;
pub use crate::storage::request_options;
pub use crate::storage::streaming_source;

/// Re-export types from the `http` crate used in this module.
pub mod http {
    // Note: The empty doc lines below create a paragraph break in Markdown.
    // This prevents rustdoc from appending the inlined external documentation
    // to our short descriptions in the module summary list.

    /// HTTP method used by the [SignedUrlBuilder][crate::builder::storage::SignedUrlBuilder].
    ///
    ///
    pub use http::Method;

    /// Metadata attributes used by the [Client::open_object][crate::client::Storage::open_object].
    ///
    ///
    pub use http::HeaderMap;
}

mod control;
#[cfg(test)]
#[path = "../tests/common/csek.rs"]
pub(crate) mod csek_test_helpers;
#[cfg(test)]
mod csek_test_helpers_tests {
    use super::csek_test_helpers::{
        TEST_CSEK_KEY, assert_key_absent, assert_telemetry_omits_key, default_debug_targets,
        summarize_events, summarize_spans,
    };
    use base64::{
        Engine,
        prelude::{
            BASE64_STANDARD, BASE64_STANDARD_NO_PAD, BASE64_URL_SAFE, BASE64_URL_SAFE_NO_PAD,
        },
    };
    use google_cloud_test_utils::test_layer::{AttributeValue, TestLayer};
    use tracing_subscriber::filter::LevelFilter;

    #[test]
    fn assert_key_absent_catches_all_key_encodings() {
        // Arrange
        let bytes_debug = format!("{:?}", bytes::Bytes::copy_from_slice(&TEST_CSEK_KEY));
        let cases = [
            ("compact decimal", format!("{TEST_CSEK_KEY:?}")),
            ("pretty decimal", format!("{TEST_CSEK_KEY:#?}")),
            ("escaped Bytes Debug", bytes_debug.clone()),
            ("double-escaped Bytes Debug", format!("{bytes_debug:?}")),
            (
                "lowercase hex",
                TEST_CSEK_KEY.iter().map(|b| format!("{b:02x}")).collect(),
            ),
            (
                "uppercase hex",
                TEST_CSEK_KEY.iter().map(|b| format!("{b:02X}")).collect(),
            ),
            (
                "spaced lowercase hex",
                TEST_CSEK_KEY.map(|b| format!("{b:02x}")).join(" "),
            ),
            (
                "spaced uppercase hex",
                TEST_CSEK_KEY.map(|b| format!("{b:02X}")).join(" "),
            ),
            ("standard Base64", BASE64_STANDARD.encode(TEST_CSEK_KEY)),
            (
                "unpadded standard Base64",
                BASE64_STANDARD_NO_PAD.encode(TEST_CSEK_KEY),
            ),
            ("URL-safe Base64", BASE64_URL_SAFE.encode(TEST_CSEK_KEY)),
            (
                "unpadded URL-safe Base64",
                BASE64_URL_SAFE_NO_PAD.encode(TEST_CSEK_KEY),
            ),
        ];

        // Act & Assert
        assert_key_absent("unrelated safe text");
        for (label, rendered) in cases {
            let panic = std::panic::catch_unwind(|| assert_key_absent(&rendered))
                .expect_err("assert_key_absent should panic");
            let msg = panic
                .downcast_ref::<String>()
                .expect("assert_key_absent should panic with a formatted String");
            assert!(msg.contains("key substring"), "{label}: {msg}");
        }
    }

    #[test]
    fn telemetry_helpers_capture_filter_and_summarize() {
        // Arrange
        let filter = default_debug_targets().with_target("csek_dropped_target", LevelFilter::OFF);
        let guard = TestLayer::initialize_with_filter(filter);

        // Act
        let _dropped_target = tracing::error_span!(target: "csek_dropped_target", "dropped_target");
        let _dropped_transport = tracing::debug_span!(target: "hyper::client", "dropped_hyper");
        let _dropped_trace = tracing::trace_span!(target: "csek_kept_target", "dropped_trace");
        let span = tracing::debug_span!(
            target: "csek_kept_target",
            "kept_span",
            initial = "initial-value",
            later = tracing::field::Empty,
        );
        span.in_scope(|| {
            tracing::Span::current().record("later", "recorded-value");
            tracing::event!(
                target: "csek_event_target",
                tracing::Level::DEBUG,
                beta = "two",
                alpha = "one",
            );
        });
        let spans = TestLayer::capture(&guard);
        let events = TestLayer::capture_events(&guard);

        // Assert
        assert_eq!(
            summarize_spans(&spans),
            vec!["kept_span [csek_kept_target DEBUG]"]
        );
        assert_eq!(
            spans[0]
                .attributes
                .get("initial")
                .and_then(AttributeValue::as_str),
            Some("initial-value")
        );
        assert_eq!(
            spans[0]
                .attributes
                .get("later")
                .and_then(AttributeValue::as_str),
            Some("recorded-value")
        );
        assert_eq!(
            summarize_events(&events),
            vec!["[csek_event_target DEBUG] keys=[\"alpha\", \"beta\"]"]
        );
        assert_eq!(
            events[0]
                .attributes
                .get("alpha")
                .and_then(AttributeValue::as_str),
            Some("one")
        );
        assert_telemetry_omits_key(&spans, &events);
    }

    #[test]
    fn assert_telemetry_omits_key_rejects_empty_and_matching_keys() {
        // Empty captures must fail rather than passing unchecked.
        let empty = std::panic::catch_unwind(|| assert_telemetry_omits_key(&[], &[]))
            .expect_err("empty capture should panic");
        let empty_msg = empty
            .downcast_ref::<&str>()
            .copied()
            .or_else(|| empty.downcast_ref::<String>().map(String::as_str))
            .expect("panic message should be a string");
        assert!(empty_msg.contains("at least one"), "{empty_msg}");

        let encoded = BASE64_STANDARD.encode(TEST_CSEK_KEY);

        // 1. Key recorded in a span field.
        assert_recorded_key_panics("span_with_key", "payload", || {
            let _span = tracing::debug_span!("span_with_key", payload = %encoded);
        });
        // 2. Key recorded in an event field.
        assert_recorded_key_panics("event_with_key", "detail", || {
            tracing::event!(target: "event_with_key", tracing::Level::DEBUG, detail = %encoded);
        });
        // 3. Key recorded as a raw byte slice (`Visit::record_bytes`).
        assert_recorded_key_panics("raw_bytes_span", "raw", || {
            let _span = tracing::debug_span!("raw_bytes_span", raw = &TEST_CSEK_KEY[..]);
        });
        // 4. Key recorded on span creation and then overwritten via `record`.
        assert_recorded_key_panics("overwritten_span", "value", || {
            let span = tracing::debug_span!("overwritten_span", value = %encoded);
            span.in_scope(|| {
                tracing::Span::current().record("value", "later-value");
            });
        });
    }

    #[track_caller]
    fn assert_recorded_key_panics(source: &str, field: &str, emit: impl FnOnce()) {
        let guard = TestLayer::initialize_with_filter(default_debug_targets());
        emit();
        let spans = TestLayer::capture(&guard);
        let events = TestLayer::capture_events(&guard);
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            assert_telemetry_omits_key(&spans, &events)
        }))
        .expect_err("assert_telemetry_omits_key should panic");
        let msg = panic
            .downcast_ref::<String>()
            .expect("assert_telemetry_omits_key should panic with a formatted String");
        assert!(msg.contains("key substring"), "{msg}");
        assert!(msg.contains(source), "{msg}");
        assert!(msg.contains(field), "{msg}");
    }
}
mod idempotency;
mod storage;

pub mod client {
    //! Clients to interact with Google Cloud Storage.
    pub use crate::control::client::StorageControl;
    pub use crate::storage::client::Storage;
}
pub mod builder {
    //! Request builders.
    pub mod storage {
        //! Request builders for [Storage][crate::client::Storage].
        pub use crate::storage::client::ClientBuilder;
        #[cfg(google_cloud_unstable_storage_bidi)]
        #[cfg_attr(docsrs, doc(cfg(feature = "unstable-stream")))]
        pub use crate::storage::open_appendable_object::OpenAppendableObject;
        pub use crate::storage::open_object::OpenObject;
        #[cfg(google_cloud_unstable_storage_parallel_upload)]
        #[cfg_attr(docsrs, doc(cfg(google_cloud_unstable_storage_parallel_upload)))]
        pub use crate::storage::parallel_upload::{
            builder::ParallelUpload,
            session_builders::{AbortSession, FinalizeSession, WriteSegment},
        };
        pub use crate::storage::post_policy::{PostPolicyV4Builder, PostPolicyV4Result};
        pub use crate::storage::read_object::ReadObject;
        #[cfg(google_cloud_unstable_storage_bidi)]
        #[cfg_attr(docsrs, doc(cfg(feature = "unstable-stream")))]
        pub use crate::storage::reopen_appendable_object::ReopenAppendableObject;
        pub use crate::storage::signed_url::SignedUrlBuilder;
        pub use crate::storage::write_object::WriteObject;
    }
    pub mod storage_control {
        //! Request builders for [StorageControl][crate::client::StorageControl].
        pub use crate::control::builder::*;
        pub use crate::control::client::ClientBuilder;
    }
}
pub mod error;
pub use crate::control::model;
pub mod builder_ext;
pub mod model_ext;
pub mod stub {
    //! Traits to mock the clients in this library.
    //!
    //! Application developers may need to mock the clients in this library to test
    //! how their application works with different (and sometimes hard to trigger)
    //! client and service behavior. Such test can define mocks implementing the
    //! trait(s) defined in this module, initialize the client with an instance of
    //! this mock in their tests, and verify their application responds as expected.
    pub use crate::control::stub::*;
    pub use crate::storage::stub::*;
    pub use crate::storage::transport::Storage as DefaultStorage;
}

#[allow(dead_code)]
pub(crate) mod generated;

#[allow(dead_code)]
pub(crate) mod google {
    pub mod iam {
        pub mod v1 {
            include!("generated/protos/storage/google.iam.v1.rs");
            include!("generated/convert/iam/convert.rs");
        }
    }
    pub mod longrunning {
        include!("generated/protos/control/google.longrunning.rs");
        include!("generated/convert/longrunning/convert.rs");
    }
    pub(crate) mod control_type {
        // google.storage.v2.control uses a different set of types from google.type vs.
        // google.storage.v2. We need to define them in a separate module to avoid conflicts and
        // manually re-export some key symbols.
        include!("generated/protos/control/google.r#type.rs");
    }
    pub mod r#type {
        // Re-export the google.type.Interval type generated for storage control. Unfortunately
        // none of the tonic-generated files has all the types from google.type that we need.
        pub use super::control_type::Interval;
        include!("generated/protos/storage/google.r#type.rs");
        include!("generated/convert/type/convert.rs");
    }
    pub mod rpc {
        include!("generated/protos/storage/google.rpc.rs");
    }
    pub mod storage {
        #[allow(deprecated)]
        #[allow(clippy::large_enum_variant)]
        pub mod v2 {
            include!("generated/protos/storage/google.storage.v2.rs");
            include!("generated/convert/storage/convert.rs");
            mod upload_protos {
                use super::*;
                include!("storage/parallel_upload/google.storage.v2.upload.rs");
            }
            #[allow(ambiguous_glob_reexports, unused_imports)]
            pub(crate) use upload_protos::*;
        }
        pub mod control {
            pub mod v2 {
                include!("generated/protos/control/google.storage.control.v2.rs");
                include!("generated/convert/control/convert.rs");
            }
        }
    }
    #[allow(unused_imports)]
    pub mod protobuf {
        pub use gaxi::prost::Empty;
    }
}
