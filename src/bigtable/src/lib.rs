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

//! Google Cloud Client Libraries for Rust - Bigtable
//!
//! **WARNING:** this crate is under active development. We expect multiple
//! breaking changes in the upcoming releases. Testing is also incomplete, we do
//! **not** recommend that you use this crate in production. We welcome feedback
//! about the APIs, documentation, missing features, bugs, etc.
//!
//! This crate contains traits, types, and functions to interact with
//! [Bigtable].
//!
//! [bigtable]: https://cloud.google.com/bigtable

#[allow(dead_code)]
#[allow(clippy::all)]
pub(crate) mod google {
    pub mod api {
        include!("generated/protos/bigtable/google.api.rs");
    }
    pub mod bigtable {
        #[allow(deprecated)]
        pub mod v2 {
            include!("generated/protos/bigtable/google.bigtable.v2.rs");
        }
    }
    pub mod rpc {
        include!("generated/protos/bigtable/google.rpc.rs");
    }
    pub mod r#type {
        include!("generated/protos/bigtable/google.r#type.rs");
    }
}

#[cfg(test)]
mod tests {
    use crate::google::bigtable::v2::{
        OpenSessionRequest, OpenTableRequest, SessionReadRowRequest, SessionRequest, TableRequest,
        open_table_request::Permission, session_request, table_request,
    };
    use bytes::Bytes;
    use prost::Message;

    #[test]
    fn session_proto_roundtrip() {
        let open_table = OpenTableRequest {
            table_name: "projects/p/instances/i/tables/t".to_string(),
            app_profile_id: "default".to_string(),
            permission: Permission::ReadWrite.into(),
        };
        let req = SessionRequest {
            payload: Some(session_request::Payload::OpenSession(OpenSessionRequest {
                protocol_version: 1,
                payload: open_table.encode_to_vec().into(),
                ..Default::default()
            })),
        };
        let encoded = req.encode_to_vec();
        let decoded = SessionRequest::decode(encoded.as_slice()).expect("decode SessionRequest");
        assert_eq!(decoded, req);

        let table_req = TableRequest {
            payload: Some(table_request::Payload::ReadRow(SessionReadRowRequest {
                key: Bytes::from_static(b"row-key"),
                filter: None,
            })),
        };
        let encoded_table = table_req.encode_to_vec();
        let decoded_table =
            TableRequest::decode(encoded_table.as_slice()).expect("decode TableRequest");
        assert_eq!(decoded_table, table_req);
    }
}
