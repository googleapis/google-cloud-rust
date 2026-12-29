// Copyright 2026 Google LLC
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

#[cfg_attr(docsrs, doc(cfg(google_cloud_unstable_storage_bidi)))]
/// Represents the parameters of a request to reopen an existing object for appends.
///
/// Consumers of the `google-cloud-storage` crate rarely have a need to use this type directly, the most common exception is when mocking of the `Storage` client.
#[derive(Clone, Default, PartialEq)]
#[non_exhaustive]
pub struct ReopenAppendableObjectRequest {
    /// The bucket containing the target object.
    pub bucket: String,
    /// The target object name.
    pub object: String,
    /// The target object generation to append to.
    pub generation: i64,
    /// If set, return an error if the current metageneration does not match the value.
    pub if_metageneration_match: Option<i64>,
    /// If set, return an error if the current metageneration matches the value.
    pub if_metageneration_not_match: Option<i64>,
    /// A routing token from a previous operation.
    pub routing_token: Option<String>,
    /// A write handle from a previous operation.
    pub write_handle: Option<bytes::Bytes>,
    /// Additional request parameters.
    pub params: Option<crate::model::CommonObjectRequestParams>,
}

impl std::fmt::Debug for ReopenAppendableObjectRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            bucket,
            object,
            generation,
            if_metageneration_match,
            if_metageneration_not_match,
            routing_token,
            write_handle,
            params,
        } = self;
        f.debug_struct("ReopenAppendableObjectRequest")
            .field("bucket", bucket)
            .field("object", object)
            .field("generation", generation)
            .field("if_metageneration_match", if_metageneration_match)
            .field("if_metageneration_not_match", if_metageneration_not_match)
            .field("routing_token", routing_token)
            .field("write_handle", write_handle)
            .field(
                "params",
                &crate::model_ext::debug_common_object_request_params(params),
            )
            .finish()
    }
}

impl From<ReopenAppendableObjectRequest> for crate::google::storage::v2::AppendObjectSpec {
    fn from(value: ReopenAppendableObjectRequest) -> Self {
        Self {
            bucket: value.bucket,
            object: value.object,
            generation: value.generation,
            if_metageneration_match: value.if_metageneration_match,
            if_metageneration_not_match: value.if_metageneration_not_match,
            routing_token: value.routing_token,
            write_handle: value
                .write_handle
                .map(|h| crate::google::storage::v2::BidiWriteHandle { handle: h }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_reopen_appendable_object_request_from() {
        let req = ReopenAppendableObjectRequest {
            bucket: "my-bucket".into(),
            object: "my-object".into(),
            generation: 42,
            if_metageneration_match: Some(1),
            if_metageneration_not_match: Some(2),
            routing_token: Some("token".into()),
            write_handle: Some(bytes::Bytes::from("handle")),
            params: None,
        };

        let spec = crate::google::storage::v2::AppendObjectSpec::from(req);
        assert_eq!(spec.bucket, "my-bucket");
        assert_eq!(spec.object, "my-object");
        assert_eq!(spec.generation, 42);
        assert_eq!(spec.if_metageneration_match, Some(1));
        assert_eq!(spec.if_metageneration_not_match, Some(2));
        assert_eq!(spec.routing_token, Some("token".into()));
        assert_eq!(
            spec.write_handle,
            Some(crate::google::storage::v2::BidiWriteHandle {
                handle: bytes::Bytes::from("handle")
            })
        );
    }

    #[test]
    fn debug_formats_csek_placeholder() -> anyhow::Result<()> {
        use crate::csek_test_helpers::{TEST_CSEK_KEY, assert_debug_omits_key};
        use crate::model::CommonObjectRequestParams;
        use crate::model_ext::KeyAes256;

        // Arrange
        let params = CommonObjectRequestParams::from(KeyAes256::new(&TEST_CSEK_KEY)?);
        let sha256 = params.encryption_key_sha256_bytes.clone();
        let plain = ReopenAppendableObjectRequest {
            bucket: "projects/_/buckets/test-bucket".into(),
            object: "test-object".into(),
            generation: 42,
            if_metageneration_match: Some(1),
            if_metageneration_not_match: Some(2),
            routing_token: Some("test-routing-token".into()),
            write_handle: Some(bytes::Bytes::from_static(b"test-write-handle")),
            params: None,
        };
        let encrypted = ReopenAppendableObjectRequest {
            params: Some(params),
            ..plain.clone()
        };
        let expected_prefix = concat!(
            r#"ReopenAppendableObjectRequest { bucket: "projects/_/buckets/test-bucket", "#,
            r#"object: "test-object", generation: 42, if_metageneration_match: Some(1), "#,
            r#"if_metageneration_not_match: Some(2), routing_token: Some("test-routing-token"), "#,
            r#"write_handle: Some(b"test-write-handle"), "#,
        );

        // Act & Assert
        assert_eq!(
            format!("{plain:?}"),
            format!("{expected_prefix}params: None }}")
        );

        assert_debug_omits_key(&encrypted);
        assert_eq!(
            format!("{encrypted:?}"),
            format!(
                r#"{expected_prefix}params: Some(CommonObjectRequestParams {{ encryption_algorithm: "AES256", encryption_key_bytes: "[censored]", encryption_key_sha256_bytes: {sha256:?} }}) }}"#
            )
        );
        Ok(())
    }
}
