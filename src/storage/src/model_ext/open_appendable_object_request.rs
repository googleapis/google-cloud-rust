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
/// Represents the parameters of a request to open a new object for exclusive appends.
///
/// Consumers of the `google-cloud-storage` crate rarely have a need to use this type directly, the most common exception is when mocking of the `Storage` client.
#[derive(Clone, Default, PartialEq)]
#[non_exhaustive]
pub struct OpenAppendableObjectRequest {
    /// The object attributes and pre-conditions for the open operation.
    ///
    /// When constructed via
    /// [OpenAppendableObject][crate::builder::storage::OpenAppendableObject],
    /// `spec.appendable` is set to `Some(true)` and `spec.resource` is
    /// populated with the target `bucket` and object `name` alongside any
    /// object attributes configured on the builder.
    pub spec: crate::model::WriteObjectSpec,
    /// Additional request parameters.
    pub params: Option<crate::model::CommonObjectRequestParams>,
}

impl std::fmt::Debug for OpenAppendableObjectRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self { spec, params } = self;
        f.debug_struct("OpenAppendableObjectRequest")
            .field("spec", spec)
            .field(
                "params",
                &crate::model_ext::debug_common_object_request_params(params),
            )
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_open_appendable_object_request() {
        let req = OpenAppendableObjectRequest {
            spec: crate::model::WriteObjectSpec::default(),
            params: None,
        };
        assert_eq!(req.spec.resource, None);
        assert_eq!(req.params, None);
    }

    #[test]
    fn debug_formats_csek_placeholder() -> anyhow::Result<()> {
        use crate::csek_test_helpers::{TEST_CSEK_KEY, assert_debug_omits_key};
        use crate::model::{CommonObjectRequestParams, Object, WriteObjectSpec};
        use crate::model_ext::KeyAes256;

        // Arrange
        let spec = WriteObjectSpec::new().set_appendable(true).set_resource(
            Object::new()
                .set_bucket("projects/_/buckets/test-bucket")
                .set_name("test-object"),
        );
        let params = CommonObjectRequestParams::from(KeyAes256::new(&TEST_CSEK_KEY)?);
        let sha256 = params.encryption_key_sha256_bytes.clone();
        let plain = OpenAppendableObjectRequest {
            spec: spec.clone(),
            params: None,
        };
        let encrypted = OpenAppendableObjectRequest {
            spec: spec.clone(),
            params: Some(params),
        };

        // Act & Assert
        assert_eq!(
            format!("{plain:?}"),
            format!("OpenAppendableObjectRequest {{ spec: {spec:?}, params: None }}")
        );

        assert_debug_omits_key(&encrypted);
        assert_eq!(
            format!("{encrypted:?}"),
            format!(
                r#"OpenAppendableObjectRequest {{ spec: {spec:?}, params: Some(CommonObjectRequestParams {{ encryption_algorithm: "AES256", encryption_key_bytes: "[censored]", encryption_key_sha256_bytes: {sha256:?} }}) }}"#
            )
        );
        Ok(())
    }
}
