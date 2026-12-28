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

use crate::{
    google::storage::v2::{self, BidiReadObjectSpec},
    model::CommonObjectRequestParams,
    model_ext::ReadRange,
};
use gaxi::prost::ToProto;

/// The request type for a bidi read object streaming RPC.
///
/// This type is used in the Storage [stub][crate::stub::Storage] to represent
/// a request for [open_object][crate::client::Storage::open_object].
/// Applications rarely use this type directly, but it might be used in tests
/// where the client library is being mocked.
// Implementation note: this type exclude some fields from the proto, such as
// the read handle and routing token, as these cannot be set by the application.
#[derive(Clone, Default, PartialEq)]
#[non_exhaustive]
pub struct OpenObjectRequest {
    /// The bucket containing the target object.
    pub bucket: String,
    /// The target object name.
    pub object: String,
    /// The target object generation. If zero, then target the latest version of the object.
    pub generation: i64,
    /// If set, return an error if the current generation does not match the value.
    pub if_generation_match: Option<i64>,
    /// If set, return an error if the current generation matches the value.
    pub if_generation_not_match: Option<i64>,
    /// If set, return an error if the current metageneration does not match the value.
    pub if_metageneration_match: Option<i64>,
    /// If set, return an error if the current metageneration matches the value.
    pub if_metageneration_not_match: Option<i64>,
    /// Parameters that can be passed to any object request.
    ///
    /// At the moment, these are only encryption parameters for
    /// [Customer-Supplied Encryption Keys].
    ///
    /// [Customer-Supplied Encryption Keys]: https://docs.cloud.google.com/storage/docs/encryption/customer-supplied-keys
    pub common_object_request_params: Option<CommonObjectRequestParams>,

    /// The list of ranges to read as part of the initial request.
    ///
    /// Applications can open an object and issue a read request in the same RPC
    /// using [OpenObject::send_and_read][crate::builder::storage::OpenObject::send_and_read].
    ///
    /// In the future, we may offer methods to issue more than one read request.
    pub ranges: Vec<ReadRange>,
}

impl OpenObjectRequest {
    /// Sets the [bucket][OpenObjectRequest::bucket] field.
    pub fn set_bucket<T>(mut self, v: T) -> Self
    where
        T: Into<String>,
    {
        self.bucket = v.into();
        self
    }

    /// Sets the [object][OpenObjectRequest::object] field.
    pub fn set_object<T>(mut self, v: T) -> Self
    where
        T: Into<String>,
    {
        self.object = v.into();
        self
    }

    /// Sets the [generation][OpenObjectRequest::generation] field.
    pub fn set_generation(mut self, v: i64) -> Self {
        self.generation = v;
        self
    }

    /// Sets the [if_generation_match][OpenObjectRequest::if_generation_match] field.
    pub fn set_if_generation_match(mut self, v: i64) -> Self {
        self.if_generation_match = Some(v);
        self
    }

    /// Sets the [if_generation_match][OpenObjectRequest::if_generation_match] field.
    pub fn set_or_clear_if_generation_match(mut self, v: Option<i64>) -> Self {
        self.if_generation_match = v;
        self
    }

    /// Sets the [if_generation_not_match][OpenObjectRequest::if_generation_not_match] field.
    pub fn set_if_generation_not_match(mut self, v: i64) -> Self {
        self.if_generation_not_match = Some(v);
        self
    }

    /// Sets the [if_generation_not_match][OpenObjectRequest::if_generation_not_match] field.
    pub fn set_or_clear_if_generation_not_match(mut self, v: Option<i64>) -> Self {
        self.if_generation_not_match = v;
        self
    }

    /// Sets the [if_metageneration_match][OpenObjectRequest::if_metageneration_match] field.
    pub fn set_if_metageneration_match(mut self, v: i64) -> Self {
        self.if_metageneration_match = Some(v);
        self
    }

    /// Sets the [if_metageneration_match][OpenObjectRequest::if_metageneration_match] field.
    pub fn set_or_clear_if_metageneration_match(mut self, v: Option<i64>) -> Self {
        self.if_metageneration_match = v;
        self
    }

    /// Sets the [if_metageneration_not_match][OpenObjectRequest::if_metageneration_not_match] field.
    pub fn set_if_metageneration_not_match(mut self, v: i64) -> Self {
        self.if_metageneration_not_match = Some(v);
        self
    }

    /// Sets the [if_metageneration_not_match][OpenObjectRequest::if_metageneration_not_match] field.
    pub fn set_or_clear_if_metageneration_not_match(mut self, v: Option<i64>) -> Self {
        self.if_metageneration_not_match = v;
        self
    }

    /// Sets the [common_object_request_params][OpenObjectRequest::common_object_request_params] field.
    pub fn set_common_object_request_params(mut self, v: CommonObjectRequestParams) -> Self {
        self.common_object_request_params = Some(v);
        self
    }

    /// Sets the [common_object_request_params][OpenObjectRequest::common_object_request_params] field.
    pub fn set_or_clear_common_object_request_params(
        mut self,
        v: Option<CommonObjectRequestParams>,
    ) -> Self {
        self.common_object_request_params = v;
        self
    }

    pub(crate) fn into_parts(mut self) -> (BidiReadObjectSpec, Vec<ReadRange>) {
        let ranges = std::mem::take(&mut self.ranges);
        (BidiReadObjectSpec::from(self), ranges)
    }
}

impl std::fmt::Debug for OpenObjectRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            bucket,
            object,
            generation,
            if_generation_match,
            if_generation_not_match,
            if_metageneration_match,
            if_metageneration_not_match,
            common_object_request_params,
            ranges,
        } = self;
        f.debug_struct("OpenObjectRequest")
            .field("bucket", bucket)
            .field("object", object)
            .field("generation", generation)
            .field("if_generation_match", if_generation_match)
            .field("if_generation_not_match", if_generation_not_match)
            .field("if_metageneration_match", if_metageneration_match)
            .field("if_metageneration_not_match", if_metageneration_not_match)
            .field(
                "common_object_request_params",
                &crate::model_ext::debug_common_object_request_params(common_object_request_params),
            )
            .field("ranges", ranges)
            .finish()
    }
}

impl From<OpenObjectRequest> for BidiReadObjectSpec {
    fn from(value: OpenObjectRequest) -> Self {
        let proto = value
            .common_object_request_params
            .map(ToProto::<v2::CommonObjectRequestParams>::to_proto)
            .transpose()
            .expect("CommonObjectRequestParams to proto never fails");
        Self {
            bucket: value.bucket,
            object: value.object,
            generation: value.generation,
            if_generation_match: value.if_generation_match,
            if_generation_not_match: value.if_generation_not_match,
            if_metageneration_match: value.if_metageneration_match,
            if_metageneration_not_match: value.if_metageneration_not_match,
            common_object_request_params: proto,
            ..BidiReadObjectSpec::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::google::storage::v2::CommonObjectRequestParams as ProtoParams;
    use pastey::paste;

    #[test]
    fn bucket() {
        let got = OpenObjectRequest::default().set_bucket("bucket");
        assert_eq!(got.bucket, "bucket");
        let got = got.set_bucket("");
        assert_eq!(got, OpenObjectRequest::default());
    }

    #[test]
    fn object() {
        let got = OpenObjectRequest::default().set_object("object");
        assert_eq!(got.object, "object");
        let got = got.set_object("");
        assert_eq!(got, OpenObjectRequest::default());
    }

    #[test]
    fn generation() {
        let got = OpenObjectRequest::default().set_generation(42);
        assert_eq!(got.generation, 42);
        let got = got.set_generation(0);
        assert_eq!(got, OpenObjectRequest::default());
    }

    macro_rules! setter {
        ($field:ident) => {
            paste! {
                #[test]
                fn $field() {
                    let got = OpenObjectRequest::default().[<set_$field>](42);
                    assert_eq!(got.$field, Some(42));
                    let got = got.[<set_or_clear_$field>](Some(7));
                    assert_eq!(got.$field, Some(7));
                    let got = got.[<set_or_clear_$field>](None);
                    assert_eq!(got.$field, None);
                    assert_eq!(got, OpenObjectRequest::default());
                }
            }
        };
    }

    setter!(if_generation_match);
    setter!(if_generation_not_match);
    setter!(if_metageneration_match);
    setter!(if_metageneration_not_match);

    #[test]
    fn common_object_request_params() {
        let got = OpenObjectRequest::default().set_common_object_request_params(
            CommonObjectRequestParams::new().set_encryption_algorithm("abc"),
        );
        assert_eq!(
            got.common_object_request_params,
            Some(CommonObjectRequestParams::new().set_encryption_algorithm("abc"))
        );
        let got = got.set_or_clear_common_object_request_params(None);
        assert_eq!(got, OpenObjectRequest::default());
    }

    #[test]
    fn from() {
        let got = BidiReadObjectSpec::from(
            OpenObjectRequest::default()
                .set_bucket("bucket")
                .set_object("object")
                .set_generation(123)
                .set_if_generation_match(234)
                .set_if_generation_not_match(345)
                .set_if_metageneration_match(456)
                .set_if_metageneration_not_match(567)
                .set_common_object_request_params(
                    CommonObjectRequestParams::new().set_encryption_algorithm("test-abc"),
                ),
        );
        let want = BidiReadObjectSpec {
            bucket: "bucket".into(),
            object: "object".into(),
            generation: 123,
            if_generation_match: Some(234),
            if_generation_not_match: Some(345),
            if_metageneration_match: Some(456),
            if_metageneration_not_match: Some(567),
            common_object_request_params: Some(ProtoParams {
                encryption_algorithm: "test-abc".into(),
                ..ProtoParams::default()
            }),
            ..BidiReadObjectSpec::default()
        };
        assert_eq!(got, want);
    }

    #[test]
    fn debug_formats_csek_placeholder() -> anyhow::Result<()> {
        use crate::csek_test_helpers::{TEST_CSEK_KEY, assert_debug_omits_key};
        use crate::model_ext::KeyAes256;

        // Arrange
        let params = CommonObjectRequestParams::from(KeyAes256::new(&TEST_CSEK_KEY)?);
        let sha256 = params.encryption_key_sha256_bytes.clone();
        let ranges = vec![ReadRange::all()];
        let mut plain = OpenObjectRequest::default()
            .set_bucket("projects/_/buckets/test-bucket")
            .set_object("test-object")
            .set_generation(1)
            .set_if_generation_match(2)
            .set_if_generation_not_match(3)
            .set_if_metageneration_match(4)
            .set_if_metageneration_not_match(5);
        plain.ranges = ranges.clone();
        let encrypted = plain.clone().set_common_object_request_params(params);
        let expected_prefix = concat!(
            r#"OpenObjectRequest { bucket: "projects/_/buckets/test-bucket", "#,
            r#"object: "test-object", generation: 1, if_generation_match: Some(2), "#,
            r#"if_generation_not_match: Some(3), if_metageneration_match: Some(4), "#,
            r#"if_metageneration_not_match: Some(5), "#,
        );

        // Act & Assert
        assert_eq!(
            format!("{plain:?}"),
            format!("{expected_prefix}common_object_request_params: None, ranges: {ranges:?} }}")
        );

        assert_debug_omits_key(&encrypted);
        assert_eq!(
            format!("{encrypted:?}"),
            format!(
                r#"{expected_prefix}common_object_request_params: Some(CommonObjectRequestParams {{ encryption_algorithm: "AES256", encryption_key_bytes: "[censored]", encryption_key_sha256_bytes: {sha256:?} }}), ranges: {ranges:?} }}"#
            )
        );
        Ok(())
    }
}
