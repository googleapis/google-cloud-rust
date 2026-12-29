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

//! Extends [model][crate::model] with types that improve type safety and/or
//! ergonomics.

use crate::error::KeyAes256Error;
use base64::{Engine, prelude::BASE64_STANDARD};
use sha2::{Digest, Sha256};

mod open_object_request;
pub use open_object_request::OpenObjectRequest;

#[cfg(google_cloud_unstable_storage_bidi)]
mod open_appendable_object_request;
#[cfg(google_cloud_unstable_storage_bidi)]
#[cfg_attr(docsrs, doc(cfg(google_cloud_unstable_storage_bidi)))]
pub use open_appendable_object_request::OpenAppendableObjectRequest;

#[cfg(google_cloud_unstable_storage_bidi)]
mod reopen_appendable_object_request;
#[cfg(google_cloud_unstable_storage_bidi)]
#[cfg_attr(docsrs, doc(cfg(google_cloud_unstable_storage_bidi)))]
pub use reopen_appendable_object_request::ReopenAppendableObjectRequest;

#[cfg(google_cloud_unstable_storage_parallel_upload)]
mod parallel_upload;
#[cfg(google_cloud_unstable_storage_parallel_upload)]
#[cfg_attr(docsrs, doc(cfg(google_cloud_unstable_storage_parallel_upload)))]
pub use parallel_upload::{
    AbortSessionRequest, AbortSessionResponse, CreateObjectWriteSessionRequest,
    FinalizeSessionRequest, Segment, WriteSegmentRequest,
};

/// ObjectHighlights contains select metadata from a [crate::model::Object].
#[derive(Clone, Debug, Default, PartialEq)]
#[non_exhaustive]
pub struct ObjectHighlights {
    /// The content generation of this object. Used for object versioning.
    pub generation: i64,

    /// The version of the metadata for this generation of this
    /// object. Used for preconditions and for detecting changes in metadata. A
    /// metageneration number is only meaningful in the context of a particular
    /// generation of a particular object.
    pub metageneration: i64,

    /// Content-Length of the object data in bytes, matching [RFC 7230 §3.3.2].
    ///
    /// [rfc 7230 §3.3.2]: https://tools.ietf.org/html/rfc7230#section-3.3.2
    pub size: i64,

    /// Content-Encoding of the object data, matching [RFC 7231 §3.1.2.2].
    ///
    /// [rfc 7231 §3.1.2.2]: https://tools.ietf.org/html/rfc7231#section-3.1.2.2
    pub content_encoding: String,

    /// Hashes for the data part of this object. The checksums of the complete
    /// object regardless of data range. If the object is read in full, the
    /// client should compute one of these checksums over the read object and
    /// compare it against the value provided here.
    pub checksums: std::option::Option<crate::model::ObjectChecksums>,

    /// Storage class of the object.
    pub storage_class: String,

    /// Content-Language of the object data, matching [RFC 7231 §3.1.3.2].
    ///
    /// [rfc 7231 §3.1.3.2]: https://tools.ietf.org/html/rfc7231#section-3.1.3.2
    pub content_language: String,

    /// Content-Type of the object data, matching [RFC 7231 §3.1.1.5]. If an
    /// object is stored without a Content-Type, it is served as
    /// `application/octet-stream`.
    ///
    /// [rfc 7231 §3.1.1.5]: https://tools.ietf.org/html/rfc7231#section-3.1.1.5
    pub content_type: String,

    /// Content-Disposition of the object data, matching [RFC 6266].
    ///
    /// [rfc 6266]: https://tools.ietf.org/html/rfc6266
    pub content_disposition: String,

    /// The etag of the object.
    pub etag: String,

    /// User-provided metadata, in key/value pairs.
    ///
    /// Populated from `x-goog-meta-*` response headers; keys have the
    /// `x-goog-meta-` prefix stripped and are lowercased by the server.
    pub metadata: std::collections::HashMap<String, String>,
}

#[derive(Clone)]
/// KeyAes256 represents an AES-256 encryption key used with the
/// Customer-Supplied Encryption Keys (CSEK) feature.
///
/// This key must be exactly 32 bytes in length and should be provided in its
/// raw (unencoded) byte format.
///
/// [`Debug`][std::fmt::Debug] formats the key as `"[censored]"`.
/// [`Display`][std::fmt::Display] formats the key as standard Base64.
///
/// # Examples
///
/// Creating a `KeyAes256` instance from a valid byte slice:
/// ```
/// # use google_cloud_storage::{model_ext::KeyAes256, error::KeyAes256Error};
/// let raw_key_bytes: [u8; 32] = [0x42; 32]; // Example 32-byte key
/// let key_aes_256 = KeyAes256::new(&raw_key_bytes)?;
/// # Ok::<(), KeyAes256Error>(())
/// ```
///
/// Handling an error for an invalid key length:
/// ```
/// # use google_cloud_storage::{model_ext::KeyAes256, error::KeyAes256Error};
/// let invalid_key_bytes: &[u8] = b"too_short_key"; // Less than 32 bytes
/// let result = KeyAes256::new(invalid_key_bytes);
///
/// assert!(matches!(result, Err(KeyAes256Error::InvalidLength)));
/// ```
pub struct KeyAes256 {
    key: [u8; 32],
}

impl KeyAes256 {
    /// Attempts to create a new [KeyAes256].
    ///
    /// This conversion will succeed only if the input slice is exactly 32 bytes long.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_storage::{model_ext::KeyAes256, error::KeyAes256Error};
    /// let raw_key_bytes: [u8; 32] = [0x42; 32]; // Example 32-byte key
    /// let key_aes_256 = KeyAes256::new(&raw_key_bytes)?;
    /// # Ok::<(), KeyAes256Error>(())
    /// ```
    pub fn new(key: &[u8]) -> std::result::Result<Self, KeyAes256Error> {
        match key.len() {
            32 => Ok(Self {
                key: key[..32].try_into().unwrap(),
            }),
            _ => Err(KeyAes256Error::InvalidLength),
        }
    }
}

impl std::convert::From<KeyAes256> for crate::model::CommonObjectRequestParams {
    fn from(value: KeyAes256) -> Self {
        // sha2::digest::generic_array::GenericArray::<T, N>::as_slice is deprecated.
        // Our dependencies need to update to generic_array 1.x.
        // See https://github.com/RustCrypto/traits/issues/2036 for more info.
        #[allow(deprecated)]
        crate::model::CommonObjectRequestParams::new()
            .set_encryption_algorithm("AES256")
            .set_encryption_key_bytes(value.key.to_vec())
            .set_encryption_key_sha256_bytes(Sha256::digest(value.key).as_slice().to_owned())
    }
}

impl std::fmt::Debug for KeyAes256 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeyAes256")
            .field("key", &"[censored]")
            .finish()
    }
}

/// Formats the key as standard Base64.
///
/// [`Debug`][std::fmt::Debug] formats the key as `"[censored]"`.
impl std::fmt::Display for KeyAes256 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", BASE64_STANDARD.encode(self.key))
    }
}

/// Define read ranges for use with [ReadObject].
///
/// # Example: read the first 100 bytes of an object
/// ```
/// # use google_cloud_storage::client::Storage;
/// # use google_cloud_storage::model_ext::ReadRange;
/// # async fn sample(client: &Storage) -> anyhow::Result<()> {
/// let response = client
///     .read_object("projects/_/buckets/my-bucket", "my-object")
///     .set_read_range(ReadRange::head(100))
///     .send()
///     .await?;
/// println!("response details={response:?}");
/// # Ok(()) }
/// ```
///
/// Cloud Storage supports reading a portion of an object. These portions can
/// be specified as offsets from the beginning of the object, offsets from the
/// end of the object, or as ranges with a starting and ending bytes. This type
/// defines a type-safe interface to represent only valid ranges.
///
/// [ReadObject]: crate::builder::storage::ReadObject
#[derive(Clone, Debug, PartialEq)]
pub struct ReadRange(pub(crate) RequestedRange);

impl ReadRange {
    /// Returns a range representing all the bytes in the object.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_storage::client::Storage;
    /// # use google_cloud_storage::model_ext::ReadRange;
    /// # async fn sample(client: &Storage) -> anyhow::Result<()> {
    /// let response = client
    ///     .read_object("projects/_/buckets/my-bucket", "my-object")
    ///     .set_read_range(ReadRange::all())
    ///     .send()
    ///     .await?;
    /// println!("response details={response:?}");
    /// # Ok(()) }
    pub fn all() -> Self {
        Self::offset(0)
    }

    /// Returns a range representing the bytes starting at `offset`.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_storage::client::Storage;
    /// # use google_cloud_storage::model_ext::ReadRange;
    /// # async fn sample(client: &Storage) -> anyhow::Result<()> {
    /// let response = client
    ///     .read_object("projects/_/buckets/my-bucket", "my-object")
    ///     .set_read_range(ReadRange::offset(1_000_000))
    ///     .send()
    ///     .await?;
    /// println!("response details={response:?}");
    /// # Ok(()) }
    pub fn offset(offset: u64) -> Self {
        Self(RequestedRange::Offset(offset))
    }

    /// Returns a range representing the last `count` bytes of the object.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_storage::client::Storage;
    /// # use google_cloud_storage::model_ext::ReadRange;
    /// # async fn sample(client: &Storage) -> anyhow::Result<()> {
    /// let response = client
    ///     .read_object("projects/_/buckets/my-bucket", "my-object")
    ///     .set_read_range(ReadRange::tail(100))
    ///     .send()
    ///     .await?;
    /// println!("response details={response:?}");
    /// # Ok(()) }
    pub fn tail(count: u64) -> Self {
        Self(RequestedRange::Tail(count))
    }

    /// Returns a range representing the first `count` bytes of the object.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_storage::client::Storage;
    /// # use google_cloud_storage::model_ext::ReadRange;
    /// # async fn sample(client: &Storage) -> anyhow::Result<()> {
    /// let response = client
    ///     .read_object("projects/_/buckets/my-bucket", "my-object")
    ///     .set_read_range(ReadRange::head(100))
    ///     .send()
    ///     .await?;
    /// println!("response details={response:?}");
    /// # Ok(()) }
    pub fn head(count: u64) -> Self {
        Self::segment(0, count)
    }

    /// Returns a range representing the `count` bytes starting at `offset`.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_storage::client::Storage;
    /// # use google_cloud_storage::model_ext::ReadRange;
    /// # async fn sample(client: &Storage) -> anyhow::Result<()> {
    /// let response = client
    ///     .read_object("projects/_/buckets/my-bucket", "my-object")
    ///     .set_read_range(ReadRange::segment(1_000_000, 1_000))
    ///     .send()
    ///     .await?;
    /// println!("response details={response:?}");
    /// # Ok(()) }
    pub fn segment(offset: u64, count: u64) -> Self {
        Self(RequestedRange::Segment {
            offset,
            limit: count,
        })
    }
}

impl crate::model::ReadObjectRequest {
    pub(crate) fn with_range(&mut self, range: ReadRange) {
        // The limit for GCS objects is (currently) 5TiB, and the gRPC protocol
        // uses i64 for the offset and limit. Clamping the values to the
        // `[0, i64::MAX]`` range is safe, in that it does not lose any
        // functionality.
        match range.0 {
            RequestedRange::Offset(o) => {
                self.read_offset = o.clamp(0, i64::MAX as u64) as i64;
                self.read_limit = 0;
            }
            RequestedRange::Tail(t) => {
                // Yes, -i64::MAX is different from i64::MIN, but both are
                // safe in this context.
                self.read_offset = -(t.clamp(0, i64::MAX as u64) as i64);
                self.read_limit = 0;
            }
            RequestedRange::Segment { offset, limit } => {
                self.read_offset = offset.clamp(0, i64::MAX as u64) as i64;
                self.read_limit = limit.clamp(0, i64::MAX as u64) as i64;
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum RequestedRange {
    Offset(u64),
    Tail(u64),
    Segment { offset: u64, limit: u64 },
}

/// Formats a [`CommonObjectRequestParams`][crate::model::CommonObjectRequestParams]
/// with `"[censored]"` for the encryption key bytes.
pub(crate) struct DebugCommonObjectRequestParams<'a>(
    pub(crate) &'a crate::model::CommonObjectRequestParams,
);

impl std::fmt::Debug for DebugCommonObjectRequestParams<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let crate::model::CommonObjectRequestParams {
            encryption_algorithm,
            encryption_key_bytes: _,
            encryption_key_sha256_bytes,
            _unknown_fields,
        } = self.0;
        let mut debug_struct = f.debug_struct("CommonObjectRequestParams");
        debug_struct
            .field("encryption_algorithm", encryption_algorithm)
            .field("encryption_key_bytes", &"[censored]")
            .field("encryption_key_sha256_bytes", encryption_key_sha256_bytes);
        if !_unknown_fields.is_empty() {
            debug_struct.field("_unknown_fields", _unknown_fields);
        }
        debug_struct.finish()
    }
}

/// Wraps optional request parameters so [`Debug`][std::fmt::Debug] formats the
/// encryption key bytes as `"[censored]"`.
pub(crate) fn debug_common_object_request_params(
    params: &Option<crate::model::CommonObjectRequestParams>,
) -> Option<DebugCommonObjectRequestParams<'_>> {
    params.as_ref().map(DebugCommonObjectRequestParams)
}

/// Formats a proto `CommonObjectRequestParams` with `"[censored]"` for its
/// encryption key bytes.
pub(crate) struct DebugProtoCommonObjectRequestParams<'a>(
    pub(crate) &'a crate::google::storage::v2::CommonObjectRequestParams,
);

impl std::fmt::Debug for DebugProtoCommonObjectRequestParams<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let crate::google::storage::v2::CommonObjectRequestParams {
            encryption_algorithm,
            encryption_key_bytes: _,
            encryption_key_sha256_bytes,
        } = self.0;
        f.debug_struct("CommonObjectRequestParams")
            .field("encryption_algorithm", encryption_algorithm)
            .field("encryption_key_bytes", &"[censored]")
            .field("encryption_key_sha256_bytes", encryption_key_sha256_bytes)
            .finish()
    }
}

/// Wraps optional proto request parameters so [`Debug`][std::fmt::Debug]
/// formats the encryption key bytes as `"[censored]"`.
pub(crate) fn debug_proto_common_object_request_params(
    params: &Option<crate::google::storage::v2::CommonObjectRequestParams>,
) -> Option<DebugProtoCommonObjectRequestParams<'_>> {
    params.as_ref().map(DebugProtoCommonObjectRequestParams)
}

/// Formats a [`ReadObjectRequest`][crate::model::ReadObjectRequest] with
/// `"[censored]"` for its encryption key bytes.
pub(crate) struct DebugReadObjectRequest<'a>(pub(crate) &'a crate::model::ReadObjectRequest);

impl std::fmt::Debug for DebugReadObjectRequest<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let crate::model::ReadObjectRequest {
            bucket,
            object,
            generation,
            read_offset,
            read_limit,
            if_generation_match,
            if_generation_not_match,
            if_metageneration_match,
            if_metageneration_not_match,
            common_object_request_params,
            read_mask,
            _unknown_fields,
        } = self.0;
        let mut debug_struct = f.debug_struct("ReadObjectRequest");
        debug_struct
            .field("bucket", bucket)
            .field("object", object)
            .field("generation", generation)
            .field("read_offset", read_offset)
            .field("read_limit", read_limit)
            .field("if_generation_match", if_generation_match)
            .field("if_generation_not_match", if_generation_not_match)
            .field("if_metageneration_match", if_metageneration_match)
            .field("if_metageneration_not_match", if_metageneration_not_match)
            .field(
                "common_object_request_params",
                &debug_common_object_request_params(common_object_request_params),
            )
            .field("read_mask", read_mask);
        if !_unknown_fields.is_empty() {
            debug_struct.field("_unknown_fields", _unknown_fields);
        }
        debug_struct.finish()
    }
}

/// Represents the parameters of a [WriteObject] request.
///
/// This type is only used in mocks of the `Storage` client.
///
/// [WriteObject]: crate::builder::storage::WriteObject
#[derive(PartialEq)]
#[non_exhaustive]
#[allow(dead_code)]
pub struct WriteObjectRequest {
    /// The object attributes and pre-conditions for the write operation.
    pub spec: crate::model::WriteObjectSpec,
    /// Additional request parameters that are not part of the object attributes.
    pub params: Option<crate::model::CommonObjectRequestParams>,
    /// Whether to precompute checksums for unbuffered resumable uploads.
    pub checksum_precomputation: bool,
}

impl std::fmt::Debug for WriteObjectRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            spec,
            params,
            checksum_precomputation,
        } = self;
        f.debug_struct("WriteObjectRequest")
            .field("spec", spec)
            .field("params", &debug_common_object_request_params(params))
            .field("checksum_precomputation", checksum_precomputation)
            .finish()
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::csek_test_helpers::{TEST_CSEK_KEY, assert_debug_omits_key, assert_key_absent};
    use crate::model::{CommonObjectRequestParams, ReadObjectRequest};
    use base64::{Engine, prelude::BASE64_STANDARD};
    use test_case::test_case;

    type Result = anyhow::Result<()>;

    /// This is used by the request builder tests.
    pub(crate) fn create_key_helper() -> (Vec<u8>, String, Vec<u8>, String) {
        // Make a 32-byte key.
        let key = vec![b'a'; 32];
        let key_base64 = BASE64_STANDARD.encode(key.clone());

        let key_sha256 = Sha256::digest(key.clone());
        let key_sha256_base64 = BASE64_STANDARD.encode(key_sha256);
        (key, key_base64, key_sha256.to_vec(), key_sha256_base64)
    }

    #[test]
    // This tests converting to KeyAes256 from some different types
    // that can get converted to &[u8].
    fn test_key_aes_256() -> Result {
        let v_slice: &[u8] = &[b'c'; 32];
        KeyAes256::new(v_slice)?;

        let v_vec: Vec<u8> = vec![b'a'; 32];
        KeyAes256::new(&v_vec)?;

        let v_array: [u8; 32] = [b'a'; 32];
        KeyAes256::new(&v_array)?;

        let v_bytes: bytes::Bytes = bytes::Bytes::copy_from_slice(&v_array);
        KeyAes256::new(&v_bytes)?;

        Ok(())
    }

    #[test_case(&[b'a'; 0]; "no bytes")]
    #[test_case(&[b'a'; 1]; "not enough bytes")]
    #[test_case(&[b'a'; 33]; "too many bytes")]
    fn test_key_aes_256_err(input: &[u8]) {
        KeyAes256::new(input).unwrap_err();
    }

    #[test]
    fn test_key_aes_256_to_control_model_object() -> Result {
        let (key, _, key_sha256, _) = create_key_helper();
        let key_aes_256 = KeyAes256::new(&key)?;
        let params = crate::model::CommonObjectRequestParams::from(key_aes_256);
        assert_eq!(params.encryption_algorithm, "AES256");
        assert_eq!(params.encryption_key_bytes, key);
        assert_eq!(params.encryption_key_sha256_bytes, key_sha256);
        Ok(())
    }

    #[test_case(100, 100)]
    #[test_case(u64::MAX, i64::MAX)]
    #[test_case(0, 0)]
    fn apply_offset(input: u64, want: i64) {
        let range = ReadRange::offset(input);
        let mut request = ReadObjectRequest::new();
        request.with_range(range);
        assert_eq!(request.read_offset, want);
        assert_eq!(request.read_limit, 0);
    }

    #[test_case(100, 100)]
    #[test_case(u64::MAX, i64::MAX)]
    #[test_case(0, 0)]
    fn apply_head(input: u64, want: i64) {
        let range = ReadRange::head(input);
        let mut request = ReadObjectRequest::new();
        request.with_range(range);
        assert_eq!(request.read_offset, 0);
        assert_eq!(request.read_limit, want);
    }

    #[test_case(100, -100)]
    #[test_case(u64::MAX, -i64::MAX)]
    #[test_case(0, 0)]
    fn apply_tail(input: u64, want: i64) {
        let range = ReadRange::tail(input);
        let mut request = ReadObjectRequest::new();
        request.with_range(range);
        assert_eq!(request.read_offset, want);
        assert_eq!(request.read_limit, 0);
    }

    #[test_case(100, 100)]
    #[test_case(u64::MAX, i64::MAX)]
    #[test_case(0, 0)]
    fn apply_segment_offset(input: u64, want: i64) {
        let range = ReadRange::segment(input, 2000);
        let mut request = ReadObjectRequest::new();
        request.with_range(range);
        assert_eq!(request.read_offset, want);
        assert_eq!(request.read_limit, 2000);
    }

    #[test_case(100, 100)]
    #[test_case(u64::MAX, i64::MAX)]
    #[test_case(0, 0)]
    fn apply_segment_limit(input: u64, want: i64) {
        let range = ReadRange::segment(1000, input);
        let mut request = ReadObjectRequest::new();
        request.with_range(range);
        assert_eq!(request.read_offset, 1000);
        assert_eq!(request.read_limit, want);
    }

    #[test_case(ReadRange::tail(5), -5, 0; "tail clears limit")]
    #[test_case(ReadRange::offset(5), 5, 0; "offset clears limit")]
    #[test_case(ReadRange::all(), 0, 0; "all clears limit")]
    fn overwrite_segment_range(second: ReadRange, want_offset: i64, want_limit: i64) {
        let mut request = ReadObjectRequest::new();
        request.with_range(ReadRange::segment(10, 20));
        request.with_range(second);
        assert_eq!(request.read_offset, want_offset);
        assert_eq!(request.read_limit, want_limit);
    }

    #[test]
    fn test_key_aes_256_display() -> Result {
        let (key, key_base64, _, _) = create_key_helper();
        let key_aes_256 = KeyAes256::new(&key)?;
        assert_eq!(key_aes_256.to_string(), key_base64);
        Ok(())
    }

    #[test]
    fn test_key_aes_256_debug_format() -> Result {
        // Arrange
        let key_base64 = BASE64_STANDARD.encode(TEST_CSEK_KEY);
        let key = KeyAes256::new(&TEST_CSEK_KEY)?;

        // Act
        let compact = format!("{key:?}");
        let pretty = format!("{key:#?}");

        // Assert
        assert_eq!(compact, "KeyAes256 { key: \"[censored]\" }");
        assert_eq!(pretty, "KeyAes256 {\n    key: \"[censored]\",\n}");
        assert_key_absent(&compact);
        assert_key_absent(&pretty);
        assert_eq!(key.to_string(), key_base64);
        Ok(())
    }

    #[test]
    fn test_write_object_request_debug_format() -> Result {
        // Arrange
        let spec = crate::model::WriteObjectSpec::new().set_resource(
            crate::model::Object::new()
                .set_bucket("projects/_/buckets/test-bucket")
                .set_name("test-object"),
        );
        let params = CommonObjectRequestParams::from(KeyAes256::new(&TEST_CSEK_KEY)?);
        let sha256 = params.encryption_key_sha256_bytes.clone();
        let without_params = WriteObjectRequest {
            spec: spec.clone(),
            params: None,
            checksum_precomputation: false,
        };
        let with_params = WriteObjectRequest {
            spec: spec.clone(),
            params: Some(params),
            checksum_precomputation: true,
        };

        // Act & Assert
        assert_eq!(
            format!("{without_params:?}"),
            format!(
                "WriteObjectRequest {{ spec: {spec:?}, params: None, checksum_precomputation: false }}"
            )
        );

        assert_debug_omits_key(&with_params);
        assert_eq!(
            format!("{with_params:?}"),
            format!(
                r#"WriteObjectRequest {{ spec: {spec:?}, params: Some(CommonObjectRequestParams {{ encryption_algorithm: "AES256", encryption_key_bytes: "[censored]", encryption_key_sha256_bytes: {sha256:?} }}), checksum_precomputation: true }}"#
            )
        );
        Ok(())
    }

    #[test]
    fn test_read_object_request_debug_format() -> Result {
        // Arrange
        let params = CommonObjectRequestParams::from(KeyAes256::new(&TEST_CSEK_KEY)?);
        let plain_req = ReadObjectRequest::new()
            .set_bucket("projects/_/buckets/test-bucket")
            .set_object("test-object")
            .set_generation(1)
            .set_read_offset(2)
            .set_read_limit(3)
            .set_if_generation_match(4)
            .set_if_generation_not_match(5)
            .set_if_metageneration_match(6)
            .set_if_metageneration_not_match(7)
            .set_read_mask(wkt::FieldMask::default().set_paths(["name"]));
        let encrypted_req = plain_req.clone().set_common_object_request_params(params);
        let mut expected_req = encrypted_req.clone();
        expected_req
            .common_object_request_params
            .as_mut()
            .expect("common_object_request_params should be set")
            .encryption_key_bytes = bytes::Bytes::new();

        // Act & Assert
        assert_eq!(
            format!("{:?}", DebugReadObjectRequest(&plain_req)),
            format!("{plain_req:?}")
        );
        assert_eq!(
            format!("{:#?}", DebugReadObjectRequest(&plain_req)),
            format!("{plain_req:#?}")
        );

        let formatted = DebugReadObjectRequest(&encrypted_req);
        assert_debug_omits_key(&formatted);
        assert_eq!(
            format!("{formatted:?}"),
            format!("{expected_req:?}").replace(
                "encryption_key_bytes: b\"\"",
                "encryption_key_bytes: \"[censored]\""
            )
        );
        assert_eq!(
            format!("{formatted:#?}"),
            format!("{expected_req:#?}").replace(
                "encryption_key_bytes: b\"\"",
                "encryption_key_bytes: \"[censored]\""
            )
        );
        Ok(())
    }

    #[test]
    fn test_debug_proto_common_object_request_params_debug() -> Result {
        // Arrange
        let sha256 = bytes::Bytes::copy_from_slice(Sha256::digest(TEST_CSEK_KEY).as_slice());
        let proto_params = crate::google::storage::v2::CommonObjectRequestParams {
            encryption_algorithm: "AES256".to_string(),
            encryption_key_bytes: bytes::Bytes::copy_from_slice(&TEST_CSEK_KEY),
            encryption_key_sha256_bytes: sha256.clone(),
        };

        // Act & Assert: `None` formats cleanly without a placeholder.
        let none = format!("{:?}", debug_proto_common_object_request_params(&None));
        assert_eq!(none, "None");

        // Act & Assert: `Some` formats key bytes as a placeholder while keeping other fields.
        let some = Some(proto_params);
        let wrapped = debug_proto_common_object_request_params(&some);
        assert_debug_omits_key(&wrapped);
        let compact = format!("{wrapped:?}");
        assert!(
            compact.contains("encryption_algorithm: \"AES256\""),
            "{compact}"
        );
        assert!(
            compact.contains(&format!("encryption_key_sha256_bytes: {sha256:?}")),
            "{compact}"
        );
        Ok(())
    }

    #[test]
    fn test_debug_format_includes_unknown_fields() -> Result {
        // Arrange
        let key_b64 = BASE64_STANDARD.encode(TEST_CSEK_KEY);
        let params: CommonObjectRequestParams = serde_json::from_value(serde_json::json!({
            "encryptionAlgorithm": "AES256",
            "encryptionKeyBytes": key_b64,
            "extraParamField": "extra-param-value",
        }))?;
        assert_eq!(params.encryption_key_bytes, TEST_CSEK_KEY.as_slice());
        let req: ReadObjectRequest = serde_json::from_value(serde_json::json!({
            "bucket": "projects/_/buckets/test-bucket",
            "object": "test-object",
            "commonObjectRequestParams": {
                "encryptionAlgorithm": "AES256",
                "encryptionKeyBytes": key_b64,
            },
            "extraRequestField": "extra-request-value",
        }))?;
        assert_eq!(
            req.common_object_request_params
                .as_ref()
                .expect("common_object_request_params should be set")
                .encryption_key_bytes,
            TEST_CSEK_KEY.as_slice()
        );

        // Act & Assert
        let formatted_params = DebugCommonObjectRequestParams(&params);
        assert_debug_omits_key(&formatted_params);
        let params_debug = format!("{formatted_params:?}");
        assert!(params_debug.contains("_unknown_fields"), "{params_debug}");
        assert!(params_debug.contains("extraParamField"), "{params_debug}");
        assert!(params_debug.contains("extra-param-value"), "{params_debug}");

        let formatted_req = DebugReadObjectRequest(&req);
        assert_debug_omits_key(&formatted_req);
        let req_debug = format!("{formatted_req:?}");
        assert!(req_debug.contains("_unknown_fields"), "{req_debug}");
        assert!(req_debug.contains("extraRequestField"), "{req_debug}");
        assert!(req_debug.contains("extra-request-value"), "{req_debug}");
        Ok(())
    }
}
