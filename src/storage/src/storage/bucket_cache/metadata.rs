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

//! Pure bucket metadata types, normalization, 404 matching, and cooldown jitter.

use google_cloud_gax::error::Error;
use google_cloud_gax::error::rpc::Code;
use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::sync::LazyLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// Lower bound for jittered cooldowns, in milliseconds.
const COOLDOWN_MIN_MS: u64 = 10_000;

/// Inclusive span (`max - min`) for jittered cooldowns, in milliseconds.
const COOLDOWN_SPAN_MS: u64 = 20_000;

/// Normalized location used for dual-region, multi-region, and fallback entries.
const GLOBAL_LOCATION: &str = "global";

/// Raw bucket fields returned by a metadata fetcher.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct FetchedBucket {
    /// Owning project number, or a v2 `projects/{number}` resource string.
    pub(crate) project_number: Option<String>,
    /// Raw bucket location from GCS metadata (for example `"US-EAST1"`).
    pub(crate) location: String,
    /// Raw bucket location type from GCS metadata (for example `"region"`).
    pub(crate) location_type: String,
}

/// Normalized bucket metadata cached for telemetry attribution.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct BucketInfo {
    /// Owning project number, or `None` when callers should use `projects/_`.
    pub(crate) project_number: Option<String>,
    /// Normalized lowercase location or `"global"`.
    pub(crate) location: String,
}

impl BucketInfo {
    /// Converts raw `GetBucket` metadata into normalized [`BucketInfo`].
    pub(super) fn from_fetched(fetched: FetchedBucket) -> Self {
        Self {
            project_number: normalize_project_number(fetched.project_number.as_deref()),
            location: normalize_location(&fetched.location_type, &fetched.location),
        }
    }

    /// Returns the fallback metadata used for permanent client-default `403`s.
    pub(super) fn permanent_fallback() -> Self {
        Self {
            project_number: None,
            location: GLOBAL_LOCATION.to_string(),
        }
    }

    /// Returns the project path segment (`"{number}"` or `"_"`).
    pub(crate) fn project_segment(&self) -> &str {
        self.project_number.as_deref().unwrap_or("_")
    }
}

/// Parses a GCS bucket ID from a `projects/_/buckets/{id}` resource name.
///
/// Delegates to [`crate::storage::client::bucket_id`] so prefix and
/// path-segment checks match request URL construction.
pub(super) fn parse_bucket_id(raw: &str) -> Option<&str> {
    crate::storage::client::bucket_id(raw).ok()
}

/// Normalizes GCS bucket `location_type` and `location` into a telemetry region.
///
/// Regional and Rapid zonal buckets (`"region"` or `"zone"`, ASCII
/// case-insensitive) with a non-empty location lowercase the location directly
/// without splitting on `'-'`, preserving multi-segment TPC regions such as
/// `"u-france-east1"`. Dual-region, multi-region, and empty or unknown values
/// map to `"global"`.
fn normalize_location(location_type: &str, location: &str) -> String {
    if (location_type.eq_ignore_ascii_case("region") || location_type.eq_ignore_ascii_case("zone"))
        && !location.is_empty()
    {
        location.to_ascii_lowercase()
    } else {
        GLOBAL_LOCATION.to_string()
    }
}

/// Normalizes a raw `project_number` field.
///
/// Missing, empty, zero, non-numeric, and malformed values map to `None` so
/// callers fall back to `projects/_`.
fn normalize_project_number(raw: Option<&str>) -> Option<String> {
    let raw = raw?;
    let id = raw.strip_prefix("projects/").unwrap_or(raw);
    if id.is_empty() || !id.bytes().all(|b| b.is_ascii_digit()) || id.bytes().all(|b| b == b'0') {
        return None;
    }
    Some(id.to_string())
}

/// Reports whether a foreground GCS error indicates that the bucket itself was
/// not found (as opposed to an object not found).
pub(super) fn is_bucket_not_found(err: &Error) -> bool {
    let is_not_found = err.http_status_code() == Some(404)
        || err.status().is_some_and(|s| s.code == Code::NotFound);
    if !is_not_found {
        return false;
    }

    let message = match err
        .status()
        .map(|s| s.message.as_str())
        .filter(|m| !m.is_empty())
    {
        Some(msg) => std::borrow::Cow::Borrowed(msg),
        None => match err.http_payload() {
            Some(payload) => String::from_utf8_lossy(payload),
            None => return false,
        },
    };

    let lower = message.trim().to_ascii_lowercase();
    // GCS object-not-found errors start with "No such object: " and bucket
    // names cannot contain spaces or colons, so object errors never match
    // even when the object name contains bucket-error phrases.
    if lower.contains("no such object:") {
        return false;
    }
    if lower.contains("bucket not found")
        || lower.contains("bucket does not exist")
        || (lower.contains("but bucket ")
            && lower.contains(" does not exist or was created in a different location"))
    {
        return true;
    }
    let trimmed = lower.trim_end_matches('.');
    trimmed.starts_with("bucket ")
        && (trimmed.ends_with(" not found") || trimmed.ends_with(" does not exist"))
}

/// Returns a jittered cooldown duration in `10..=30s` using `std` SipHash.
pub(super) fn jittered_cooldown() -> Duration {
    static HASHER_STATE: LazyLock<RandomState> = LazyLock::new(RandomState::new);
    static COUNTER: AtomicU64 = AtomicU64::new(1);
    let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
    let offset_ms = HASHER_STATE.hash_one(seq) % (COOLDOWN_SPAN_MS + 1);
    Duration::from_millis(COOLDOWN_MIN_MS + offset_ms)
}

#[cfg(test)]
pub(super) fn sample_fetched(
    project: Option<&str>,
    location: &str,
    location_type: &str,
) -> FetchedBucket {
    FetchedBucket {
        project_number: project.map(str::to_owned),
        location: location.to_string(),
        location_type: location_type.to_string(),
    }
}

#[cfg(test)]
pub(super) fn grpc_error(code: Code, message: &str) -> Error {
    Error::service(
        google_cloud_gax::error::rpc::Status::default()
            .set_code(code)
            .set_message(message),
    )
}

#[cfg(test)]
pub(super) fn http_error(code: u16, body: &'static str) -> Error {
    Error::http(
        code,
        http::HeaderMap::new(),
        bytes::Bytes::from_static(body.as_bytes()),
    )
}

#[cfg(test)]
pub(super) fn service_http_error(code: Code, http_code: u16, message: &str) -> Error {
    Error::service_with_http_metadata(
        google_cloud_gax::error::rpc::Status::default()
            .set_code(code)
            .set_message(message),
        Some(http_code),
        None,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use test_case::test_case;

    #[test_case("projects/_/buckets/my-bucket", Some("my-bucket"); "valid standard bucket")]
    #[test_case("projects/_/buckets/a.b_c-1", Some("a.b_c-1"); "valid punctuation")]
    #[test_case("projects/_/buckets/", None; "empty bucket id")]
    #[test_case("projects/_/buckets/.", None; "single dot segment")]
    #[test_case("projects/_/buckets/..", None; "double dot segment")]
    #[test_case("projects/_/buckets/my-bucket/extra", None; "nested slash")]
    #[test_case("projects/_/buckets/my-bucket/", None; "trailing slash")]
    #[test_case("projects/123456/buckets/my-bucket", None; "numeric project prefix rejected")]
    #[test_case("projects/my-project/buckets/my-bucket", None; "named project prefix rejected")]
    #[test_case("my-bucket", None; "bare bucket name")]
    #[test_case("", None; "empty input")]
    #[test_case("//storage.googleapis.com/projects/_/buckets/my-bucket", None; "full resource url")]
    fn test_parse_bucket_id(raw: &str, want: Option<&str>) {
        // Act & Assert.
        assert_eq!(parse_bucket_id(raw), want);
    }

    #[test_case("region", "US-EAST1", "us-east1"; "region uppercase")]
    #[test_case("REGION", "us-central1", "us-central1"; "region type uppercase")]
    #[test_case("zone", "US-EAST1", "us-east1"; "rapid zone uppercase")]
    #[test_case("Zone", "us-west1", "us-west1"; "rapid zone mixed case")]
    #[test_case("region", "u-france-east1", "u-france-east1"; "tpc three segment lowercase")]
    #[test_case("region", "U-FRANCE-EAST1", "u-france-east1"; "tpc three segment uppercase")]
    #[test_case("zone", "u-example-central1", "u-example-central1"; "tpc zonal region")]
    #[test_case("dual-region", "NAM4", "global"; "dual region maps to global")]
    #[test_case("multi-region", "US", "global"; "multi region maps to global")]
    #[test_case("MULTI-REGION", "EU", "global"; "multi region uppercase maps to global")]
    #[test_case("region", "", "global"; "region with empty location")]
    #[test_case("zone", "", "global"; "zone with empty location")]
    #[test_case("", "us-east1", "global"; "empty location type")]
    #[test_case("unknown", "us-east1", "global"; "unknown location type")]
    fn test_normalize_location(location_type: &str, location: &str, want: &str) {
        // Act & Assert.
        assert_eq!(normalize_location(location_type, location), want);
    }

    #[test_case(Some("123456"), Some("123456"), "123456"; "numeric project number")]
    #[test_case(Some("projects/123456"), Some("123456"), "123456"; "v2 project resource")]
    #[test_case(None, None, "_"; "missing project number")]
    #[test_case(Some(""), None, "_"; "empty project number")]
    #[test_case(Some("0"), None, "_"; "zero project number")]
    #[test_case(Some("_"), None, "_"; "wildcard project number")]
    #[test_case(Some("projects/0"), None, "_"; "v2 zero project number")]
    #[test_case(Some("projects/_"), None, "_"; "v2 wildcard project number")]
    #[test_case(Some("projects/"), None, "_"; "v2 empty project number")]
    #[test_case(Some("projects/123/extra"), None, "_"; "v2 trailing slash segment")]
    #[test_case(Some("projects/my-project"), None, "_"; "non numeric project id")]
    #[test_case(Some("00"), None, "_"; "all zero digits")]
    #[test_case(Some(" 12 "), None, "_"; "whitespace padded digits")]
    fn test_bucket_info_project_number_normalization(
        raw: Option<&str>,
        want_project: Option<&str>,
        want_segment: &str,
    ) {
        // Arrange & Act.
        let info = BucketInfo::from_fetched(sample_fetched(raw, "US-EAST1", "region"));

        // Assert.
        assert_eq!(info.project_number.as_deref(), want_project);
        assert_eq!(info.project_segment(), want_segment);
        assert_eq!(info.location, "us-east1");
    }

    #[test]
    fn test_permanent_fallback_info() {
        // Act.
        let info = BucketInfo::permanent_fallback();

        // Assert.
        assert_eq!(info.project_number, None);
        assert_eq!(info.project_segment(), "_");
        assert_eq!(info.location, "global");
    }

    const REGIONAL_ENDPOINT_404: &str = concat!(
        "Request specified endpoint location us-east1, ",
        "but bucket prod-logs does not exist or was created in a different location.",
    );

    #[test_case(
        grpc_error(Code::NotFound, "Bucket not found: projects/_/buckets/b"),
        true;
        "grpc arm 1 bucket not found"
    )]
    #[test_case(
        http_error(404, "Bucket not found"),
        true;
        "http plain text arm 1 bucket not found"
    )]
    #[test_case(
        grpc_error(Code::NotFound, "The specified bucket does not exist."),
        true;
        "grpc arm 2 bucket does not exist"
    )]
    #[test_case(
        service_http_error(Code::Unknown, 404, "The specified bucket does not exist."),
        true;
        "json v1 unknown code 404 bucket does not exist"
    )]
    #[test_case(
        http_error(404, "The specified bucket does not exist."),
        true;
        "http plain text payload arm 2 bucket does not exist"
    )]
    #[test_case(
        service_http_error(Code::Unknown, 404, REGIONAL_ENDPOINT_404),
        true;
        "json v1 regional endpoint bucket not found"
    )]
    #[test_case(
        grpc_error(Code::NotFound, REGIONAL_ENDPOINT_404),
        true;
        "grpc regional endpoint bucket not found"
    )]
    #[test_case(
        http_error(404, REGIONAL_ENDPOINT_404),
        true;
        "http plain text regional endpoint bucket not found"
    )]
    #[test_case(
        grpc_error(Code::NotFound, "Bucket prod-logs not found"),
        true;
        "grpc arm 3 bucket name not found"
    )]
    #[test_case(
        service_http_error(Code::NotFound, 404, "Bucket prod-logs not found."),
        true;
        "service http arm 3 trailing period"
    )]
    #[test_case(
        service_http_error(Code::Unknown, 404, "Bucket 'prod-logs' not found"),
        true;
        "json v1 unknown code 404 quoted bucket name"
    )]
    #[test_case(
        http_error(404, "  Bucket prod-logs not found  "),
        true;
        "http arm 3 trimmed whitespace"
    )]
    #[test_case(
        grpc_error(Code::NotFound, "Bucket prod-logs does not exist."),
        true;
        "grpc arm 3 bucket name does not exist"
    )]
    #[test_case(
        service_http_error(Code::Unknown, 404, "Bucket 'prod-logs' does not exist."),
        true;
        "json v1 arm 3 quoted bucket name does not exist"
    )]
    #[test_case(
        grpc_error(Code::NotFound, "No such object: my-bucket/not found"),
        false;
        "object 404 with not found suffix must not match"
    )]
    #[test_case(
        grpc_error(Code::NotFound, "No such object: my-bucket/logs/bucket not found"),
        false;
        "object 404 with bucket not found in object name must not match"
    )]
    #[test_case(
        grpc_error(Code::NotFound, "No such object: my-bucket/logs/bucket does not exist"),
        false;
        "object 404 with bucket does not exist in object name must not match"
    )]
    #[test_case(
        service_http_error(
            Code::Unknown,
            404,
            "No such object: my-bucket/logs/bucket not found",
        ),
        false;
        "json v1 object 404 with bucket not found in object name must not match"
    )]
    #[test_case(
        http_error(404, "No such object: my-bucket/logs/bucket not found"),
        false;
        "http plain text object 404 with bucket not found in object name must not match"
    )]
    #[test_case(
        service_http_error(
            Code::Unknown,
            404,
            "No such object: my-bucket/logs/bucket does not exist",
        ),
        false;
        "json v1 object 404 with bucket does not exist in object name must not match"
    )]
    #[test_case(
        http_error(404, "No such object: my-bucket/not found"),
        false;
        "http object 404 with not found suffix must not match"
    )]
    #[test_case(
        grpc_error(Code::NotFound, "No such object: my-bucket/file.txt"),
        false;
        "standard object 404"
    )]
    #[test_case(
        service_http_error(Code::Unknown, 404, "The requested upload was not found."),
        false;
        "non bucket upload 404 ignored"
    )]
    #[test_case(
        grpc_error(Code::NotFound, "The specified key does not exist."),
        false;
        "non bucket key 404 ignored"
    )]
    #[test_case(
        http_error(404, "Object not found"),
        false;
        "plain object not found ignored"
    )]
    #[test_case(
        grpc_error(Code::NotFound, "BucketEncryptionKeyMetadata does not exist"),
        false;
        "bucket prefix without space ignored"
    )]
    #[test_case(
        grpc_error(Code::NotFound, ""),
        false;
        "empty not found message"
    )]
    #[test_case(
        grpc_error(Code::PermissionDenied, "Bucket not found"),
        false;
        "non 404 permission denied ignored"
    )]
    #[test_case(
        http_error(500, "The specified bucket does not exist."),
        false;
        "non 404 http 500 ignored"
    )]
    #[test_case(
        Error::timeout("deadline exceeded"),
        false;
        "timeout error ignored"
    )]
    fn test_is_bucket_not_found(err: Error, want: bool) {
        // Act & Assert.
        assert_eq!(is_bucket_not_found(&err), want);
    }

    #[test]
    fn test_jittered_cooldown_bounds_and_variance() {
        // Arrange.
        let min = Duration::from_secs(10);
        let max = Duration::from_secs(30);
        let mut seen = HashSet::new();
        let mut min_seen = Duration::MAX;
        let mut max_seen = Duration::ZERO;

        // Act.
        for _ in 0..200 {
            let d = jittered_cooldown();
            assert!(d >= min && d <= max, "out of bounds: {d:?}");
            min_seen = min_seen.min(d);
            max_seen = max_seen.max(d);
            seen.insert(d);
        }

        // Assert.
        assert!(
            seen.len() > 10,
            "expected jitter variance across samples, got {seen:?}"
        );
        assert!(
            max_seen - min_seen > Duration::from_secs(10),
            "expected jitter spread > 10s, got {min_seen:?}..={max_seen:?}"
        );
    }
}
