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

//! An attempt interceptor that maintains the attempt counter suffix in `x-goog-spanner-request-id` headers.

use crate::request_id::REQUEST_ID_BUFFER_CAPACITY;
use gaxi::attempt_interceptor::AttemptInterceptor;
use google_cloud_gax::options::RequestOptions;
use google_cloud_gax::options::internal::RequestOptionsExt;
use http::HeaderMap;
use http::header::{Entry, HeaderName, HeaderValue};
use std::io::Write as _;

pub(crate) static REQUEST_ID_HEADER: HeaderName =
    HeaderName::from_static("x-goog-spanner-request-id");

/// Maximum number of decimal ASCII digits in a `u32` attempt counter (`4_294_967_295`).
const MAX_ATTEMPT_DIGITS: usize = 10;

/// Intercepts outgoing Spanner RPC retry attempts and updates the attempt suffix on the
/// `x-goog-spanner-request-id` header.
///
/// Initial attempts (`attempt <= 1`) and headers that already carry an attempt greater than
/// or equal to `attempt` return early without allocating or mutating the [`HeaderMap`].
/// Retry rewrites format into a stack buffer before constructing the replacement [`HeaderValue`].
#[derive(Debug, Clone, Default)]
pub(crate) struct SpannerRequestIdInterceptor;

impl AttemptInterceptor for SpannerRequestIdInterceptor {
    fn intercept(&self, headers: &mut HeaderMap, attempt: u32) {
        // Fast path: newly generated request IDs already include `.1`, and streaming
        // retries bump the attempt suffix in `RequestOptions` before transport dispatch.
        // Returning immediately avoids even a `HeaderMap` lookup on initial attempts
        // and pre-bumped streaming retries.
        if attempt <= 1 {
            return;
        }
        let Entry::Occupied(mut entry) = headers.entry(&REQUEST_ID_HEADER) else {
            return;
        };
        let Ok(header_value) = entry.get().to_str() else {
            return;
        };
        let Some((prefix, suffix)) = header_value.rsplit_once('.') else {
            return;
        };
        // If the header already carries a numeric attempt >= `attempt`, keep the existing
        // header value without reallocating.
        if suffix
            .parse::<u32>()
            .is_ok_and(|existing| existing >= attempt)
        {
            return;
        }

        // Guard against malformed or oversized custom headers before zeroing the stack buffer.
        // Include `+ 1` for the `.` separator between `prefix` and `attempt`.
        let prefix_len = prefix.len();
        if prefix_len + 1 + MAX_ATTEMPT_DIGITS > REQUEST_ID_BUFFER_CAPACITY {
            return;
        }
        let mut buffer = [0u8; REQUEST_ID_BUFFER_CAPACITY];
        buffer[..prefix_len].copy_from_slice(prefix.as_bytes());
        buffer[prefix_len] = b'.';

        let mut tail = &mut buffer[prefix_len + 1..];
        write!(tail, "{attempt}").expect("formatted attempt fits in REQUEST_ID_BUFFER_CAPACITY");
        let total_len = REQUEST_ID_BUFFER_CAPACITY - tail.len();

        // `HeaderValue` stores immutable bytes, so updating the suffix constructs a new
        // `HeaderValue` from the formatted stack slice and replaces the occupied entry in place.
        let new_value = HeaderValue::from_bytes(&buffer[..total_len])
            .expect("ASCII header prefix and decimal attempt are valid HeaderValue bytes");
        entry.insert(new_value);
    }
}

/// Updates the attempt number on the `x-goog-spanner-request-id` header in `RequestOptions`
/// when restarting a streaming RPC after a transient failure.
pub(crate) fn update_request_id_attempt(options: &mut RequestOptions, attempt: u32) {
    if attempt <= 1 {
        return;
    }
    if let Some(headers) = options.get_extension_mut::<HeaderMap>() {
        SpannerRequestIdInterceptor.intercept(headers, attempt);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn traits() {
        static_assertions::assert_impl_all!(
            SpannerRequestIdInterceptor: AttemptInterceptor,
            Send,
            Sync,
            std::fmt::Debug,
            Clone,
            Default
        );
    }

    #[test]
    fn initial_attempt_and_zero_avoid_reallocation() {
        let interceptor = SpannerRequestIdInterceptor;
        let mut headers = HeaderMap::new();
        headers.insert(
            REQUEST_ID_HEADER.clone(),
            HeaderValue::from_static("1.a1b2c3d4e5f60718.1.1.42.1"),
        );
        let original_pointer = headers
            .get(&REQUEST_ID_HEADER)
            .expect("header should be present")
            .as_bytes()
            .as_ptr();

        interceptor.intercept(&mut headers, 0);
        interceptor.intercept(&mut headers, 1);

        let updated = headers
            .get(&REQUEST_ID_HEADER)
            .expect("header should be present");
        assert_eq!(
            updated.to_str().expect("valid ASCII"),
            "1.a1b2c3d4e5f60718.1.1.42.1"
        );
        assert_eq!(
            updated.as_bytes().as_ptr(),
            original_pointer,
            "attempt 0 and 1 must not reallocate or mutate the header"
        );
    }

    #[test]
    fn retry_attempt_overwrite() {
        let interceptor = SpannerRequestIdInterceptor;
        let mut headers = HeaderMap::new();
        headers.insert(
            REQUEST_ID_HEADER.clone(),
            HeaderValue::from_static("1.a1b2c3d4e5f60718.1.1.42.1"),
        );

        interceptor.intercept(&mut headers, 2);

        let value = headers
            .get(&REQUEST_ID_HEADER)
            .expect("header should be present")
            .to_str()
            .expect("header should be valid ASCII");
        assert_eq!(value, "1.a1b2c3d4e5f60718.1.1.42.2");
    }

    #[test]
    fn existing_higher_attempt_preserved() {
        let interceptor = SpannerRequestIdInterceptor;
        let mut headers = HeaderMap::new();
        headers.insert(
            REQUEST_ID_HEADER.clone(),
            HeaderValue::from_static("1.a1b2c3d4e5f60718.1.1.42.3"),
        );
        let original_pointer = headers
            .get(&REQUEST_ID_HEADER)
            .expect("header should be present")
            .as_bytes()
            .as_ptr();

        for attempt in [1, 2, 3] {
            interceptor.intercept(&mut headers, attempt);
            let current = headers
                .get(&REQUEST_ID_HEADER)
                .expect("header should be present");
            assert_eq!(
                current.to_str().expect("valid ASCII"),
                "1.a1b2c3d4e5f60718.1.1.42.3"
            );
            assert_eq!(
                current.as_bytes().as_ptr(),
                original_pointer,
                "existing attempt >= {attempt} must not be reallocated"
            );
        }
    }

    #[test]
    fn multiple_retries_sequence() {
        let interceptor = SpannerRequestIdInterceptor;
        let mut headers = HeaderMap::new();
        headers.insert(
            REQUEST_ID_HEADER.clone(),
            HeaderValue::from_static("1.a1b2c3d4e5f60718.1.1.42.1"),
        );

        interceptor.intercept(&mut headers, 1);
        let attempt_one = headers
            .get(&REQUEST_ID_HEADER)
            .expect("header should be present")
            .to_str()
            .expect("header should be valid ASCII");
        assert_eq!(attempt_one, "1.a1b2c3d4e5f60718.1.1.42.1");

        interceptor.intercept(&mut headers, 2);
        let attempt_two = headers
            .get(&REQUEST_ID_HEADER)
            .expect("header should be present")
            .to_str()
            .expect("header should be valid ASCII");
        assert_eq!(attempt_two, "1.a1b2c3d4e5f60718.1.1.42.2");

        interceptor.intercept(&mut headers, 10);
        let attempt_ten = headers
            .get(&REQUEST_ID_HEADER)
            .expect("header should be present")
            .to_str()
            .expect("header should be valid ASCII");
        assert_eq!(attempt_ten, "1.a1b2c3d4e5f60718.1.1.42.10");
    }

    #[test]
    fn non_numeric_suffix_overwritten_on_retry() {
        let interceptor = SpannerRequestIdInterceptor;
        let mut headers = HeaderMap::new();
        headers.insert(
            REQUEST_ID_HEADER.clone(),
            HeaderValue::from_static("1.a1b2c3d4e5f60718.1.1.42.abc"),
        );

        interceptor.intercept(&mut headers, 2);

        let value = headers
            .get(&REQUEST_ID_HEADER)
            .expect("header should be present")
            .to_str()
            .expect("header should be valid ASCII");
        assert_eq!(value, "1.a1b2c3d4e5f60718.1.1.42.2");
    }

    #[test]
    fn trailing_dot_untouched_on_attempt_one_and_updated_on_retry() {
        let interceptor = SpannerRequestIdInterceptor;
        let mut headers = HeaderMap::new();
        headers.insert(
            REQUEST_ID_HEADER.clone(),
            HeaderValue::from_static("1.a1b2c3d4e5f60718.1.1.42."),
        );

        interceptor.intercept(&mut headers, 1);
        let after_attempt_one = headers
            .get(&REQUEST_ID_HEADER)
            .expect("header should be present")
            .to_str()
            .expect("header should be valid ASCII");
        assert_eq!(after_attempt_one, "1.a1b2c3d4e5f60718.1.1.42.");

        interceptor.intercept(&mut headers, 2);
        let after_attempt_two = headers
            .get(&REQUEST_ID_HEADER)
            .expect("header should be present")
            .to_str()
            .expect("header should be valid ASCII");
        assert_eq!(after_attempt_two, "1.a1b2c3d4e5f60718.1.1.42.2");
    }

    #[test]
    fn max_length_request_id_bumped_to_u32_max() {
        let interceptor = SpannerRequestIdInterceptor;
        let max_prefix = format!(
            "1.0123456789abcdef.{}.{}.{}.",
            u64::MAX,
            usize::MAX,
            u64::MAX
        );
        let initial = format!("{max_prefix}1");
        let mut headers = HeaderMap::new();
        headers.insert(
            REQUEST_ID_HEADER.clone(),
            HeaderValue::from_str(&initial).expect("valid ASCII"),
        );

        interceptor.intercept(&mut headers, u32::MAX);

        let value = headers
            .get(&REQUEST_ID_HEADER)
            .expect("header should be present")
            .to_str()
            .expect("header should be valid ASCII");
        assert_eq!(value, format!("{max_prefix}{}", u32::MAX));
    }

    #[test]
    fn missing_header_ignored() {
        let interceptor = SpannerRequestIdInterceptor;
        let mut headers = HeaderMap::new();

        interceptor.intercept(&mut headers, 2);

        assert!(headers.get(&REQUEST_ID_HEADER).is_none());
    }

    #[test]
    fn malformed_header_ignored() {
        let interceptor = SpannerRequestIdInterceptor;
        let mut headers = HeaderMap::new();
        headers.insert(
            REQUEST_ID_HEADER.clone(),
            HeaderValue::from_static("invalid_request_id_without_dots"),
        );

        interceptor.intercept(&mut headers, 2);

        let value = headers
            .get(&REQUEST_ID_HEADER)
            .expect("header should be present")
            .to_str()
            .expect("header should be valid ASCII");
        assert_eq!(value, "invalid_request_id_without_dots");
    }

    #[test]
    fn oversized_header_ignored() {
        let interceptor = SpannerRequestIdInterceptor;
        let mut headers = HeaderMap::new();
        // A header value where base_prefix is 120 bytes (120 + 10 = 130 > 128 buffer capacity)
        let oversized = format!("1.{}.1", "a".repeat(117));
        headers.insert(
            REQUEST_ID_HEADER.clone(),
            HeaderValue::from_str(&oversized).expect("valid ascii"),
        );

        interceptor.intercept(&mut headers, 2);

        let value = headers
            .get(&REQUEST_ID_HEADER)
            .expect("header should be present")
            .to_str()
            .expect("header should be valid ASCII");
        assert_eq!(value, oversized);
    }

    #[test]
    fn non_ascii_header_ignored() {
        let interceptor = SpannerRequestIdInterceptor;
        let mut headers = HeaderMap::new();
        let non_ascii = b"1.a1b2c3\x80.1.1";
        headers.insert(
            REQUEST_ID_HEADER.clone(),
            HeaderValue::from_bytes(non_ascii).expect("valid header bytes"),
        );

        interceptor.intercept(&mut headers, 2);

        let value = headers
            .get(&REQUEST_ID_HEADER)
            .expect("header should be present")
            .as_bytes();
        assert_eq!(value, non_ascii);
    }

    #[test]
    fn update_request_id_attempt_updates_options_header() {
        let mut options = RequestOptions::default();
        options.get_extension_or_default_mut::<HeaderMap>().insert(
            REQUEST_ID_HEADER.clone(),
            HeaderValue::from_static("1.a1b2c3.1.2.3.1"),
        );

        update_request_id_attempt(&mut options, 2);

        let headers = options
            .get_extension::<HeaderMap>()
            .expect("headers extension present");
        let value = headers
            .get(&REQUEST_ID_HEADER)
            .expect("header should be present")
            .to_str()
            .expect("header should be valid ASCII");
        assert_eq!(
            value, "1.a1b2c3.1.2.3.2",
            "expected updated attempt suffix .2"
        );
    }

    #[test]
    fn update_request_id_attempt_ignores_attempt_one_or_less() {
        let mut options = RequestOptions::default();
        options.get_extension_or_default_mut::<HeaderMap>().insert(
            REQUEST_ID_HEADER.clone(),
            HeaderValue::from_static("1.a1b2c3.1.2.3.1"),
        );

        update_request_id_attempt(&mut options, 1);
        update_request_id_attempt(&mut options, 0);

        let headers = options
            .get_extension::<HeaderMap>()
            .expect("headers extension present");
        let value = headers
            .get(&REQUEST_ID_HEADER)
            .expect("header should be present")
            .to_str()
            .expect("header should be valid ASCII");
        assert_eq!(
            value, "1.a1b2c3.1.2.3.1",
            "attempt 1 or 0 must not mutate header"
        );
    }
}
