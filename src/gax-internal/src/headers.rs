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

use http::header::{HeaderMap, HeaderName};

pub(crate) const X_ALLOWED_LOCATIONS: HeaderName = HeaderName::from_static("x-allowed-locations");
pub(crate) const X_GOOG_USER_PROJECT: HeaderName = HeaderName::from_static("x-goog-user-project");
pub(crate) const X_GOOG_API_KEY: HeaderName = HeaderName::from_static("x-goog-api-key");
pub(crate) const X_GOOG_REQUEST_PARAMS: HeaderName =
    HeaderName::from_static("x-goog-request-params");
pub(crate) const X_GOOG_API_CLIENT: HeaderName = HeaderName::from_static("x-goog-api-client");

/// Strips all reserved system and telemetry keys from the provided custom headers map.
///
/// This is a shared utility across both HTTP and gRPC transport layers, with end-to-end
/// sanitization behavior covered by transport test suites on both sides.
pub(crate) fn sanitize_custom_headers(headers: &mut HeaderMap) {
    for key in [
        http::header::HOST,
        http::header::USER_AGENT,
        http::header::AUTHORIZATION,
        X_ALLOWED_LOCATIONS,
        X_GOOG_API_KEY,
        X_GOOG_USER_PROJECT,
        X_GOOG_REQUEST_PARAMS,
        X_GOOG_API_CLIENT,
    ] {
        headers.remove(key);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::header::HeaderValue;

    #[test]
    fn sanitize_strips_reserved_and_preserves_custom_headers() {
        let mut headers = HeaderMap::new();
        headers.insert(http::header::USER_AGENT, HeaderValue::from_static("agent"));
        headers.insert(
            http::header::AUTHORIZATION,
            HeaderValue::from_static("Bearer fake"),
        );
        headers.append(X_ALLOWED_LOCATIONS, HeaderValue::from_static(""));
        headers.append(X_ALLOWED_LOCATIONS, HeaderValue::from_static("0xdeadbeef"));
        headers.insert(X_GOOG_API_KEY, HeaderValue::from_static("key"));
        headers.insert(X_GOOG_USER_PROJECT, HeaderValue::from_static("project"));
        headers.insert(X_GOOG_REQUEST_PARAMS, HeaderValue::from_static("a=b"));
        headers.insert(X_GOOG_API_CLIENT, HeaderValue::from_static("client"));
        headers.insert(
            HeaderName::from_static("x-custom-keep"),
            HeaderValue::from_static("kept"),
        );

        sanitize_custom_headers(&mut headers);

        let expected = HeaderMap::from_iter([(
            HeaderName::from_static("x-custom-keep"),
            HeaderValue::from_static("kept"),
        )]);
        assert_eq!(headers, expected);
    }
}
