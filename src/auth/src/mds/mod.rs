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

pub(crate) mod client;

pub(crate) const MDS_DEFAULT_URI: &str = "/computeMetadata/v1/instance/service-accounts/default";
pub(crate) const MDS_UNIVERSE_DOMAIN_URI: &str = "/computeMetadata/v1/universe/universe-domain";
pub(crate) const METADATA_FLAVOR_VALUE: &str = "Google";
pub(crate) const METADATA_FLAVOR: &str = "metadata-flavor";
pub(crate) const METADATA_ROOT: &str = "http://metadata.google.internal";
pub(crate) const GCE_METADATA_HOST_ENV_VAR: &str = "GCE_METADATA_HOST";

#[cfg(test)]
pub(crate) mod test_helpers {
    use super::{METADATA_FLAVOR, METADATA_FLAVOR_VALUE};
    use httptest::responders::{ResponseBuilder, json_encoded, status_code};

    /// Returns an HTTP 200 OK response with `Metadata-Flavor: Google`.
    ///
    /// GKE and Serverless metadata servers only include this header on 200 OK
    /// responses (not on 4xx/5xx error responses).
    pub(crate) fn mds_ok() -> ResponseBuilder<&'static str> {
        status_code(200).insert_header(METADATA_FLAVOR, METADATA_FLAVOR_VALUE)
    }

    pub(crate) fn mds_json<T: serde::Serialize>(body: T) -> ResponseBuilder<String> {
        json_encoded(body).insert_header(METADATA_FLAVOR, METADATA_FLAVOR_VALUE)
    }
}
