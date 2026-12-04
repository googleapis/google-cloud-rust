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

//! Internal implementation details shared with other `google-cloud-*` crates.
//!
//! Types and functions in this module are not part of the public API and may
//! change without notice.

/// Target endpoint metadata passed to
/// [`Credentials::headers`][crate::credentials::Credentials::headers] via
/// [`http::Extensions`].
///
/// This type is used by Google Cloud transport layers to inform credential
/// providers of the request destination (for example, to gate regional access
/// boundary lookup and header injection).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TargetEndpoint {
    endpoint: String,
    authority: Option<String>,
}

impl TargetEndpoint {
    /// Creates target endpoint metadata from a destination endpoint URL or host.
    pub fn new(endpoint: impl Into<String>) -> Self {
        Self {
            endpoint: endpoint.into(),
            authority: None,
        }
    }

    /// Sets the logical request authority (such as the HTTP `Host` header or
    /// gRPC `:authority`) when it may differ from the connection endpoint.
    pub fn with_authority(mut self, authority: impl Into<String>) -> Self {
        self.authority = Some(authority.into());
        self
    }

    /// Returns the destination endpoint string.
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    /// Returns the logical request authority, if set.
    pub fn authority(&self) -> Option<&str> {
        self.authority.as_deref()
    }
}

pub(crate) fn extensions_for_target(endpoint: &str) -> http::Extensions {
    let mut extensions = http::Extensions::new();
    extensions.insert(TargetEndpoint::new(endpoint));
    extensions
}
