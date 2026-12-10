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

//! Re-export symbols from the [reqwest] crate.
//!
//! [reqwest]: [::reqwest]

pub use reqwest::Body;
pub use reqwest::Client;
pub use reqwest::ClientBuilder;
pub use reqwest::Method;
pub use reqwest::Request;
pub use reqwest::RequestBuilder;
pub use reqwest::Response;
pub use reqwest::StatusCode;
pub use reqwest::Url;
pub use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
#[cfg(feature = "_internal-http-multipart")]
pub use reqwest::multipart;
pub use reqwest::redirect;
