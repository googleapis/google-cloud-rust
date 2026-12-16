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

use rustls::crypto::CryptoProvider;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    test_metadata::only_ring(env!("CARGO"), env!("CARGO_MANIFEST_DIR"), true)?;

    // Install a default crypto provider.
    // `ring::default_provider` was deprecated in rustls 0.23.48, but we keep
    // using it here to test pruning `aws-lc-rs`.
    #[allow(deprecated)]
    let provider = rustls::crypto::ring::default_provider();
    CryptoProvider::install_default(provider)
        .map_err(|p| anyhow::anyhow!("default provider was already installed: {p:?}"))?;
    // Verify `google-cloud-auth` leaves the `reqwest` crate with a
    // working TLS configuration.
    test_auth::run().await
}
