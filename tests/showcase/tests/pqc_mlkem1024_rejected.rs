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

//! Verifies that an unconfigured default client (which does not offer
//! `MLKEM1024` / `0x0202` by default) fails the TLS handshake against a
//! Showcase server restricted to `MLKEM1024`.

#[cfg(all(test, feature = "run-showcase-tests"))]
mod pqc_mlkem1024_rejected {
    use google_cloud_test_utils::errors::anydump;

    #[tokio::test]
    async fn run() -> anyhow::Result<()> {
        integration_tests_showcase::pqc::run_default_client_rejects_mlkem1024()
            .await
            .inspect_err(anydump)
    }
}
