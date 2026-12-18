#!/usr/bin/env bash
# Copyright 2025 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -ev

rustup component add clippy
cargo version
rustup show active-toolchain -v

cargo clean
echo "==== google-cloud-wkt ===="
for sub in test doc; do
  cargo "${sub}" --package google-cloud-wkt --no-default-features
  cargo "${sub}" --package google-cloud-wkt --no-default-features --features chrono
  cargo "${sub}" --package google-cloud-wkt --no-default-features --features time
  cargo "${sub}" --package google-cloud-wkt --no-default-features --features _internal-semver
  cargo "${sub}" --package google-cloud-wkt --all-features
done
# Test against certain configurations of our dependencies. This is a regression
# test for: https://github.com/googleapis/google-cloud-rust/issues/6990
cargo test --package google-cloud-wkt --features serde_json/arbitrary_precision
cargo clippy --no-deps --package google-cloud-wkt --all-targets -- --deny warnings
cargo clippy --no-deps --package google-cloud-wkt --all-features --all-targets --profile=test -- --deny warnings

cargo clean
echo "==== google-cloud-gax ===="
for sub in test doc; do
  cargo "${sub}" --package google-cloud-gax --no-default-features
  cargo "${sub}" --package google-cloud-gax --no-default-features --features unstable-stream
  cargo "${sub}" --package google-cloud-gax --no-default-features --features _internal-semver
  cargo "${sub}" --package google-cloud-gax --all-features
done
cargo clippy --no-deps --package google-cloud-gax --all-targets -- --deny warnings
cargo clippy --no-deps --package google-cloud-gax --all-features --all-targets --profile=test -- --deny warnings

cargo clean
echo "==== google-cloud-lro ===="
for sub in test doc; do
  cargo "${sub}" --profile=ci --package google-cloud-lro --no-default-features
  cargo "${sub}" --profile=ci --package google-cloud-lro --no-default-features --features unstable-stream
  cargo "${sub}" --profile=ci --package google-cloud-lro --no-default-features --features _internal-semver
  cargo "${sub}" --profile=ci --package google-cloud-lro --all-features
done
cargo clippy --no-deps --package google-cloud-lro --all-targets -- --deny warnings
cargo clippy --no-deps --package google-cloud-lro --all-features --all-targets --profile=test -- --deny warnings

cargo clean
echo "==== google-cloud-auth ===="
cargo check --profile=ci --lib --package google-cloud-auth --no-default-features --features gdch
cargo test --profile=ci --package google-cloud-auth
cargo test --profile=ci --package google-cloud-auth --features gdch
cargo test --profile=ci --package google-cloud-auth --all-features
cargo clippy --profile=ci --no-deps --package google-cloud-auth --all-targets -- --deny warnings
cargo clippy --profile=ci --no-deps --package google-cloud-auth --features gdch --all-targets -- --deny warnings

cargo clean
echo "==== google-cloud-storage ===="
for sub in test doc; do
  cargo "${sub}" --profile=ci --package google-cloud-storage --no-default-features
  cargo "${sub}" --profile=ci --package google-cloud-storage --no-default-features --features unstable-stream
  cargo "${sub}" --profile=ci --package google-cloud-storage --all-features
done
cargo clippy --no-deps --package google-cloud-storage --all-targets -- --deny warnings
cargo clippy --no-deps --package google-cloud-storage --all-features --all-targets --profile=test -- --deny warnings

cargo clean
echo "==== google-cloud-pubsub ===="
for sub in test doc; do
  cargo "${sub}" --profile=ci --package google-cloud-pubsub --no-default-features
  cargo "${sub}" --profile=ci --package google-cloud-pubsub --no-default-features --features unstable-stream
  cargo "${sub}" --profile=ci --package google-cloud-pubsub --all-features
done
cargo clippy --no-deps --package google-cloud-pubsub --all-targets -- --deny warnings
cargo clippy --no-deps --package google-cloud-pubsub --all-features --all-targets --profile=test -- --deny warnings

cargo clean
echo "==== google-cloud-bigquery ===="
cargo test --profile=ci --package google-cloud-bigquery --features serde_json/arbitrary_precision

echo "==== DONE ===="

/workspace/.bin/sccache --show-stats
