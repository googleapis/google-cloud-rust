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

//! Helper functions and types to generate random resource names.
//!
//! When called from a named test thread, the full-length ID generators embed a
//! sanitized portion of the calling test's name after [`PREFIX`] so leaked
//! resources are easier to trace back to the test that created them.

use rand::{
    Rng, RngExt,
    distr::{Alphanumeric, Distribution, Uniform},
};

/// A common prefix for resource ids.
///
/// Where possible, we use this prefix for randomly generated resource ids.
pub const PREFIX: &str = "rust-sdk-testing-";

/// Minimum number of random characters reserved at the end of full-length IDs
/// to avoid collisions across parallel runs and repeated calls within a test.
const MIN_RANDOM_LEN: usize = 16;

/// The maximum length for a secret ID.
const SECRET_ID_LENGTH: usize = 64;

const BUCKET_ID_LENGTH: usize = 63;

const WORKFLOW_ID_LENGTH: usize = 64;

const IMAGE_ID_LENGTH: usize = 63;

const VM_ID_LENGTH: usize = 63;

/// Generate a random bucket id, including the calling test name when available.
pub fn random_bucket_id() -> String {
    let thread = std::thread::current();
    build_lowercase_id(BUCKET_ID_LENGTH, thread.name())
}

/// Generate a random workflow id, including the calling test name when available.
pub fn random_workflow_id() -> String {
    let thread = std::thread::current();
    build_alphanumeric_id(WORKFLOW_ID_LENGTH, thread.name())
}

/// Generate a random secret id, including the calling test name when available.
pub fn random_secret_id() -> String {
    let thread = std::thread::current();
    build_alphanumeric_id(SECRET_ID_LENGTH, thread.name())
}

/// Generate a random image name, including the calling test name when available.
pub fn random_image_name() -> String {
    let thread = std::thread::current();
    build_lowercase_id(IMAGE_ID_LENGTH, thread.name())
}

/// Generate a random VM id, including the calling test name when available.
pub fn random_vm_id() -> String {
    let thread = std::thread::current();
    build_lowercase_id(VM_ID_LENGTH, thread.name())
}

pub fn random_vm_prefix(len: usize) -> String {
    let len = std::cmp::min(VM_ID_LENGTH - PREFIX.len(), len);
    let id = LowercaseAlphanumeric.random_string(len);
    format!("{PREFIX}{id}")
}

fn build_lowercase_id(total_len: usize, thread_name: Option<&str>) -> String {
    let (prefix, random_len) = effective_prefix_and_random_len(total_len, thread_name);
    let id = LowercaseAlphanumeric.random_string(random_len);
    format!("{prefix}{id}")
}

fn build_alphanumeric_id(total_len: usize, thread_name: Option<&str>) -> String {
    let (prefix, random_len) = effective_prefix_and_random_len(total_len, thread_name);
    let id: String = rand::rng()
        .sample_iter(&Alphanumeric)
        .take(random_len)
        .map(char::from)
        .collect();
    format!("{prefix}{id}")
}

fn effective_prefix_and_random_len(total_len: usize, thread_name: Option<&str>) -> (String, usize) {
    // Reserve 1 char for the hyphen between the test name and random suffix.
    let max_test_len = total_len.saturating_sub(PREFIX.len() + 1 + MIN_RANDOM_LEN);
    if let Some(test_name) = sanitize_thread_name(thread_name, max_test_len) {
        let prefix = format!("{PREFIX}{test_name}-");
        let random_len = total_len - prefix.len();
        (prefix, random_len)
    } else {
        (PREFIX.to_string(), total_len - PREFIX.len())
    }
}

fn sanitize_thread_name(thread_name: Option<&str>, max_len: usize) -> Option<String> {
    if max_len == 0 {
        return None;
    }
    let name = thread_name?.trim();
    if name.is_empty()
        || name == "main"
        || name.starts_with("tokio-rt-")
        || name.starts_with("tokio-runtime-")
    {
        return None;
    }

    let raw_segments: Vec<&str> = name
        .split("::")
        .filter(|seg| !seg.is_empty() && *seg != "{{closure}}")
        .collect();
    if raw_segments.is_empty() {
        return None;
    }

    // Drop non-final `tests` module segments so `mod::tests::case` becomes `mod-case`,
    // while preserving a test literally named `fn tests()`.
    let mut segments: Vec<String> = Vec::new();
    for (idx, seg) in raw_segments.iter().enumerate() {
        if *seg == "tests" && idx + 1 < raw_segments.len() {
            continue;
        }
        let cleaned = sanitize_segment(seg);
        if !cleaned.is_empty() {
            segments.push(cleaned);
        }
    }
    if segments.is_empty() {
        return None;
    }

    // Drop outer module segments first so the test function name stays intact when possible.
    let mut start = 0;
    while segments.len() - start > 1 {
        let joined_len =
            segments[start..].iter().map(String::len).sum::<usize>() + (segments.len() - start - 1);
        if joined_len <= max_len {
            break;
        }
        start += 1;
    }

    let mut joined = segments[start..].join("-");
    if joined.len() > max_len {
        joined.truncate(max_len);
    }
    let trimmed = joined.trim_matches('-');
    let scrubbed = scrub_forbidden_substrings(trimmed);
    let final_name = scrubbed.trim_matches('-');
    if final_name.is_empty() {
        None
    } else {
        Some(final_name.to_string())
    }
}

fn sanitize_segment(segment: &str) -> String {
    let mut out = String::with_capacity(segment.len());
    let mut prev_hyphen = true; // Suppress leading hyphens.
    for ch in segment.chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch.to_ascii_lowercase());
            prev_hyphen = false;
        } else if !prev_hyphen {
            out.push('-');
            prev_hyphen = true;
        }
    }
    let trimmed = out.trim_end_matches('-');
    scrub_forbidden_substrings(trimmed)
}

fn scrub_forbidden_substrings(input: &str) -> String {
    let mut out = input.to_string();
    // Cloud Storage forbids "google" and close misspellings such as "g00gle" in bucket names.
    for forbidden in ["google", "g00gle"] {
        while out.contains(forbidden) {
            out = out.replace(forbidden, "gcp");
        }
    }
    out
}

const LOWERCASE_ALPHANUMERIC_CHARSET: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789";

/// Sample a `u8`, uniformly distributed over ASCII lowercase letters and numbers: a-z and 0-9.
///
/// # Example
/// ```
/// use google_cloud_test_utils::resource_names::LowercaseAlphanumeric;
/// let got: String = LowercaseAlphanumeric.random_string(32);
/// assert_eq!(got.len(), 32);
/// ```
#[derive(Debug, Clone, Copy, Default)]
pub struct LowercaseAlphanumeric;

impl LowercaseAlphanumeric {
    /// Create a string with `n` characters from the character set.
    pub fn random_string(&self, n: usize) -> String {
        rand::rng()
            .sample_iter(self)
            .take(n)
            .map(char::from)
            .collect()
    }
}

impl Distribution<u8> for LowercaseAlphanumeric {
    fn sample<R: Rng + ?Sized>(&self, rng: &mut R) -> u8 {
        let u = Uniform::new(0, LOWERCASE_ALPHANUMERIC_CHARSET.len())
            .expect("hard-coded uniform distribution is initialized successfully")
            .sample(rng);
        LOWERCASE_ALPHANUMERIC_CHARSET[u]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::bail;
    use test_case::test_case;

    #[test_case(random_workflow_id(), WORKFLOW_ID_LENGTH)]
    #[test_case(random_secret_id(), SECRET_ID_LENGTH)]
    fn random_alphanumeric(got: String, length: usize) {
        assert!(
            PREFIX.len() < length,
            "prefix length ({}, {PREFIX}) should be smaller than {length}",
            PREFIX.len()
        );
        assert_eq!(got.len(), length, "{got} should have {length} characters");
        let suffix = got
            .strip_prefix(PREFIX)
            .unwrap_or_else(|| panic!("{got} should start with {PREFIX}"));
        let test = is_ascii_alphanumeric_or_hyphen(suffix);
        assert!(test.is_ok(), "{test:?}");
    }

    #[test_case(random_bucket_id(), BUCKET_ID_LENGTH)]
    #[test_case(random_image_name(), IMAGE_ID_LENGTH)]
    #[test_case(random_vm_id(), VM_ID_LENGTH)]
    fn random_lowercase_full_id(got: String, length: usize) {
        assert!(
            PREFIX.len() < length,
            "prefix length ({}, {PREFIX}) should be < {length}",
            PREFIX.len()
        );
        assert_eq!(got.len(), length, "{got} should have {length} characters");
        let suffix = got
            .strip_prefix(PREFIX)
            .unwrap_or_else(|| panic!("{got} should start with {PREFIX}"));
        let test = is_ascii_lowercase_alphanumeric_or_hyphen(suffix);
        assert!(test.is_ok(), "{test:?}");
        assert!(
            !got.contains("google") && !got.contains("g00gle"),
            "{got} must not contain forbidden substrings"
        );
    }

    #[test_case(random_vm_prefix(1), VM_ID_LENGTH)]
    #[test_case(random_vm_prefix(10), VM_ID_LENGTH)]
    #[test_case(random_vm_prefix(128), VM_ID_LENGTH)]
    fn random_lowercase_id(got: String, length: usize) {
        assert!(
            PREFIX.len() < length,
            "prefix length ({}, {PREFIX}) should be < {length}",
            PREFIX.len()
        );
        assert!(
            got.len() <= length,
            "{got} has more than {length} characters"
        );
        let suffix = got.strip_prefix(PREFIX);
        assert!(suffix.is_some(), "{got} should start with {PREFIX}");
        let test = is_ascii_lowercase_alphanumeric(suffix.unwrap());
        assert!(test.is_ok(), "{test:?}");
    }

    #[test]
    fn includes_calling_test_name_for_all_generators() {
        let results = std::thread::Builder::new()
            .name("my_mod::tests::create_secret_smoke".to_string())
            .spawn(|| {
                (
                    random_bucket_id(),
                    random_image_name(),
                    random_vm_id(),
                    random_workflow_id(),
                    random_secret_id(),
                    random_secret_id(),
                )
            })
            .expect("spawn named thread")
            .join()
            .expect("thread should not panic");

        let expected_prefix = format!("{PREFIX}my-mod-create-secret-smoke-");
        let (bucket, image, vm, workflow, secret1, secret2) = results;

        for (got, len) in [
            (&bucket, BUCKET_ID_LENGTH),
            (&image, IMAGE_ID_LENGTH),
            (&vm, VM_ID_LENGTH),
        ] {
            assert_eq!(got.len(), len, "{got}");
            let rand_part = got
                .strip_prefix(&expected_prefix)
                .unwrap_or_else(|| panic!("{got} should start with {expected_prefix}"));
            assert!(rand_part.len() >= MIN_RANDOM_LEN, "{got}");
            let test = is_ascii_lowercase_alphanumeric(rand_part);
            assert!(test.is_ok(), "{test:?}");
        }

        for (got, len) in [
            (&workflow, WORKFLOW_ID_LENGTH),
            (&secret1, SECRET_ID_LENGTH),
            (&secret2, SECRET_ID_LENGTH),
        ] {
            assert_eq!(got.len(), len, "{got}");
            let rand_part = got
                .strip_prefix(&expected_prefix)
                .unwrap_or_else(|| panic!("{got} should start with {expected_prefix}"));
            assert!(rand_part.len() >= MIN_RANDOM_LEN, "{got}");
            assert!(
                rand_part.chars().all(|c| c.is_ascii_alphanumeric()),
                "random suffix should be ASCII alphanumeric: {rand_part}"
            );
        }

        assert_ne!(secret1, secret2, "repeated calls should differ");
    }

    #[test]
    fn unnamed_and_runtime_threads_fall_back_to_random_only() {
        let unnamed = std::thread::spawn(|| (random_bucket_id(), random_secret_id()))
            .join()
            .expect("unnamed thread should not panic");
        let main_named = std::thread::Builder::new()
            .name("main".to_string())
            .spawn(|| (random_bucket_id(), random_secret_id()))
            .expect("spawn main-named thread")
            .join()
            .expect("main-named thread should not panic");
        let tokio_worker = std::thread::Builder::new()
            .name("tokio-runtime-worker".to_string())
            .spawn(|| (random_bucket_id(), random_secret_id()))
            .expect("spawn worker-named thread")
            .join()
            .expect("worker-named thread should not panic");

        for (bucket, secret) in [unnamed, main_named, tokio_worker] {
            assert_eq!(bucket.len(), BUCKET_ID_LENGTH, "{bucket}");
            let bucket_suffix = bucket.strip_prefix(PREFIX).expect("bucket prefix");
            let test = is_ascii_lowercase_alphanumeric(bucket_suffix);
            assert!(test.is_ok(), "{test:?}");

            assert_eq!(secret.len(), SECRET_ID_LENGTH, "{secret}");
            let secret_suffix = secret.strip_prefix(PREFIX).expect("secret prefix");
            assert!(
                secret_suffix.chars().all(|c| c.is_ascii_alphanumeric()),
                "expected pure alphanumeric suffix, got {secret_suffix}"
            );
        }
    }

    #[test_case(None, 29, None ; "none thread name")]
    #[test_case(Some(""), 29, None ; "empty thread name")]
    #[test_case(Some("   "), 29, None ; "whitespace thread name")]
    #[test_case(Some("main"), 29, None ; "main thread")]
    #[test_case(Some("tokio-runtime-worker"), 29, None ; "tokio runtime worker thread")]
    #[test_case(Some("tokio-rt-worker"), 29, None ; "tokio rt worker thread")]
    #[test_case(Some("my_mod::tests::case_1"), 29, Some("my-mod-case-1") ; "drops non-final tests module")]
    #[test_case(Some("my_mod::tests"), 29, Some("my-mod-tests") ; "keeps final tests function")]
    #[test_case(Some("mod_a::tests::{{closure}}::fn_b"), 29, Some("mod-a-fn-b") ; "drops closure segment")]
    #[test_case(Some("google_cloud::tests::test_google_g00gle_bucket"), 29, Some("gcp-cloud-test-gcp-gcp-bucket") ; "scrubs forbidden substrings")]
    #[test_case(Some("very_long_outer_module::another_module::tests::target_test_fn"), 29, Some("another-module-target-test-fn") ; "drops outer modules first")]
    #[test_case(Some("aaaaaaaaaa_bbbbbbbbbb_cccccccccc_dddddddddd"), 29, Some("aaaaaaaaaa-bbbbbbbbbb-ccccccc") ; "truncates long single segment")]
    #[test_case(Some("aaaa_bbbb_cccc_dddd_eeeeeeeee_ffff"), 29, Some("aaaa-bbbb-cccc-dddd-eeeeeeeee") ; "trims trailing hyphen on truncation")]
    #[test_case(Some("valid_test"), 0, None ; "zero budget")]
    fn sanitize_thread_name_cases(input: Option<&str>, max_len: usize, want: Option<&str>) {
        assert_eq!(sanitize_thread_name(input, max_len).as_deref(), want);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn multi_thread_tokio_test_uses_test_name_and_spawn_falls_back() {
        let bucket = random_bucket_id();
        let secret = random_secret_id();
        assert!(
            bucket.contains("multi-thread-tokio-test"),
            "expected calling test name in {bucket}"
        );
        assert!(
            secret.contains("multi-thread-tokio-test"),
            "expected calling test name in {secret}"
        );
        assert_eq!(bucket.len(), BUCKET_ID_LENGTH);
        assert_eq!(secret.len(), SECRET_ID_LENGTH);

        let spawned_secret = tokio::spawn(async { random_secret_id() })
            .await
            .expect("spawned task should succeed");
        assert_eq!(spawned_secret.len(), SECRET_ID_LENGTH);
        assert!(
            !spawned_secret.contains("tokio-rt") && !spawned_secret.contains("tokio-runtime"),
            "should not embed worker thread name: {spawned_secret}"
        );
        let suffix = spawned_secret.strip_prefix(PREFIX).expect("prefix");
        assert!(
            suffix.chars().all(|c| c.is_ascii_alphanumeric()),
            "spawned task should fall back to pure random suffix: {spawned_secret}"
        );
    }

    #[test]
    fn lowercase() {
        let got: String = rand::rng()
            .sample_iter(&LowercaseAlphanumeric)
            .take(128)
            .map(char::from)
            .collect();
        let test = is_ascii_lowercase_alphanumeric(&got);
        assert!(test.is_ok(), "{test:?}");
    }

    #[test]
    fn lowercase_string() {
        let got = LowercaseAlphanumeric.random_string(32);
        assert_eq!(got.len(), 32, "{got:?}");
        let test = is_ascii_lowercase_alphanumeric(&got);
        assert!(test.is_ok(), "{test:?}");
    }

    fn is_ascii_lowercase_alphanumeric(got: &str) -> anyhow::Result<()> {
        for (idx, c) in got.chars().enumerate() {
            if !c.is_ascii() {
                bail!("character at {idx} ({c}) is not ASCII in {got}")
            }
            if !c.is_ascii_lowercase() && !c.is_ascii_digit() {
                bail!("character at {idx} ({c}) is not in expected character class in {got}");
            }
        }
        Ok(())
    }

    fn is_ascii_lowercase_alphanumeric_or_hyphen(got: &str) -> anyhow::Result<()> {
        validate_hyphenated_suffix(got, |c| c.is_ascii_lowercase() || c.is_ascii_digit())
    }

    fn is_ascii_alphanumeric_or_hyphen(got: &str) -> anyhow::Result<()> {
        validate_hyphenated_suffix(got, |c| c.is_ascii_alphanumeric())
    }

    fn validate_hyphenated_suffix(got: &str, is_allowed: fn(char) -> bool) -> anyhow::Result<()> {
        if got.is_empty() {
            bail!("suffix must not be empty");
        }
        if got.starts_with('-') || got.ends_with('-') {
            bail!("suffix must not start or end with '-': {got}");
        }
        if got.contains("--") {
            bail!("suffix must not contain consecutive hyphens: {got}");
        }
        for (idx, c) in got.chars().enumerate() {
            if !c.is_ascii() {
                bail!("character at {idx} ({c}) is not ASCII in {got}");
            }
            if !is_allowed(c) && c != '-' {
                bail!("character at {idx} ({c}) is not in expected character class in {got}");
            }
        }
        Ok(())
    }
}
