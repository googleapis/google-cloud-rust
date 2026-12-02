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

#[cfg(all(test, google_cloud_unstable_storage_parallel_upload))]
mod tests {
    use bytes::Bytes;
    use google_cloud_storage::parallel_upload::Payload;
    use static_assertions::{assert_impl_all, assert_not_impl_any};
    use std::fmt;
    use std::panic::{RefUnwindSafe, UnwindSafe};

    #[test]
    fn public_payload_surface() {
        // Arrange.
        assert_impl_all!(Payload: fmt::Debug, Send, Sync, Unpin);
        assert_not_impl_any!(
            Payload: Clone,
            From<String>,
            From<&'static str>,
            RefUnwindSafe,
            UnwindSafe
        );
        let secret = b"sensitive-payload-content";

        // Act.
        let payloads = [
            Payload::from(Bytes::from_static(secret)),
            Payload::from(secret.to_vec()),
            Payload::from(secret.as_slice()),
            Payload::from(secret),
        ];

        // Assert.
        for payload in payloads {
            let debug = format!("{payload:?}");
            assert!(debug.contains("Payload"), "{debug}");
            assert!(debug.contains("len: 25"), "{debug}");
            assert!(debug.contains(".."), "{debug}");
            assert!(!debug.contains("sensitive-payload-content"), "{debug}");
        }

        // Untyped integer literals infer `u8` through the public `From` impls.
        let _ = Payload::from(vec![1, 2, 3]);
        let _ = Payload::from(&[1, 2, 3]);
    }
}
