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

/// A batch of JSON rows to append to a BigQuery table.
///
/// Each row is a JSON object string whose keys match the destination table's
/// column names (ignoring ASCII case).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct JsonRows {
    pub(super) rows: Vec<String>,
}

impl JsonRows {
    /// Creates a batch of JSON rows from an iterator of JSON object strings.
    ///
    /// # Example
    ///
    /// ```
    /// use google_cloud_bigquery::write::JsonRows;
    /// let rows = JsonRows::new([
    ///     r#"{"id": 1, "name": "alice"}"#,
    ///     r#"{"id": 2, "name": "bob"}"#,
    /// ]);
    /// ```
    pub fn new<I, S>(rows: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self {
            rows: rows.into_iter().map(Into::into).collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use static_assertions::assert_impl_all;

    assert_impl_all!(JsonRows: Clone, std::fmt::Debug, Default, PartialEq, Send, Sync);

    #[test]
    fn constructors() {
        let from_str = JsonRows::new([r#"{"id": 1}"#, r#"{"id": 2}"#]);
        let from_string =
            JsonRows::new(vec![r#"{"id": 1}"#.to_string(), r#"{"id": 2}"#.to_string()]);
        assert_eq!(from_str.rows, [r#"{"id": 1}"#, r#"{"id": 2}"#]);
        assert_eq!(from_str, from_string);
        assert_eq!(from_str.clone(), from_str);
        assert_ne!(from_str, JsonRows::default());
        assert_eq!(JsonRows::default(), JsonRows::new(Vec::<String>::new()));
        assert!(format!("{from_str:?}").contains("JsonRows"));
    }
}
