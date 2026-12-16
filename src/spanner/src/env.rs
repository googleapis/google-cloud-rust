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

/// Parses a boolean environment variable value.
///
/// Accepts common truthy (`"true"`, `"1"`, `"yes"`, `"on"`, `"t"`) and falsy
/// (`"false"`, `"0"`, `"no"`, `"off"`, `"f"`) spellings, trimmed and compared
/// ASCII case-insensitively. Returns `None` for empty or unrecognized values.
pub(crate) fn parse_bool_env(val: &str) -> Option<bool> {
    let trimmed = val.trim();
    if trimmed.eq_ignore_ascii_case("true")
        || trimmed == "1"
        || trimmed.eq_ignore_ascii_case("yes")
        || trimmed.eq_ignore_ascii_case("on")
        || trimmed.eq_ignore_ascii_case("t")
    {
        return Some(true);
    }
    if trimmed.eq_ignore_ascii_case("false")
        || trimmed == "0"
        || trimmed.eq_ignore_ascii_case("no")
        || trimmed.eq_ignore_ascii_case("off")
        || trimmed.eq_ignore_ascii_case("f")
    {
        return Some(false);
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_bool_env_truthy() {
        for val in ["true", "TRUE", "True", "1", "yes", "Yes ", " on", "t", "T"] {
            assert_eq!(parse_bool_env(val), Some(true), "expected true for {val:?}");
        }
    }

    #[test]
    fn parse_bool_env_falsy() {
        for val in [
            "false", "FALSE", "False", "0", "no", "No ", " off", "f", "F",
        ] {
            assert_eq!(
                parse_bool_env(val),
                Some(false),
                "expected false for {val:?}"
            );
        }
    }

    #[test]
    fn parse_bool_env_unrecognized() {
        for val in ["", "   ", "enabled", "disabled", "maybe", "not_a_bool", "2"] {
            assert_eq!(parse_bool_env(val), None, "expected None for {val:?}");
        }
    }
}
