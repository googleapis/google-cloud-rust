# Agent Instructions for the `guide/` Directory

The user guide for the "Google Cloud Client Libraries for Rust" has moved to
`docs.cloud.google.com`. This directory contains the compilable Rust code
samples referenced by that guide, along with a minimal
[mdBook](https://rust-lang.github.io/mdBook/) site that redirects legacy
`googleapis.github.io/google-cloud-rust` links.

## Directory Structure

- `src/` and `book.toml`: A minimal mdBook site (landing page and
  `[output.html.redirect]` entries) that redirects legacy
  `googleapis.github.io/google-cloud-rust` URLs to `docs.cloud.google.com`.
- `samples/`: Contains a Rust crate (`user-guide-samples`) with the actual
  source code for the examples shown in the guide.

## Guidelines for Modifying the Samples

When adding or updating code samples, please adhere to the following rules:

1. **Code Must Compile:** All code examples must be valid, compilable Rust code
   located in the `guide/samples/` crate.
1. **Use Region Tags:** Wrap snippets referenced by the documentation in
   `// [START rust_my_anchor]` and `// [END rust_my_anchor]` comments. When
   adding new region tags:
   - Use underscores to separate words instead of hyphens.
   - Start the name with a `rust_` prefix (e.g., `[START rust_my_anchor]`).
   - Existing files may still carry legacy mdBook `ANCHOR:` / `ANCHOR_END:`
     comments; do not add new ones.
1. **Make code readable for users:** the audience of this guide are users of the
   project.
   - Prefer simple code.
   - Use idiomatic code.
   - Use well-known crates like `anyhow` to simplify the code.
   - Put all `use` declarations *before* the function signature, not inside the
     function body.
   - Prefer direct imports of symbols (e.g.,
     `use google_cloud_secretmanager_v1::client::SecretManagerService;`) instead
     of using module aliases (e.g.,
     `use google_cloud_secretmanager_v1 as secret_manager;`).
   - Break down large sample files with multiple examples into a directory
     containing separate module files for each function/example.
   - When creating new files, ensure the copyright boilerplate uses the current
     year.
1. **Faster iteration:** When making small changes verify the code in the
   `samples/` crate compiles and is formatted. Skip linting and tests:
   - Run `cargo fmt -p user-guide-samples`
   - Run `cargo check --all-features -p user-guide-samples`
1. **Test the Samples:** Always verify that the code in the `samples/` crate
   compiles, passes linting, and formatting checks.
   - Run `cargo fmt -p user-guide-samples`
   - Run `cargo check --all-features -p user-guide-samples`
   - Run `cargo clippy --all-features -p user-guide-samples`
   - Run `cargo test --all-features -p user-guide-samples`
1. **Formatting the Markdown:** use mdformat to format the `*.md` files.
   - If needed create a virtual environment with `python3 -m venv .venv`
   - If needed install `mdformat` using `source .venv/bin/activate` and then
     `pip install -r ci/requirements.txt` in that environment.
   - Run
     `git ls-files -z -- '*.md' ':!:**/testdata/**' ':!:**/generated/**' | xargs -0 mdformat`
