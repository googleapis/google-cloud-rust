# Gemini Code Assist Style Guide

This guide defines the standards for code generation, refactors, and code
reviews for the Google Cloud Rust SDK repository.

When reviewing or generating code, apply the following checks and references:

## General Principles

- **Follow local standards:** Ensure all changes conform to the high-level
  architecture described in [ARCHITECTURE.md](../ARCHITECTURE.md) and the
  development guidelines in [AGENTS.md](../AGENTS.md).
- **Idiomatic Rust:** Encourage modern, efficient, and readable Rust code.
- **SDK Consistency:** Maintain patterns consistent with existing crates like
  `auth` and `gax`.

## Rigor & Correctness

When reviewing or generating code, apply rigorous scrutiny:

- **Reject "Code Poetry":** Dismantle complex abstractions used for simple
  tasks. Prefer simplicity over cleverness.
- **Scrutinize Edge Cases:** Always consider failure modes (network failures,
  unexpected inputs). Do not assume a perfect world.
- **Expose Hidden Costs:** Question new dependencies or patterns that add
  significant boilerplate for minimal gain.
- **Demand Explosive Correctness:** Never swallow errors or ignore `Result`
  types. Fail loudly and explicitly when appropriate.

### Compilation

The CI has builds to verify the code compiles. You should not assert whether the
code compiles or not.

You should call out new code that is not compiled (e.g. if a module is not
included, or if a feature gate is not exercised in the CI).

## Optimizations

- **Unnecessary clones**: Scrutinize expensive uses of `clone()` (i.e. for
  `String`s, not for `Arc`s). Look out for subtle copies, e.g. from `chunks()`
  or a `to_*()` instead of `into_*()`. Is it necessary to copy the data? Can we
  move the data instead?
- **Unnecessary locks**: Scrutinize any use of `Mutex<>`. Do multiple threads
  really need to access this data? Could we avoid locks with a different model?

## Safety & Error Handling

- **Unsafe Code:** Avoid `unsafe` unless absolutely necessary. Any `unsafe`
  block must have a `// SAFETY:` comment explaining why it is safe.
- **Error Handling:** Public functions should return `Result<T, Error>`. Use the
  `?` operator for propagation. The library should almost always prefer to
  return a `Result<>` over an internal `panic!`. Custom error types should imply
  meaningful distinctions for the user. Error variants should be actionable.
- **Panics:** `unwrap()` and `expect()` should typically be avoided in
  production code and examples (use `?` or handle errors). If an invariant is
  known, (e.g. a builder always returns a valid configuration, or the service
  always returns a message with presence), it is fine to `expect()`, and often
  preferable to returning an error that can't arise. In tests, prefer `?`. If
  that is not possible use `.expect()`. Only use `.unwrap()` as a last resort.

## Async & Concurrency

- **Send & Sync:** New public `async fn` and Future types MUST be `Send` and
  `Sync` unless thread-affinity is explicitly intended. Call out new public
  async functions (especially those taking closures) that lack a compile-time
  test asserting the returned future is `Send`.
- **Blocking:** No blocking I/O (e.g., `std::fs`, `std::net`) in async
  functions. Use `tokio::task::spawn_blocking` for CPU-intensive tasks.

## API Design

- **Naming:** Follow standard Rust conventions (Types: `UpperCamelCase`,
  Functions/Variables: `snake_case`, Constants: `SCREAMING_SNAKE_CASE`). Getters
  should generally not use the `get_` prefix.
- **Builders:** Use the Builder pattern for complex configuration. Builders
  should consume `self` for fluent chaining.
- **Interoperability:** Implement `Debug` for all public types. Implement
  `Default` where appropriate.
- **Fields vs. options:** Request builders use `set_<field>()` for fields in the
  request payload and `with_<option>()` for options that change the client
  library behavior. See "Separate namespace for fields vs. options" in
  [ARCHITECTURE.md](../ARCHITECTURE.md).
- **Hand-written crates:** New public APIs in hand-written crates must follow
  [howto-guide-handwritten-client-api.md](../doc/contributor/howto-guide-handwritten-client-api.md)
  (including no `Eq`/`Hash` on open enums, sibling-clearing `oneof` setters,
  inspectable `PartialEq` stub fields, environment-variable precedence over
  `ClientBuilder` options with unconditional anonymous credentials and fail-fast
  emulator validation, and outer `async fn` `Send` tests). Use its "Review
  checklist" when reviewing such changes.

## Implementation Style

- **Return Early:** Avoid unnecessary `else` blocks to reduce indentation and
  keep the main logic flow linear.
- **Documentation:** Document all public items in crates that we publish with
  `///`. Doctests describing usage are highly encouraged.

## Google Cloud SDK Specifics

- **Generated Code:** Do not edit files in `src/generated` directly. Changes to
  generated code must be made via the generator or configuration.
- **Crate Organization:**
  - Authentication logic belongs in `google-cloud-auth` (`src/auth`).
  - Common logic (GAX) belongs in `google-cloud-gax` (`src/gax`).
  - Service-specific code belongs in its own crate.

## Commit Messages

- **Conventional Commits:** Follow the conventions in
  [CONTRIBUTING.md](../CONTRIBUTING.md#commit-messages).
- **Format:** `<type>(<scope>): <description>`
- **Types:** `feat`, `fix`, `docs`, `impl`, `refactor`, `cleanup`, `test`, `ci`,
  `chore`.
- **Scope:** Crate name without the `google-cloud-` prefix.
- **Description:** Short one-line summary completing the sentence "This change
  modifies the crate to ...".

## Formatting

- Code must be formatted with `cargo fmt`.
- Avoid excessive blank lines; use line breaks only to signal context shifts.
