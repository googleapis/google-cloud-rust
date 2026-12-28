# Architecture Guide

This document describes the high-level architecture of the Google Cloud Rust
Client libraries. Its main audience are developers and contributors making
changes and additions to these libraries. If you want to familiarize yourself
with the code in the `google-cloud-rust` project, you are at the right place.

While we expect users of the libraries may find this document useful, this
document does not change or define the public API. You can use this document to
understand how things work, or maybe to troubleshoot problems. You should not
depend on the implementation details described here to write your application.
Only the public API is stable, the rest is subject to change without notice.

## What these libraries do

The goal of the libraries is to provide idiomatic Rust libraries to access
services in [Google Cloud](https://cloud.google.com). All services are in scope.
We have over 200 libraries, covering most Google Cloud services.

What do we mean by idiomatic? We mean that Rust developers will find the APIs
familiar, or "natural", that these APIs will fit well with the rest of the Rust
ecosystem, and that very few new "concepts" are needed to understand how to use
these libraries.

More specifically, the functionality offered by these libraries include:

- Serialize and deserialize requests and responses: our customers should spend
  more time writing application code and less time dealing with message
  formatting.
- All RPCs are asynchronous and work well with [Tokio]. The clients do not own
  any threads and rely on the runtime for scheduling.
- It is not possible to start an RPC without providing the parameters needed to
  format the request (with [some limitations](#what-these-libraries-do-not-do)).
- Optional parameters can be provided as needed, there is no need to initialize
  parameters to their default values.
- The libraries convert pagination APIs into streams.
- The libraries convert long-running operations into an asynchronous function
  that simply returns the final outcome of the long-running operation.
  Applications that need more fine-grained control over the request can still do
  so.
- The application can define retry policies for all RPCs in a client and
  override the policies for specific requests.
- The libraries support best practices such as exponential backoff on retries
  and retry throttling.
- The libraries can be configured to log requests and responses, to help
  application developers troubleshoot their code.

## The structure of a client

A client is a Rust `struct` that implements the customer-facing functions to
make RPCs. Associated with each client there is a `Stub` trait.

Each function returns a "request builder". These builders provide functions to
set required and optional parameters. They also provide setters to configure the
request options (timeouts, retry policies, etc.). The application developer
calls `send()` to issue the request. This is an `async` function.

The `send()` function is a thin wrapper around a method of the `Stub` trait.
There are basically three implementations of the `Stub`:

- A `Transport` stub that serializes the request, sends it to the correct
  endpoint, receives the response (or error), deserializes either, and returns
  the response or error. The transport implements any retry loops or timeouts.
- A `Tracing` stub that is decorated for Tokio tracing and then calls the normal
  transport.
- Any mocks provided by the application for their own testing.

Hand-crafted clients that add outer retry or continuation loops (such as
optimistic-concurrency transaction runners or deferred-key lookups) coordinate
with the `Transport` retry policy so retry budgets never multiply. In
particular, `Aip194Strict` retries pre-RPC transient errors
(`Error::is_transient_and_before_rpc()`) even on non-idempotent requests, and
HTTP proxies or load balancers may return bare 502/503/504 responses without a
JSON `Status` payload; outer policies account for both.

## Pagination

When appropriate, request builders implement `by_page()` and `by_item()`
methods. Instead of returning a single response for a request, these provide a
stream of responses for paginated APIs (think `List*()`). The paginator
basically holds the original stub and can chain requests using the page token
returned in one response to get the next page in the subsequent request.

Paginators can also become an "item paginator", where the stream returns one
element at a time, instead of one page at a time.

## LRO Pollers

When appropriate, request builders implement a `poller()` method. Instead of
returning a single response for a request, these provide a stream of responses
for long-running operations (think `Create*()` when the operation is very slow).
Each item in the stream represents the status of the long-running operation,
until its final successful or unsuccessful completion.

For applications that do not care about the intermediate state of these
long-running operations the poller can be converted into a future that
automatically polls the operation until completion. The operation status is
polled periodically, with the period controlled by a policy. Likewise, the
poller continues on recoverable errors, and a policy controls what errors should
be treated as recoverable.

## Major design decisions

This section explains the rationale behind some of the major design choices in
the libraries.

### REST/JSON over gRPC

The libraries use REST/JSON to communicate with Google Cloud services, even for
services that support gRPC. This choice offers several benefits:

- **Stability:** The Protobuf implementation we use (Prost) introduces breaking
  changes when adding fields to a message. We wanted to avoid these breaks.
  Google's Protobuf was not ready when we designed the libraries, and its API is
  not very idiomatic (for good reasons).
- **Dependencies:** Using REST/JSON avoids a heavy dependency on gRPC and its
  associated native libraries, which can simplify the build process and reduce
  binary size.
- **Interoperability:** REST/JSON is universally supported and easier to debug
  with standard tools.

We use gRPC (via `tonic` and `prost`) for streaming RPCs and in hand-crafted
libraries where performance requires it (such as Storage, Pub/Sub, Spanner, and
BigQuery). In these cases, the `prost` wire types remain private to the crate so
they do not leak into the public API.

### Crate naming and versioning

Each Google Cloud service version has its own crate (for example,
`google-cloud-functions-v2`). This approach allows you to:

- **Use multiple versions simultaneously:** You can depend on different versions
  of the same service in the same project.
- **Manage service size:** Many services are very large; splitting them by
  version keeps individual crates more manageable.

### Namespace strategy

The libraries use a module-per-object strategy and specific client naming (for
example, `stub::SomeService`) to prevent name clashes. This design ensures that
future service updates or new objects don't conflict with existing code.

### Custom ProtoJSON serialization

Instead of relying on `serde` annotations, the libraries use manual ProtoJSON
serialization and deserialization. This choice is necessary to handle complex
requirements that `serde` cannot easily support, such as:

- **Oneof fields:** Handling duplicate `oneof` errors correctly.
- **Field masks:** Supporting precise field updates.
- **Well-known types:** Consistent handling of Protobuf well-known types across
  all services.
- **Unknown enum values:** Over REST/ProtoJSON, new server enum values arrive as
  strings (`wkt::internal::UnknownEnumValue::String`) rather than integers;
  codecs preserve both representations without coercing string unknowns to `0`.
- **Unrecognized `oneof` branches:** When a response echoes server-compiled
  protocol structures (such as continuation queries), unrecognized `oneof`
  message branches are retained opaquely so follow-up requests do not strip
  server state.

### Separate namespace for fields vs. options

The request builders have both `set_<field_name>()` setters and
`with_<option_name>()` setters. This is a bit awkward, but avoids name clashes
as RPC requests gain field names and we add new request options.

The rule is:

- `set_<field_name>()` changes the request payload, that is, the data sent to
  the service. For example, `set_generation()` or `set_page_size()`.
- `with_<option_name>()` changes how the client library behaves, without
  changing the payload. For example, `with_retry_policy()`,
  `with_attempt_timeout()`, `with_idempotency()`, or `with_tracing()`.

Each subset evolves independently: services add fields to requests, and we add
new options to the client libraries. Keeping them in separate namespaces ensures
that neither can introduce a name clash with the other.

The rule applies to hand-written crates too, including request types used by
stubs and any builders or runners that configure requests. Client builders only
configure the behavior of the client, so their functions use `with_*()`.

### Environment variables override client options

When both an environment variable and a programmatic `ClientBuilder` option
configure the same client setting—such as `GOOGLE_CLOUD_UNIVERSE_DOMAIN` vs.
`with_universe_domain()`, `GOOGLE_CLOUD_RUST_LOGGING` vs. `with_tracing()`,
service `*_EMULATOR_HOST` variables vs. `with_endpoint()` and
`with_credentials()`, or service-specific tuning variables (such as
`SPANNER_NUM_CHANNELS`, `SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL`, and
`SPANNER_DISABLE_BUILTIN_METRICS`)—the environment variable takes higher
precedence.

Giving environment variables higher precedence lets operators and test runners
redirect, tune, or instrument application code that already configures explicit
endpoints, universe domains, credentials, or client options without modifying or
recompiling the application. When a `*_EMULATOR_HOST` variable is set:

- It overrides `with_endpoint()`, `with_credentials()`,
  `with_universe_domain()`, and `GOOGLE_CLOUD_UNIVERSE_DOMAIN`.
- It unconditionally replaces explicit credentials with anonymous credentials so
  production tokens are never sent over plaintext HTTP to an emulator, and it
  bypasses universe-domain matching against credentials.
- If it is set to an empty or whitespace-only string, a malformed URI, or a
  non-`http://` scheme, `ClientBuilder::build()` must fail fast with an error
  instead of silently falling back to production. (By contrast, empty or
  whitespace-only tuning variables such as `SPANNER_NUM_CHANNELS` or
  `SPANNER_DISABLE_BUILTIN_METRICS` are treated as unset.)

Tests that exercise explicit endpoints, credentials, or client defaults must
isolate ambient environment variables (for example, with
`scoped_env::ScopedEnv`).

### Auth library

The main type in the auth library (`Credentials`) returns a [CacheableResource]
of headers. This is needed to support:

- Some authentication flows do not use access tokens (notably API Keys).
- Some authentication flows require more than one header.
- The access tokens in Google Cloud are always time-limited.
- The caller may want to compute a value from the headers and cache that
  computed value.

If you want a simplified API, use [AccessTokenCredentials]. If you use
`CacheableResource` directly, keep in mind that all credential types already
cache the tokens. The `CacheableResource` is so you can cache values derived
from the data in `CacheableResource` and only update the derived value as
needed.

### Hidden HTTP client

We use the `reqwest` crate in the implementation of the client libraries, but do
not provide a mechanism to change or configure this implementation. We
anticipate switching to a different HTTP implementation in the future, and want
to avoid breaking changes when we do.

## What these libraries do not do

### No client-side validation

The client libraries only validate requests to the degree it is necessary to
successfully send them. No attempt is made to verify the contents of the request
are valid, or even complete.

The libraries cannot fully validate a request before sending it. This is
obviously true and unavoidable in distributed systems: requests can fail, even
if they have required parameters, and where all the parameters are well
formatted: the caller may not have the required permissions, or the requirements
for the request may have changed since the library was released.

A counter argument is that it is desirable to create client libraries that are
"hard to use incorrectly". It would be preferable to detect missing parameters
on the client-side, or even better, to avoid the problem by including all
required parameters as part of the function signature. In practice, this does
not work well:

- Computing if all required parameters are present may require reimplementing
  server-side functionality: many services require a parameter depending on the
  presence or even the value of other parameters.
- While many Google services provide documentation hints to indicate what
  parameters are required, these hints may change over time: a required
  parameter may become optional. We think that breaking changes in such cases
  (e.g. removing the parameter from the function signature) are not the best
  experience.

Likewise, there are a few parameters that are documented as "output only" or
"immutable". Removing the setters for these parameters could be useful to avoid
mistakes. However, the number of cases where this would change the client
library is very small (maybe a dozen across thousands of functions). The
additional complexity in the implementation, and some fields that are
incorrectly documented discouraged us from pursuing the setters for these
fields.

### Localize error messages

The error messages (if any) are delivered without change from the service. If
the service localizes the messages the client will provide these messages in the
response.

## How is this code created?

Most client libraries are automatically generated from the Protobuf
specification of the service API. We create one Rust crate for each Protobuf
package. This means that some crates contain only types used by one or more
service APIs. But in general, each crate contains a client library.

Some services (such as Storage, Pub/Sub, Spanner, and BigQuery) have
hand-crafted libraries that wrap generated code to provide higher-level,
service-specific APIs.

## Where is the code?

The code is structured to easily distinguish automatically generated code from
hand-crafted code. The main directories are:

- `src/generated/*`: the generated libraries.
- `src/auth`: the authentication library.
- `src/wkt`: well-known types shared by all the generated and hand-crafted
  libraries. Notably, this includes some generated code in
  `src/wkt/src/generated`.
- `src/gax`: common components shared by all clients. Notably, this is where the
  error handling code resides, as well as the retry, backoff, and polling
  policies. Most types in this crate are intended for use by application
  developers.
- `src/gax-internal`: implementation details shared by multiple client
  libraries. Types in this crate are **not** intended for application developers
  to use.
- `src/lro`: support code for long-running operations.
- `src/bigquery`, `src/bigquery-derive`, `src/datastore`, `src/firestore`,
  `src/pubsub`, `src/spanner`, `src/storage`: hand-crafted client libraries (and
  associated proc-macro helpers) for services that benefit from custom,
  high-level APIs. Any generated code used internally by these libraries lives
  in `src/*/src/generated`.
- `tests/integration`: the integration tests. These run against production and
  validate (using a small number of services) that the generator produces
  working code.
- `tests/endurance`: a smoke test for leaks or crashes. This test executes many
  RPCs in the generated code, the expectation is that we can complete over one
  billion requests without crashes, panics, or memory leaks.
- `tests/integration-auth`: the auth library integration tests. These run
  against production and validate (using a small number of services) that the
  different authentication flows work as expected.
- `tests/protojson-conformance`: validate our JSON parsing using the ProtoJSON
  conformance tests.
- `doc/contributor`: contributor how-to guides (including generated code
  maintenance and development environment setup).
- `guide/src`: a minimal mdBook landing page (with redirects in
  `guide/book.toml`) forwarding legacy `googleapis.github.io/google-cloud-rust`
  links to the migrated user guide on `docs.cloud.google.com`.
- `guide/samples`: the code samples for the user guide. In general, we want the
  code samples to be at least compiled.

[accesstokencredentials]: https://docs.rs/google-cloud-auth/latest/google_cloud_auth/credentials/struct.AccessTokenCredentials.html
[cacheableresource]: https://docs.rs/google-cloud-auth/latest/google_cloud_auth/credentials/enum.CacheableResource.html
[tokio]: https://tokio.rs
