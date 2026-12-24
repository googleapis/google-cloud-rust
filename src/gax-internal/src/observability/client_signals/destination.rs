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

#[cfg(test)]
mod tests;

use crate::observability::{GCP_RESOURCE_DESTINATION_ID, GCP_RESOURCE_DESTINATION_LOCATION};
use std::fmt;
use std::sync::Arc;
use tracing::Span;

/// Describes the resource targeted by a request.
///
/// # Example
/// ```
/// # use google_cloud_gax_internal::observability::ResourceDestination;
/// let resource = ResourceDestination::default()
///     .set_id("//test.googleapis.com/projects/sample")
///     .set_location("us-east1");
/// assert_eq!(resource.location(), Some("us-east1"));
/// ```
#[derive(Clone, Debug, Default, PartialEq)]
#[non_exhaustive]
pub struct ResourceDestination {
    id: Option<String>,
    location: Option<String>,
}

impl ResourceDestination {
    /// Returns the resource identifier, if known.
    pub fn id(&self) -> Option<&str> {
        self.id.as_deref()
    }

    /// Sets the resource identifier.
    pub fn set_id(mut self, id: impl Into<String>) -> Self {
        self.id = Some(id.into());
        self
    }

    /// Returns the resource location, if known.
    pub fn location(&self) -> Option<&str> {
        self.location.as_deref()
    }

    /// Sets the resource location.
    pub fn set_location(mut self, location: impl Into<String>) -> Self {
        self.location = Some(location.into());
        self
    }
}

/// Looks up the latest destination when a span ends.
///
/// Each attempt and the client request can call the same resolver. It must not
/// block or panic, as it runs during drop, including on cancellation. Do not
/// rely on side effects: disabled spans skip the lookup.
pub type DestinationResolver = Arc<dyn Fn() -> ResourceDestination + Send + Sync>;

/// Specifies when to record the resource destination on request and attempt spans.
///
/// An explicit destination replaces the request's resource name. If the known
/// or resolved destination has no ID, the span's destination ID stays empty.
#[derive(Clone)]
#[non_exhaustive]
pub enum DestinationAttributes {
    /// Record the available attributes when creating the span.
    Known(ResourceDestination),
    /// Resolve the destination when an enabled span's backfill guard is dropped.
    Deferred(DestinationResolver),
}

impl fmt::Debug for DestinationAttributes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Known(dest) => f.debug_tuple("Known").field(dest).finish(),
            Self::Deferred(_) => f.write_str("Deferred(..)"),
        }
    }
}

impl DestinationAttributes {
    /// Returns the attributes available at span creation without calling the resolver.
    pub fn known(&self) -> Option<&ResourceDestination> {
        match self {
            Self::Known(destination) => Some(destination),
            Self::Deferred(_) => None,
        }
    }

    /// Creates a guard for a deferred destination on an enabled span.
    ///
    /// Returns `None` for a known destination or a [disabled span][Span::is_disabled].
    /// This checks `tracing` filtering, not OpenTelemetry sampling. Disabled spans
    /// skip the lookup even when `tracing` forwards records to `log`.
    ///
    /// Declare both destination fields when creating the span, as shown in
    /// [`DestinationBackfill`]. The span ignores undeclared fields.
    #[must_use = "dropping the guard immediately resolves the destination"]
    pub fn backfill(&self, span: &Span) -> Option<DestinationBackfill> {
        if span.is_disabled() {
            return None;
        }
        match self {
            Self::Known(_) => None,
            Self::Deferred(resolve) => Some(DestinationBackfill {
                span: span.clone(),
                resolve: resolve.clone(),
            }),
        }
    }
}

/// Records the resolved destination once, before releasing its span.
///
/// # Example
/// ```
/// # use google_cloud_gax_internal::observability::{DestinationAttributes, ResourceDestination};
/// # use std::sync::Arc;
/// # use tracing::field::Empty;
/// let span = tracing::info_span!("request",
///     "gcp.resource.destination.id" = Empty,
///     "gcp.resource.destination.location" = Empty,
/// );
/// let resolve = Arc::new(|| ResourceDestination::default().set_location("us-east1"));
/// let guard = DestinationAttributes::Deferred(resolve).backfill(&span).map(Arc::new);
/// ```
///
/// [`DestinationAttributes::backfill`] returns no guard for disabled spans.
/// Share the guard with a response stream using [`Arc`]. Only the last owner
/// triggers the lookup, even when the request future is cancelled.
#[must_use = "dropping the guard immediately resolves the destination"]
pub struct DestinationBackfill {
    span: Span,
    resolve: DestinationResolver,
}

impl fmt::Debug for DestinationBackfill {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self { span, resolve: _ } = self;
        f.debug_struct("DestinationBackfill")
            .field("span", span)
            .finish_non_exhaustive()
    }
}

impl Drop for DestinationBackfill {
    fn drop(&mut self) {
        let destination = (self.resolve)();
        tracing::record_all!(
            self.span,
            { GCP_RESOURCE_DESTINATION_ID } = destination.id(),
            { GCP_RESOURCE_DESTINATION_LOCATION } = destination.location()
        );
    }
}

// Snapshot operations share the destination without copying strings or invoking user code.
pub(super) struct RecordedDestination(pub(super) Arc<DestinationAttributes>);

impl Clone for RecordedDestination {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl fmt::Debug for RecordedDestination {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl PartialEq for RecordedDestination {
    fn eq(&self, other: &Self) -> bool {
        use DestinationAttributes::{Deferred, Known};
        match (self.0.as_ref(), other.0.as_ref()) {
            (Known(a), Known(b)) => a == b,
            (Deferred(a), Deferred(b)) => Arc::ptr_eq(a, b),
            _ => false,
        }
    }
}

// A public snapshot never exposes or invokes the callback, even after unwinding.
impl std::panic::RefUnwindSafe for RecordedDestination {}
impl std::panic::UnwindSafe for RecordedDestination {}
