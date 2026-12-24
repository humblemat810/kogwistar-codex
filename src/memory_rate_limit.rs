//! Backend rate-limit guard behind the `RateLimitGuard` seam.
//!
//! The vendor guard fetches the ChatGPT backend rate-limit snapshots
//! through the codex-backend auth context and treats a missing auth or a
//! backend error as `unwrap_or(true)` (fail-open through the orchestrator).
//! This seam injects the snapshot source, because the backend client needs
//! the vendor auth plumbing this library does not own; with no source or no
//! snapshot the guard returns `Err`, which the orchestrator still treats as
//! fail-open, mirroring the vendor outcome.

use std::sync::Arc;

use anyhow::{Result, bail};
use async_trait::async_trait;
use codex_protocol::protocol::{RateLimitSnapshot, RateLimitWindow};

use crate::memory_startup_pipeline::RateLimitGuard;

/// Seam for the backend rate-limit snapshot fetch.
#[async_trait]
pub trait BackendRateLimitSource: Send + Sync {
    async fn fetch_snapshot(&self) -> Result<Option<RateLimitSnapshot>>;
}

/// Kogwistar-backed mirror of the vendor startup quota check.
pub struct BackendRateLimitGuard {
    source: Option<Arc<dyn BackendRateLimitSource>>,
    min_remaining_percent: i64,
}

impl BackendRateLimitGuard {
    pub fn new(
        source: Option<Arc<dyn BackendRateLimitSource>>,
        min_remaining_percent: i64,
    ) -> Self {
        Self {
            source,
            min_remaining_percent,
        }
    }
}

#[async_trait]
impl RateLimitGuard for BackendRateLimitGuard {
    async fn rate_limits_ok(&self) -> Result<bool> {
        // Mirror the vendor: without a codex-backend auth context there is
        // no snapshot to check, and the orchestrator turns the error into
        // the vendor's fail-open `unwrap_or(true)`.
        let Some(source) = &self.source else {
            bail!("no backend rate-limit source is wired; memory startup cannot verify quotas");
        };
        let Some(snapshot) = source.fetch_snapshot().await? else {
            bail!("backend returned no rate-limit snapshot; memory startup cannot verify quotas");
        };
        Ok(snapshot_allows_startup(
            &snapshot,
            self.min_remaining_percent,
        ))
    }
}

/// Mirror of the vendor `snapshot_allows_startup`.
fn snapshot_allows_startup(snapshot: &RateLimitSnapshot, min_remaining_percent: i64) -> bool {
    if snapshot.rate_limit_reached_type.is_some() {
        return false;
    }
    let max_used_percent = 100.0 - min_remaining_percent.clamp(0, 100) as f64;
    window_allows_startup(snapshot.primary.as_ref(), max_used_percent)
        && window_allows_startup(snapshot.secondary.as_ref(), max_used_percent)
}

fn window_allows_startup(window: Option<&RateLimitWindow>, max_used_percent: f64) -> bool {
    match window {
        Some(window) => window.used_percent <= max_used_percent,
        None => true,
    }
}
