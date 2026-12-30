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

use clap::{Parser, ValueEnum};
use jiff::fmt::friendly::SpanParser;
use std::path::PathBuf;
use std::time::Duration;

const DESCRIPTION: &str = concat!(
    "A benchmark and endurance test runner for the Rust BigQuery client library.\n\n",
    "Supports fixed-iteration benchmarking (measuring P50/P90/P99 latencies) and\n",
    "long-running endurance tests with OpenTelemetry trace and metric export."
);

/// Preset query scenarios for benchmarking.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, ValueEnum)]
pub enum ScenarioName {
    /// Zero-dependency synthetic query generating 100,000 structured rows via UNNEST(GENERATE_ARRAY(1, 100000)).
    #[value(name = "synthetic-100k")]
    #[default]
    Synthetic100k,
    /// Zero-dependency synthetic query generating 10,000 structured rows.
    #[value(name = "synthetic-10k")]
    Synthetic10k,
    /// Zero-dependency synthetic query generating 6,000,000 structured rows.
    #[value(name = "synthetic-6m")]
    Synthetic6m,
    /// Scans up to 50,000 rows from `bigquery-public-data.usa_names.usa_1910_2013`.
    #[value(name = "usa-names-scan")]
    UsaNamesScan,
    /// Aggregation query grouping 5.5M rows by state and gender from `bigquery-public-data.usa_names.usa_1910_2013`.
    #[value(name = "usa-names-agg")]
    UsaNamesAgg,
    /// Aggregation query on `bigquery-public-data.samples.wikipedia`.
    #[value(name = "wikipedia-agg")]
    WikipediaAgg,
    /// Custom SQL query provided via `--sql` or `--sql-file`.
    #[value(name = "custom")]
    Custom,
}

/// Wire format requested for `jobs.query` responses.
#[cfg(google_cloud_unstable_bigquery_arrow)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, ValueEnum)]
pub enum ResultsFormat {
    /// Standard JSON query results.
    #[default]
    Json,
    /// Apache Arrow query results.
    Arrow,
}

/// Runs the BigQuery benchmark and endurance test suite.
#[derive(Clone, Debug, Parser)]
#[command(version, about, long_about = DESCRIPTION)]
pub struct Args {
    /// The Google Cloud Project ID used for BigQuery billing and OpenTelemetry export.
    ///
    /// If not provided, the default project from Application Default Credentials or
    /// the `GOOGLE_CLOUD_PROJECT` environment variable will be used.
    #[arg(long, env = "GOOGLE_CLOUD_PROJECT")]
    pub project_id: Option<String>,

    /// The geographic location for BigQuery datasets and job execution (e.g. `US`, `EU`).
    #[arg(long, default_value = "US")]
    pub location: String,

    /// The query workload scenario to run.
    #[arg(long, value_enum, default_value_t = ScenarioName::Synthetic100k)]
    pub scenario: ScenarioName,

    /// Custom SQL query string (required if `--scenario custom` and `--sql-file` is not set).
    #[arg(long)]
    pub sql: Option<String>,

    /// Path to a file containing custom SQL query.
    #[arg(long)]
    pub sql_file: Option<PathBuf>,

    /// Number of concurrent worker tasks running query loops.
    #[arg(long, default_value_t = 1)]
    pub task_count: usize,

    /// Number of query iterations per worker task.
    ///
    /// If neither `--iterations` nor `--duration` is set, the benchmark runs indefinitely until interrupted (Ctrl+C).
    #[arg(long)]
    pub iterations: Option<u64>,

    /// Total runtime duration for the benchmark or endurance test (e.g. "30s", "10m", "2h").
    ///
    /// When set, tasks will continue executing queries until the duration expires.
    #[arg(long, value_parser = |s: &str| SpanParser::new().parse_unsigned_duration(s))]
    pub duration: Option<Duration>,

    /// The maximum number of rows per page returned from BigQuery.
    #[arg(long)]
    pub page_size: Option<u32>,

    /// Whether to consume all returned rows by iterating over the stream (`read().next().await`).
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    pub read_results: bool,

    /// Whether to enable BigQuery query results cache. Defaults to false so queries always execute against storage.
    #[arg(long, default_value_t = false, action = clap::ArgAction::Set)]
    pub use_query_cache: bool,

    /// Whether to enable BigQuery Storage Read API acceleration.
    #[cfg(google_cloud_unstable_bigquery_storage_read)]
    #[arg(long, default_value_t = false, action = clap::ArgAction::Set)]
    pub storage_read: bool,

    /// Query results format for `jobs.query` (`json` or `arrow`).
    #[cfg(google_cloud_unstable_bigquery_arrow)]
    #[arg(long, value_enum, default_value_t = ResultsFormat::Json)]
    pub format: ResultsFormat,

    /// Ramp-up delay between spawning subsequent worker tasks to prevent thundering herd.
    #[arg(long, value_parser = |s: &str| SpanParser::new().parse_unsigned_duration(s), default_value = "250ms")]
    pub rampup_period: Duration,

    /// Timeout for an individual query iteration (including send, until_done, and row streaming).
    #[arg(long, value_parser = |s: &str| SpanParser::new().parse_unsigned_duration(s), default_value = "120s")]
    pub query_timeout: Duration,

    /// Directory where raw CSV samples and summary JSON metrics will be written.
    #[arg(long)]
    pub output_dir: Option<PathBuf>,

    /// Custom OpenTelemetry collector endpoint for traces and metrics.
    ///
    /// Defaults to `https://telemetry.googleapis.com` if `--project-id` is provided.
    #[arg(long)]
    pub otlp_endpoint: Option<String>,
}

impl Args {
    /// Validates the command line arguments.
    pub fn validate(&self) -> anyhow::Result<()> {
        if self.task_count == 0 {
            anyhow::bail!("--task-count must be at least 1");
        }
        if self.scenario == ScenarioName::Custom && self.sql.is_none() && self.sql_file.is_none() {
            anyhow::bail!(
                "When using `--scenario custom`, either `--sql` or `--sql-file` must be provided."
            );
        }
        // Rejected even when `--duration` is set: the task loop breaks on
        // `iteration >= 0` before running anything, producing an empty report.
        if self.iterations == Some(0) {
            anyhow::bail!("--iterations must be greater than 0");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_zero_iterations_rejected() {
        let args = Args::parse_from(["bigquery-benchmark-queries", "--iterations", "0"]);
        assert!(args.validate().is_err());

        // Also rejected alongside --duration: the task loop would exit immediately.
        let args = Args::parse_from([
            "bigquery-benchmark-queries",
            "--iterations",
            "0",
            "--duration",
            "5m",
        ]);
        assert!(args.validate().is_err());
    }

    #[test]
    fn test_parse_durations() -> anyhow::Result<()> {
        let args = Args::try_parse_from(["bigquery-benchmark-queries"])?;
        assert_eq!(args.duration, None);
        assert_eq!(args.rampup_period, Duration::from_millis(250));
        assert_eq!(args.query_timeout, Duration::from_secs(120));

        let args = Args::try_parse_from([
            "bigquery-benchmark-queries",
            "--duration=24h",
            "--rampup-period=1s",
            "--query-timeout=2m 30s",
        ])?;
        assert_eq!(args.duration, Some(Duration::from_secs(86_400)));
        assert_eq!(args.rampup_period, Duration::from_secs(1));
        assert_eq!(args.query_timeout, Duration::from_secs(150));

        assert!(Args::try_parse_from(["bigquery-benchmark-queries", "--duration=-1s"]).is_err());
        Ok(())
    }
}
