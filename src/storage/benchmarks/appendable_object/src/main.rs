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

//! Appendable object benchmark binary.

#[cfg(google_cloud_unstable_storage_bidi)]
#[path = "."]
mod app {
    mod args;
    mod metrics;
    mod reporter;
    mod scenarios;
    mod source;

    use args::Args;
    use clap::Parser;
    use google_cloud_storage::client::Storage;
    use reporter::MeasuredSample;
    use std::time::Duration;
    use uuid::Uuid;

    // At least 100 successful measured iterations are recommended so that percentile
    // calculations (specifically P99) correspond to at least 1 discrete sample.
    const RECOMMENDED_MIN_MEASURED_ITERATIONS: usize = 100;

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Phase {
        Warmup(usize),
        Measured(usize),
    }

    impl Phase {
        fn from_index(index: usize, warmup_iterations: usize) -> Self {
            if index < warmup_iterations {
                Self::Warmup(index + 1)
            } else {
                Self::Measured(index - warmup_iterations + 1)
            }
        }
    }

    fn requested_iterations_warning(measured_iterations: usize) -> Option<String> {
        (measured_iterations < RECOMMENDED_MIN_MEASURED_ITERATIONS).then(|| {
            format!(
                "WARNING: Running with fewer than {RECOMMENDED_MIN_MEASURED_ITERATIONS} measured iterations ({measured_iterations}); percentiles (P50/P90/P99) may lack statistical significance."
            )
        })
    }

    #[derive(Debug, Default)]
    struct RunStats {
        samples: Vec<MeasuredSample>,
        warmup_errors: usize,
        measured_errors: usize,
    }

    impl RunStats {
        fn completed_samples_warning(&self) -> Option<String> {
            let completed = self.samples.len();
            (completed < RECOMMENDED_MIN_MEASURED_ITERATIONS).then(|| {
                format!(
                    "WARNING: Completed {completed} successful measured iterations (fewer than {RECOMMENDED_MIN_MEASURED_ITERATIONS}); percentiles (P50/P90/P99) may lack statistical significance."
                )
            })
        }
        fn record(&mut self, phase: Phase, result: anyhow::Result<Duration>) {
            match (phase, result) {
                (Phase::Warmup(_), Ok(_)) => {}
                (Phase::Measured(iteration), Ok(latency)) => {
                    self.samples.push(MeasuredSample { iteration, latency });
                }
                (Phase::Warmup(_), Err(_)) => self.warmup_errors += 1,
                (Phase::Measured(_), Err(_)) => self.measured_errors += 1,
            }
        }

        fn finish(&self, args: &Args) -> anyhow::Result<()> {
            let latencies: Vec<Duration> = self.samples.iter().map(|s| s.latency).collect();
            let metrics = metrics::compute_metrics(&latencies);
            let report_result = reporter::report(
                metrics,
                &self.samples,
                self.warmup_errors,
                self.measured_errors,
                args,
            );
            if self.samples.is_empty() {
                let failure_summary = format!(
                    "all {} measured iterations failed (warmup errors: {}, measured errors: {})",
                    args.measured_iterations, self.warmup_errors, self.measured_errors
                );
                if let Err(report_err) = report_result {
                    return Err(report_err.context(format!(
                        "{failure_summary}; additionally failed to write benchmark report"
                    )));
                }
                anyhow::bail!("{failure_summary}");
            }
            report_result?;
            if let Some(warning) = self.completed_samples_warning() {
                eprintln!("{warning}");
            }
            Ok(())
        }
    }

    pub async fn run() -> anyhow::Result<()> {
        tracing_subscriber::fmt::init();
        let args = Args::parse();
        if args.measured_iterations == 0 {
            anyhow::bail!("Measured iterations must be greater than 0");
        }
        if let Some(warning) = requested_iterations_warning(args.measured_iterations) {
            eprintln!("{warning}");
        }

        let credentials = google_cloud_auth::credentials::Builder::default().build()?;
        let client = Storage::builder()
            .with_credentials(credentials)
            .build()
            .await?;

        run_scenario(&client, &args).await
    }

    async fn run_scenario(client: &Storage, args: &Args) -> anyhow::Result<()> {
        println!("Running Scenario 1: Steady-state append");
        println!(
            "Object Size: {} bytes, Chunk Size: {} bytes",
            args.object_size, args.chunk_size
        );
        println!(
            "Warmup iterations: {}, Measured iterations: {}",
            args.warmup_iterations, args.measured_iterations
        );

        let mut stats = RunStats::default();
        let total_iterations = args.warmup_iterations + args.measured_iterations;

        let formatted_bucket = format!("projects/_/buckets/{}", args.bucket_name);
        for i in 0..total_iterations {
            let phase = Phase::from_index(i, args.warmup_iterations);
            let object_name = format!("benchmark-appendable-object-{}", Uuid::new_v4());
            let result = scenarios::scenario_1_basic_steady_state(
                client,
                &formatted_bucket,
                &object_name,
                args.object_size,
                args.chunk_size,
            )
            .await;
            match (phase, &result) {
                (Phase::Warmup(n), Ok(elapsed)) => println!("Warmup {n:>2}: {elapsed:?}"),
                (Phase::Measured(n), Ok(elapsed)) => println!("Measured {n:>2}: {elapsed:?}"),
                (Phase::Warmup(n), Err(err)) => {
                    eprintln!("Error during warmup iteration {n}: {err:#}")
                }
                (Phase::Measured(n), Err(err)) => {
                    eprintln!("Error during measured iteration {n}: {err:#}")
                }
            }
            stats.record(phase, result);
        }

        stats.finish(args)
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use reporter::tests::find_single_file;
        use serde_json::{Value, json};

        fn test_args(output_dir: Option<String>) -> Args {
            Args {
                bucket_name: "test-bucket".to_string(),
                warmup_iterations: 2,
                measured_iterations: 3,
                object_size: 1024,
                chunk_size: 256,
                output_dir,
            }
        }

        #[test]
        fn phase_from_index_splits_warmup_and_measured() {
            // Arrange & Act & Assert.
            assert_eq!(Phase::from_index(0, 2), Phase::Warmup(1));
            assert_eq!(Phase::from_index(1, 2), Phase::Warmup(2));
            assert_eq!(Phase::from_index(2, 2), Phase::Measured(1));
            assert_eq!(Phase::from_index(3, 2), Phase::Measured(2));
            assert_eq!(Phase::from_index(0, 0), Phase::Measured(1));
        }

        #[test]
        fn low_sample_warnings_enforce_recommended_threshold() {
            // Arrange.
            let mut stats = RunStats::default();
            for i in 1..RECOMMENDED_MIN_MEASURED_ITERATIONS {
                stats.record(Phase::Measured(i), Ok(Duration::from_millis(1)));
            }
            stats.record(
                Phase::Measured(RECOMMENDED_MIN_MEASURED_ITERATIONS),
                Err(anyhow::anyhow!("measured error")),
            );

            // Act & Assert.
            assert!(requested_iterations_warning(99).is_some());
            assert!(requested_iterations_warning(100).is_none());
            assert!(
                stats
                    .completed_samples_warning()
                    .is_some_and(|w| w.contains("Completed 99"))
            );

            stats.record(
                Phase::Measured(RECOMMENDED_MIN_MEASURED_ITERATIONS + 1),
                Ok(Duration::from_millis(1)),
            );
            assert!(stats.completed_samples_warning().is_none());
        }

        #[test]
        fn warmup_only_failure_succeeds() -> anyhow::Result<()> {
            // Arrange.
            let dir = tempfile::tempdir()?;
            let args = test_args(Some(dir.path().to_string_lossy().into_owned()));
            let mut stats = RunStats::default();
            stats.record(Phase::Warmup(1), Err(anyhow::anyhow!("warmup error")));
            stats.record(Phase::Warmup(2), Ok(Duration::from_millis(50)));
            stats.record(Phase::Measured(1), Ok(Duration::from_millis(20)));
            stats.record(Phase::Measured(2), Ok(Duration::from_millis(40)));

            // Act.
            let result = stats.finish(&args);

            // Assert.
            assert!(result.is_ok(), "unexpected error: {result:?}");
            assert_eq!(stats.warmup_errors, 1);
            assert_eq!(stats.measured_errors, 0);
            assert_eq!(
                stats.samples,
                vec![
                    MeasuredSample {
                        iteration: 1,
                        latency: Duration::from_millis(20),
                    },
                    MeasuredSample {
                        iteration: 2,
                        latency: Duration::from_millis(40),
                    },
                ]
            );
            let json_path = find_single_file(dir.path(), "_summary.json");
            let parsed: Value = serde_json::from_str(&std::fs::read_to_string(json_path)?)?;
            assert_eq!(parsed.get("errors"), Some(&json!(1)));
            assert_eq!(parsed.get("warmup_errors"), Some(&json!(1)));
            assert_eq!(parsed.get("measured_errors"), Some(&json!(0)));
            assert_eq!(parsed.get("mean_latency_ms"), Some(&json!(30)));
            assert_eq!(parsed.get("metrics"), None);
            Ok(())
        }

        #[test]
        fn partial_measured_failure_succeeds() -> anyhow::Result<()> {
            // Arrange.
            let dir = tempfile::tempdir()?;
            let args = test_args(Some(dir.path().to_string_lossy().into_owned()));
            let mut stats = RunStats::default();
            stats.record(Phase::Warmup(1), Err(anyhow::anyhow!("warmup error")));
            stats.record(Phase::Measured(1), Ok(Duration::from_millis(10)));
            stats.record(Phase::Measured(2), Err(anyhow::anyhow!("measured error")));
            stats.record(Phase::Measured(3), Ok(Duration::from_millis(30)));

            // Act.
            let result = stats.finish(&args);

            // Assert.
            assert!(result.is_ok(), "unexpected error: {result:?}");
            assert_eq!(stats.warmup_errors, 1);
            assert_eq!(stats.measured_errors, 1);
            assert_eq!(
                stats.samples,
                vec![
                    MeasuredSample {
                        iteration: 1,
                        latency: Duration::from_millis(10),
                    },
                    MeasuredSample {
                        iteration: 3,
                        latency: Duration::from_millis(30),
                    },
                ]
            );
            let json_path = find_single_file(dir.path(), "_summary.json");
            let parsed: Value = serde_json::from_str(&std::fs::read_to_string(json_path)?)?;
            assert_eq!(parsed.get("errors"), Some(&json!(2)));
            assert_eq!(parsed.get("warmup_errors"), Some(&json!(1)));
            assert_eq!(parsed.get("measured_errors"), Some(&json!(1)));
            assert_eq!(parsed.get("mean_latency_ms"), Some(&json!(20)));
            let csv_path = find_single_file(dir.path(), "_raw.csv");
            assert_eq!(
                std::fs::read_to_string(csv_path)?,
                "iteration,latency_ms\n1,10\n3,30\n"
            );
            Ok(())
        }

        #[test]
        fn all_measured_failures_reports_then_returns_error() -> anyhow::Result<()> {
            // Arrange.
            let dir = tempfile::tempdir()?;
            let args = test_args(Some(dir.path().to_string_lossy().into_owned()));
            let mut stats = RunStats::default();
            stats.record(Phase::Warmup(1), Ok(Duration::from_millis(15)));
            stats.record(Phase::Warmup(2), Err(anyhow::anyhow!("warmup error")));
            stats.record(Phase::Measured(1), Err(anyhow::anyhow!("measured error 1")));
            stats.record(Phase::Measured(2), Err(anyhow::anyhow!("measured error 2")));
            stats.record(Phase::Measured(3), Err(anyhow::anyhow!("measured error 3")));

            // Act.
            let result = stats.finish(&args);

            // Assert.
            let err = result.expect_err("expected error when all measured iterations fail");
            assert!(
                err.to_string().contains("all 3 measured iterations failed"),
                "unexpected error message: {err}"
            );
            assert_eq!(stats.warmup_errors, 1);
            assert_eq!(stats.measured_errors, 3);
            assert!(stats.samples.is_empty());

            let json_path = find_single_file(dir.path(), "_summary.json");
            let parsed: Value = serde_json::from_str(&std::fs::read_to_string(json_path)?)?;
            assert_eq!(parsed.get("errors"), Some(&json!(4)));
            assert_eq!(parsed.get("warmup_errors"), Some(&json!(1)));
            assert_eq!(parsed.get("measured_errors"), Some(&json!(3)));
            assert_eq!(parsed.get("metrics"), Some(&Value::Null));
            assert_eq!(parsed.get("mean_latency_ms"), None);

            let csv_path = find_single_file(dir.path(), "_raw.csv");
            assert_eq!(std::fs::read_to_string(csv_path)?, "iteration,latency_ms\n");
            Ok(())
        }

        #[test]
        fn all_measured_failures_with_report_io_error_preserves_counts() -> anyhow::Result<()> {
            // Arrange.
            let file = tempfile::NamedTempFile::new()?;
            let invalid_dir = file.path().to_string_lossy().into_owned();
            let args = test_args(Some(invalid_dir.clone()));
            let mut stats = RunStats::default();
            stats.record(Phase::Warmup(1), Err(anyhow::anyhow!("warmup error")));
            stats.record(Phase::Measured(1), Err(anyhow::anyhow!("measured error 1")));
            stats.record(Phase::Measured(2), Err(anyhow::anyhow!("measured error 2")));
            stats.record(Phase::Measured(3), Err(anyhow::anyhow!("measured error 3")));

            // Act.
            let result = stats.finish(&args);

            // Assert.
            let err = result.expect_err("expected combined error");
            let full = format!("{err:#}");
            assert!(
                full.contains(
                    "all 3 measured iterations failed (warmup errors: 1, measured errors: 3)"
                ),
                "missing failure counts in error: {full}"
            );
            assert!(
                full.contains(&invalid_dir),
                "missing invalid output path in error: {full}"
            );
            Ok(())
        }
    }
}

#[cfg(google_cloud_unstable_storage_bidi)]
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    app::run().await
}

#[cfg(not(google_cloud_unstable_storage_bidi))]
fn main() -> anyhow::Result<()> {
    anyhow::bail!("This benchmark requires the 'google_cloud_unstable_storage_bidi' cfg flag.");
}

#[cfg(all(test, not(google_cloud_unstable_storage_bidi)))]
mod cfg_off_tests {
    #[test]
    fn main_without_bidi_cfg_returns_error() {
        // Arrange & Act.
        let result = super::main();

        // Assert.
        let err = result.expect_err("expected error without bidi cfg flag");
        assert!(
            err.to_string()
                .contains("google_cloud_unstable_storage_bidi"),
            "unexpected error message: {err}"
        );
    }
}
