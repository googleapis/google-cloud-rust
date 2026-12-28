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
    use std::time::Duration;
    use uuid::Uuid;

    // At least 100 successful measured iterations are recommended so that percentile
    // calculations (specifically P99) correspond to at least 1 discrete sample.
    const RECOMMENDED_MIN_MEASURED_ITERATIONS: usize = 100;

    #[derive(Debug, Default)]
    struct RunStats {
        latencies: Vec<Duration>,
        warmup_errors: usize,
        measured_errors: usize,
    }

    impl RunStats {
        fn record(&mut self, warmup: bool, result: anyhow::Result<Duration>) {
            match result {
                Ok(elapsed) => {
                    if !warmup {
                        self.latencies.push(elapsed);
                    }
                }
                Err(_) => {
                    if warmup {
                        self.warmup_errors += 1;
                    } else {
                        self.measured_errors += 1;
                    }
                }
            }
        }

        fn finish(&self, args: &Args) -> anyhow::Result<()> {
            let metrics = metrics::compute_metrics(&self.latencies);
            reporter::report(
                metrics,
                &self.latencies,
                self.warmup_errors,
                self.measured_errors,
                args,
            )?;
            if self.latencies.is_empty() {
                anyhow::bail!(
                    "all {} measured iterations failed (warmup errors: {}, measured errors: {})",
                    args.measured_iterations,
                    self.warmup_errors,
                    self.measured_errors
                );
            }
            if self.latencies.len() < RECOMMENDED_MIN_MEASURED_ITERATIONS {
                eprintln!(
                    "WARNING: Completed {} successful measured iterations (fewer than {RECOMMENDED_MIN_MEASURED_ITERATIONS}); percentiles (P50/P90/P99) may lack statistical significance.",
                    self.latencies.len()
                );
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
            let warmup = i < args.warmup_iterations;
            let object_name = format!("benchmark-appendable-object-{}", Uuid::new_v4());
            let result = scenarios::scenario_1_basic_steady_state(
                client,
                &formatted_bucket,
                &object_name,
                args.object_size,
                args.chunk_size,
            )
            .await;
            match &result {
                Ok(elapsed) => {
                    if warmup {
                        println!("Warmup {:>2}: {:?}", i + 1, elapsed);
                    } else {
                        println!(
                            "Measured {:>2}: {:?}",
                            i - args.warmup_iterations + 1,
                            elapsed
                        );
                    }
                }
                Err(err) => {
                    if warmup {
                        eprintln!("Error during warmup iteration {}: {err:#}", i + 1);
                    } else {
                        eprintln!(
                            "Error during measured iteration {}: {err:#}",
                            i - args.warmup_iterations + 1
                        );
                    }
                }
            }
            stats.record(warmup, result);
        }

        stats.finish(args)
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
