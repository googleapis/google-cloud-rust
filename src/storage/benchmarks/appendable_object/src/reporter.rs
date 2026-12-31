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

use super::args::Args;
use super::metrics::Metrics;
use anyhow::Context;
use std::fmt;
use std::fs::File;
use std::io::Write;
use std::path::Path;
use std::time::Duration;

/// A single successful measured iteration paired with its 1-based iteration index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MeasuredSample {
    /// 1-based measured iteration index matching console output.
    pub iteration: usize,
    /// Measured latency for this iteration.
    pub latency: Duration,
}

/// Holds the structured results and parameters for a benchmark run.
#[derive(Debug)]
pub struct BenchmarkReport<'a> {
    /// Name of the benchmark scenario executed.
    pub scenario: &'a str,
    /// Object size in bytes.
    pub object_size: usize,
    /// Chunk size in bytes.
    pub chunk_size: usize,
    /// Number of warmup iterations.
    pub warmup_iterations: usize,
    /// Number of measured iterations.
    pub measured_iterations: usize,
    /// Total number of error occurrences recorded (warmup + measured).
    pub errors: usize,
    /// Number of error occurrences recorded during warmup iterations.
    pub warmup_errors: usize,
    /// Number of error occurrences recorded during measured iterations.
    pub measured_errors: usize,
    /// Calculated latency metrics (if any measured iterations succeeded).
    pub metrics: Option<Metrics>,
}

impl fmt::Display for BenchmarkReport<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "-----------------------------------------")?;
        writeln!(f, "Scenario:            {}", self.scenario)?;
        writeln!(f, "Object Size:         {} bytes", self.object_size)?;
        writeln!(f, "Chunk Size:          {} bytes", self.chunk_size)?;
        writeln!(f, "Warmup Iterations:   {}", self.warmup_iterations)?;
        writeln!(f, "Measured Iterations: {}", self.measured_iterations)?;
        writeln!(f, "Errors Recorded:     {}", self.errors)?;
        writeln!(f, "Warmup Errors:       {}", self.warmup_errors)?;
        writeln!(f, "Measured Errors:     {}", self.measured_errors)?;
        if let Some(m) = &self.metrics {
            writeln!(f, "Mean Latency:         {:?}", m.mean)?;
            writeln!(f, "P50 (Median) Latency: {:?}", m.p50)?;
            writeln!(f, "P90 Latency:          {:?}", m.p90)?;
            writeln!(f, "P99 Latency:          {:?}", m.p99)?;
        } else {
            writeln!(f, "No metrics to report")?;
        }
        writeln!(f, "-----------------------------------------")
    }
}

impl BenchmarkReport<'_> {
    /// Prints the report summary to standard output.
    pub fn print_stdout(&self) {
        print!("{self}");
    }

    /// Writes the report summary in JSON format to a writer.
    pub fn write_json<W: Write>(&self, writer: &mut W) -> std::io::Result<()> {
        writeln!(writer, "{{")?;
        writeln!(writer, "  \"scenario\": \"{}\",", self.scenario)?;
        writeln!(writer, "  \"object_size_bytes\": {},", self.object_size)?;
        writeln!(writer, "  \"chunk_size_bytes\": {},", self.chunk_size)?;
        writeln!(
            writer,
            "  \"warmup_iterations\": {},",
            self.warmup_iterations
        )?;
        writeln!(
            writer,
            "  \"measured_iterations\": {},",
            self.measured_iterations
        )?;
        writeln!(writer, "  \"errors\": {},", self.errors)?;
        writeln!(writer, "  \"warmup_errors\": {},", self.warmup_errors)?;
        writeln!(writer, "  \"measured_errors\": {},", self.measured_errors)?;
        if let Some(m) = &self.metrics {
            writeln!(writer, "  \"mean_latency_ms\": {},", m.mean.as_millis())?;
            writeln!(writer, "  \"p50_latency_ms\": {},", m.p50.as_millis())?;
            writeln!(writer, "  \"p90_latency_ms\": {},", m.p90.as_millis())?;
            writeln!(writer, "  \"p99_latency_ms\": {}", m.p99.as_millis())?;
        } else {
            writeln!(writer, "  \"metrics\": null")?;
        }
        writeln!(writer, "}}")
    }
}

/// Writes raw per-iteration latencies in CSV format to a writer.
pub fn write_csv<W: Write>(writer: &mut W, samples: &[MeasuredSample]) -> std::io::Result<()> {
    writeln!(writer, "iteration,latency_ms")?;
    for sample in samples {
        writeln!(
            writer,
            "{},{}",
            sample.iteration,
            sample.latency.as_millis()
        )?;
    }
    Ok(())
}

/// Formats and outputs the benchmark metrics to stdout and optionally to output files.
pub fn report(
    metrics: Option<Metrics>,
    samples: &[MeasuredSample],
    warmup_errors: usize,
    measured_errors: usize,
    args: &Args,
) -> anyhow::Result<()> {
    let report = BenchmarkReport {
        scenario: "scenario1_basic_steady_state",
        object_size: args.object_size,
        chunk_size: args.chunk_size,
        warmup_iterations: args.warmup_iterations,
        measured_iterations: args.measured_iterations,
        errors: warmup_errors + measured_errors,
        warmup_errors,
        measured_errors,
        metrics,
    };

    report.print_stdout();

    // If output directory is provided, write raw CSV and summary JSON.
    if let Some(dir_str) = args.output_dir.as_deref().filter(|s| !s.trim().is_empty()) {
        let timestamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let output_dir = Path::new(dir_str);
        std::fs::create_dir_all(output_dir).with_context(|| {
            format!(
                "failed to create output directory '{}'",
                output_dir.display()
            )
        })?;

        // Write raw per-iteration latencies CSV.
        let csv_path = output_dir.join(format!(
            "scenario1_s{}_c{}_{}_raw.csv",
            args.object_size, args.chunk_size, timestamp
        ));
        let mut csv_file = File::create(&csv_path)
            .with_context(|| format!("failed to create raw CSV file '{}'", csv_path.display()))?;
        write_csv(&mut csv_file, samples)
            .with_context(|| format!("failed to write raw CSV file '{}'", csv_path.display()))?;
        println!("Raw latencies written to {}", csv_path.display());

        // Write summary JSON.
        let json_path = output_dir.join(format!(
            "scenario1_s{}_c{}_{}_summary.json",
            args.object_size, args.chunk_size, timestamp
        ));
        let mut json_file = File::create(&json_path).with_context(|| {
            format!(
                "failed to create summary JSON file '{}'",
                json_path.display()
            )
        })?;
        report.write_json(&mut json_file).with_context(|| {
            format!(
                "failed to write summary JSON file '{}'",
                json_path.display()
            )
        })?;
        println!("Metrics summary written to {}", json_path.display());
    }

    Ok(())
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn test_args(output_dir: Option<String>) -> Args {
        Args {
            bucket_name: "test-bucket".to_string(),
            warmup_iterations: 5,
            measured_iterations: 10,
            object_size: 4096,
            chunk_size: 1024,
            output_dir,
        }
    }

    pub(in super::super) fn find_single_file(dir: &Path, suffix: &str) -> std::path::PathBuf {
        let matches: Vec<_> = std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| {
                path.file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| name.ends_with(suffix))
            })
            .collect();
        assert_eq!(matches.len(), 1, "expected 1 *{suffix} file in {dir:?}");
        matches.into_iter().next().unwrap()
    }

    #[test]
    fn write_json_populated_metrics() -> anyhow::Result<()> {
        // Arrange.
        let report = BenchmarkReport {
            scenario: "scenario1_basic_steady_state",
            object_size: 4096,
            chunk_size: 1024,
            warmup_iterations: 5,
            measured_iterations: 10,
            errors: 3,
            warmup_errors: 1,
            measured_errors: 2,
            metrics: Some(Metrics {
                mean: Duration::from_millis(12),
                p50: Duration::from_millis(10),
                p90: Duration::from_millis(18),
                p99: Duration::from_millis(25),
            }),
        };
        let mut buf = Vec::new();

        // Act.
        report.write_json(&mut buf)?;

        // Assert.
        let parsed: Value = serde_json::from_slice(&buf)?;
        assert_eq!(
            parsed.get("scenario"),
            Some(&json!("scenario1_basic_steady_state"))
        );
        assert_eq!(parsed.get("object_size_bytes"), Some(&json!(4096)));
        assert_eq!(parsed.get("chunk_size_bytes"), Some(&json!(1024)));
        assert_eq!(parsed.get("warmup_iterations"), Some(&json!(5)));
        assert_eq!(parsed.get("measured_iterations"), Some(&json!(10)));
        assert_eq!(parsed.get("errors"), Some(&json!(3)));
        assert_eq!(parsed.get("warmup_errors"), Some(&json!(1)));
        assert_eq!(parsed.get("measured_errors"), Some(&json!(2)));
        assert_eq!(parsed.get("mean_latency_ms"), Some(&json!(12)));
        assert_eq!(parsed.get("p50_latency_ms"), Some(&json!(10)));
        assert_eq!(parsed.get("p90_latency_ms"), Some(&json!(18)));
        assert_eq!(parsed.get("p99_latency_ms"), Some(&json!(25)));
        assert_eq!(parsed.get("metrics"), None);
        Ok(())
    }

    #[test]
    fn write_json_null_metrics() -> anyhow::Result<()> {
        // Arrange.
        let report = BenchmarkReport {
            scenario: "scenario1_basic_steady_state",
            object_size: 4096,
            chunk_size: 1024,
            warmup_iterations: 5,
            measured_iterations: 10,
            errors: 12,
            warmup_errors: 2,
            measured_errors: 10,
            metrics: None,
        };
        let mut buf = Vec::new();

        // Act.
        report.write_json(&mut buf)?;

        // Assert.
        let parsed: Value = serde_json::from_slice(&buf)?;
        assert_eq!(
            parsed.get("scenario"),
            Some(&json!("scenario1_basic_steady_state"))
        );
        assert_eq!(parsed.get("errors"), Some(&json!(12)));
        assert_eq!(parsed.get("warmup_errors"), Some(&json!(2)));
        assert_eq!(parsed.get("measured_errors"), Some(&json!(10)));
        assert_eq!(parsed.get("metrics"), Some(&Value::Null));
        assert_eq!(parsed.get("mean_latency_ms"), None);
        assert_eq!(parsed.get("p50_latency_ms"), None);
        assert_eq!(parsed.get("p90_latency_ms"), None);
        assert_eq!(parsed.get("p99_latency_ms"), None);
        Ok(())
    }

    #[test]
    fn display_includes_split_error_counts_without_metrics() {
        // Arrange.
        let report = BenchmarkReport {
            scenario: "scenario1_basic_steady_state",
            object_size: 4096,
            chunk_size: 1024,
            warmup_iterations: 5,
            measured_iterations: 10,
            errors: 3,
            warmup_errors: 1,
            measured_errors: 2,
            metrics: None,
        };

        // Act.
        let output = report.to_string();

        // Assert.
        assert!(output.contains("Errors Recorded:     3\n"), "{output}");
        assert!(output.contains("Warmup Errors:       1\n"), "{output}");
        assert!(output.contains("Measured Errors:     2\n"), "{output}");
        assert!(output.contains("No metrics to report\n"), "{output}");
    }

    #[test]
    fn display_includes_metrics_when_present() {
        // Arrange.
        let report = BenchmarkReport {
            scenario: "scenario1_basic_steady_state",
            object_size: 4096,
            chunk_size: 1024,
            warmup_iterations: 5,
            measured_iterations: 10,
            errors: 1,
            warmup_errors: 1,
            measured_errors: 0,
            metrics: Some(Metrics {
                mean: Duration::from_millis(12),
                p50: Duration::from_millis(10),
                p90: Duration::from_millis(18),
                p99: Duration::from_millis(25),
            }),
        };

        // Act.
        let output = report.to_string();

        // Assert.
        assert!(output.contains("Errors Recorded:     1\n"), "{output}");
        assert!(output.contains("Warmup Errors:       1\n"), "{output}");
        assert!(output.contains("Measured Errors:     0\n"), "{output}");
        assert!(output.contains("Mean Latency:         12ms\n"), "{output}");
        assert!(output.contains("P50 (Median) Latency: 10ms\n"), "{output}");
        assert!(output.contains("P90 Latency:          18ms\n"), "{output}");
        assert!(output.contains("P99 Latency:          25ms\n"), "{output}");
        assert!(!output.contains("No metrics to report"), "{output}");
    }

    #[test]
    fn write_csv_preserves_sample_iteration_indices() -> anyhow::Result<()> {
        // Arrange.
        let samples = [
            MeasuredSample {
                iteration: 1,
                latency: Duration::from_millis(12),
            },
            MeasuredSample {
                iteration: 3,
                latency: Duration::from_millis(34),
            },
        ];
        let mut buf = Vec::new();

        // Act.
        write_csv(&mut buf, &samples)?;

        // Assert.
        assert_eq!(
            String::from_utf8(buf)?,
            "iteration,latency_ms\n1,12\n3,34\n"
        );
        Ok(())
    }

    #[test]
    fn write_csv_empty_samples() -> anyhow::Result<()> {
        // Arrange.
        let samples: [MeasuredSample; 0] = [];
        let mut buf = Vec::new();

        // Act.
        write_csv(&mut buf, &samples)?;

        // Assert.
        assert_eq!(String::from_utf8(buf)?, "iteration,latency_ms\n");
        Ok(())
    }

    #[test]
    fn report_writes_populated_csv_and_json_files() -> anyhow::Result<()> {
        // Arrange.
        let dir = tempfile::tempdir()?;
        let args = test_args(Some(dir.path().to_string_lossy().into_owned()));
        let samples = [
            MeasuredSample {
                iteration: 1,
                latency: Duration::from_millis(10),
            },
            MeasuredSample {
                iteration: 3,
                latency: Duration::from_millis(30),
            },
        ];
        let metrics = Some(Metrics {
            mean: Duration::from_millis(20),
            p50: Duration::from_millis(30),
            p90: Duration::from_millis(30),
            p99: Duration::from_millis(30),
        });

        // Act.
        report(metrics, &samples, 1, 2, &args)?;

        // Assert.
        let csv_path = find_single_file(dir.path(), "_raw.csv");
        assert_eq!(
            std::fs::read_to_string(csv_path)?,
            "iteration,latency_ms\n1,10\n3,30\n"
        );
        let json_path = find_single_file(dir.path(), "_summary.json");
        let parsed: Value = serde_json::from_str(&std::fs::read_to_string(json_path)?)?;
        assert_eq!(parsed.get("errors"), Some(&json!(3)));
        assert_eq!(parsed.get("warmup_errors"), Some(&json!(1)));
        assert_eq!(parsed.get("measured_errors"), Some(&json!(2)));
        assert_eq!(parsed.get("mean_latency_ms"), Some(&json!(20)));
        assert_eq!(parsed.get("metrics"), None);
        Ok(())
    }

    #[test]
    fn report_writes_null_metrics_json_and_header_only_csv() -> anyhow::Result<()> {
        // Arrange.
        let dir = tempfile::tempdir()?;
        let args = test_args(Some(dir.path().to_string_lossy().into_owned()));

        // Act.
        report(None, &[], 2, 10, &args)?;

        // Assert.
        let csv_path = find_single_file(dir.path(), "_raw.csv");
        assert_eq!(std::fs::read_to_string(csv_path)?, "iteration,latency_ms\n");
        let json_path = find_single_file(dir.path(), "_summary.json");
        let parsed: Value = serde_json::from_str(&std::fs::read_to_string(json_path)?)?;
        assert_eq!(parsed.get("errors"), Some(&json!(12)));
        assert_eq!(parsed.get("warmup_errors"), Some(&json!(2)));
        assert_eq!(parsed.get("measured_errors"), Some(&json!(10)));
        assert_eq!(parsed.get("metrics"), Some(&Value::Null));
        assert_eq!(parsed.get("mean_latency_ms"), None);
        Ok(())
    }

    #[test]
    fn report_includes_path_on_io_error() -> anyhow::Result<()> {
        // Arrange.
        let file = tempfile::NamedTempFile::new()?;
        let invalid_dir = file.path().to_string_lossy().into_owned();
        let args = test_args(Some(invalid_dir.clone()));

        // Act.
        let result = report(None, &[], 0, 1, &args);

        // Assert.
        let err = result.expect_err("expected error when output_dir is a file");
        assert!(
            err.to_string().contains(&invalid_dir),
            "expected path '{invalid_dir}' in error: {err:#}"
        );
        Ok(())
    }
}
