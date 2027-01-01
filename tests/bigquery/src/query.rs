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

use super::INSTANCE_LABEL;
use anyhow::Result;
use google_cloud_bigquery::builder::bigquery::Query;
use google_cloud_bigquery::client::BigQuery;
use google_cloud_bigquery::datatypes::{Interval, Range};
use google_cloud_bigquery::query::{FromRow, FromSql};
pub use google_cloud_bigquery_v2::model::query_request::QueryResultsFormat;
use google_cloud_test_utils::runtime_config::project_id;
use google_cloud_type::model::Decimal;
use rust_decimal::Decimal as RustDecimal;

#[cfg(google_cloud_unstable_bigquery_arrow)]
pub const QUERY_FORMATS: [QueryResultsFormat; 2] = [
    QueryResultsFormat::StructEncoding,
    QueryResultsFormat::Arrow,
];

#[cfg(not(google_cloud_unstable_bigquery_arrow))]
pub const QUERY_FORMATS: [QueryResultsFormat; 1] = [QueryResultsFormat::StructEncoding];

trait QueryFormatExt {
    fn with_format(self, format: QueryResultsFormat) -> Self;
}

impl QueryFormatExt for Query {
    #[inline]
    fn with_format(self, format: QueryResultsFormat) -> Self {
        #[cfg(google_cloud_unstable_bigquery_arrow)]
        {
            self.set_query_results_format(format)
        }
        #[cfg(not(google_cloud_unstable_bigquery_arrow))]
        {
            let _ = format;
            self
        }
    }
}

pub async fn query_client(format: QueryResultsFormat) -> Result<()> {
    let project_id = project_id()?;
    let bq = BigQuery::builder().build().await?;

    let query = bq
        .query("SELECT 1 as one")
        .with_project_id(&project_id)
        .with_format(format.clone())
        .set_labels(vec![(INSTANCE_LABEL, "true")])
        .send()
        .await?;

    // BigQuery client sets JobCreationMode::JobCreationOptional by default
    let metadata = query.metadata();
    let query_id = &metadata.query_id;
    assert!(!query_id.is_empty(), "expected non-empty query_id");

    let complete_query = query.until_done().await?;

    assert_eq!(complete_query.metadata().total_rows, Some(1));

    let mut iter = complete_query.read();
    let row = iter.next().await.expect("should return first row")?;
    assert_eq!(row.get::<i64>("one")?, 1);
    assert!(iter.next().await.is_none(), "{iter:?}");

    let empty_query = bq
        .query("SELECT x AS one FROM UNNEST([1]) AS x WHERE FALSE")
        .with_project_id(project_id)
        .with_format(format)
        .set_labels(vec![(INSTANCE_LABEL, "true")])
        .until_done()
        .await?;
    assert_eq!(empty_query.metadata().total_rows, Some(0));
    let mut empty_iter = empty_query.read();
    assert!(empty_iter.next().await.is_none(), "{empty_iter:?}");

    Ok(())
}

#[derive(FromRow, Debug, PartialEq)]
struct UserData {
    name: String,
    age: i64,
    height: f64,
    active: bool,
    numbers: Vec<i64>,
    created_at: wkt::Timestamp,
    birth_date: google_cloud_type::model::Date,
    daily_alarm: google_cloud_type::model::TimeOfDay,
    event_time: google_cloud_type::model::DateTime,
    date_range: Range<google_cloud_type::model::Date>,
    timestamp_range: Range<wkt::Timestamp>,
    nullable_name: Option<String>,
    nullable_age: Option<i64>,
    raw_bytes: Vec<u8>,
    payload_bytes: bytes::Bytes,
    nullable_bytes: Option<Vec<u8>>,
    interval_val: Interval,
    json_val: wkt::Struct,
    geography: String,
    date_ranges: Vec<Range<google_cloud_type::model::Date>>,
    json_vals: Vec<wkt::Struct>,
    geographies: Vec<String>,
}

pub async fn query_client_datatypes(format: QueryResultsFormat) -> Result<()> {
    let project_id = project_id()?;
    let bq = BigQuery::builder().build().await?;

    let query = bq
        .query(
            r#"SELECT
                 'John Doe' AS name,
                 30 AS age,
                 1.85 AS height,
                 true AS active,
                 ARRAY[1, 2, 3] AS numbers,
                 TIMESTAMP '2026-05-28 15:30:00 UTC' AS created_at,
                 DATE '2026-05-28' AS birth_date,
                 TIME '15:30:00' AS daily_alarm,
                 DATETIME '2026-05-28 15:30:00' AS event_time,
                 RANGE(DATE '2026-05-28', DATE '2026-05-29') AS date_range,
                 RANGE(TIMESTAMP '2026-05-28 15:30:00 UTC', NULL) AS timestamp_range,
                 CAST(NULL AS STRING) AS nullable_name,
                 CAST(NULL AS INT64) AS nullable_age,
                 B'hello world' AS raw_bytes,
                 B'payload in bytes' AS payload_bytes,
                 CAST(NULL AS BYTES) AS nullable_bytes,
                 INTERVAL '1 2:30:45.123456' DAY TO SECOND AS interval_val,
                 JSON '{"role": "admin", "level": 5}' AS json_val,
                 ST_GEOGPOINT(0, 0) AS geography,
                 ARRAY[RANGE(DATE '2026-05-28', DATE '2026-05-29')] AS date_ranges,
                 ARRAY[JSON '{"role": "admin", "level": 5}'] AS json_vals,
                 ARRAY[ST_GEOGPOINT(0, 0)] AS geographies"#,
        )
        .with_project_id(project_id)
        .with_format(format)
        .set_labels(vec![(INSTANCE_LABEL, "true")])
        .until_done()
        .await?;

    assert_eq!(query.metadata().total_rows, Some(1));

    let mut iter = query.read();
    let row = iter.next().await.expect("row must exist")?;

    let date_range = Range::new()
        .set_start(
            google_cloud_type::model::Date::new()
                .set_year(2026)
                .set_month(5)
                .set_day(28),
        )
        .set_end(
            google_cloud_type::model::Date::new()
                .set_year(2026)
                .set_month(5)
                .set_day(29),
        );
    let json_val = wkt::Struct::from_iter([
        ("role".to_string(), wkt::Value::String("admin".to_string())),
        ("level".to_string(), wkt::Value::Number(5.into())),
    ]);

    let expected = UserData {
        name: "John Doe".to_string(),
        age: 30,
        height: 1.85,
        active: true,
        numbers: vec![1, 2, 3],
        created_at: wkt::Timestamp::new(1779982200, 0).unwrap(),
        birth_date: google_cloud_type::model::Date::new()
            .set_year(2026)
            .set_month(5)
            .set_day(28),
        daily_alarm: google_cloud_type::model::TimeOfDay::new()
            .set_hours(15)
            .set_minutes(30)
            .set_seconds(0)
            .set_nanos(0),
        event_time: google_cloud_type::model::DateTime::new()
            .set_year(2026)
            .set_month(5)
            .set_day(28)
            .set_hours(15)
            .set_minutes(30)
            .set_seconds(0)
            .set_nanos(0),
        date_range: date_range.clone(),
        timestamp_range: Range::new().set_start(wkt::Timestamp::new(1779982200, 0).unwrap()),
        nullable_name: None,
        nullable_age: None,
        raw_bytes: b"hello world".to_vec(),
        payload_bytes: bytes::Bytes::from_static(b"payload in bytes"),
        nullable_bytes: None,
        interval_val: Interval::new()
            .set_days(1)
            .set_hours(2)
            .set_minutes(30)
            .set_seconds(45)
            .set_nanos(123_456_000),
        json_val: json_val.clone(),
        geography: "POINT(0 0)".to_string(),
        date_ranges: vec![date_range],
        json_vals: vec![json_val],
        geographies: vec!["POINT(0 0)".to_string()],
    };

    assert_eq!(row.get::<String>("name")?, expected.name);
    assert_eq!(row.get::<i64>("age")?, expected.age);
    assert_eq!(row.get::<f64>("age")?, 30.0);
    assert_eq!(row.get::<f32>("age")?, 30.0_f32);
    assert_eq!(row.get::<Decimal>("age")?, Decimal::new().set_value("30"));
    assert_eq!(row.get::<RustDecimal>("age")?, RustDecimal::from(30));
    assert_eq!(row.get::<f64>("height")?, expected.height);
    assert_eq!(
        row.get::<Decimal>("height")?,
        Decimal::new().set_value("1.85")
    );
    assert_eq!(
        row.get::<RustDecimal>("height")?,
        RustDecimal::from_str_exact("1.85").expect("valid decimal")
    );
    assert_eq!(row.get::<bool>("active")?, expected.active);
    assert_eq!(row.get::<Vec<i64>>("numbers")?, expected.numbers);
    assert_eq!(
        row.get::<wkt::Timestamp>("created_at")?,
        expected.created_at
    );
    assert!(
        row.get::<google_cloud_type::model::DateTime>("created_at")
            .is_err()
    );
    assert_eq!(
        row.get::<google_cloud_type::model::Date>("birth_date")?,
        expected.birth_date
    );
    assert_eq!(
        row.get::<google_cloud_type::model::TimeOfDay>("daily_alarm")?,
        expected.daily_alarm
    );
    assert_eq!(
        row.get::<google_cloud_type::model::DateTime>("event_time")?,
        expected.event_time
    );
    assert!(row.get::<wkt::Timestamp>("event_time").is_err());
    assert_eq!(
        row.get::<Range<google_cloud_type::model::Date>>("date_range")?,
        expected.date_range
    );
    assert_eq!(row.get::<String>("date_range")?, "[2026-05-28, 2026-05-29)");
    assert_eq!(
        row.get::<wkt::Value>("date_range")?,
        wkt::Value::String("[2026-05-28, 2026-05-29)".to_string())
    );
    assert_eq!(
        row.get::<Range<wkt::Timestamp>>("timestamp_range")?,
        expected.timestamp_range
    );
    assert_eq!(
        row.get::<String>("timestamp_range")?,
        "[1779982200000000, UNBOUNDED)"
    );
    assert_eq!(
        row.get::<Option<String>>("nullable_name")?,
        expected.nullable_name
    );
    assert_eq!(
        row.get::<Option<i64>>("nullable_age")?,
        expected.nullable_age
    );
    assert_eq!(row.get::<Vec<u8>>("raw_bytes")?, expected.raw_bytes);
    assert_eq!(
        row.get::<bytes::Bytes>("payload_bytes")?,
        expected.payload_bytes
    );
    assert_eq!(
        row.get::<Option<Vec<u8>>>("nullable_bytes")?,
        expected.nullable_bytes
    );
    assert_eq!(row.get::<Interval>("interval_val")?, expected.interval_val);
    assert_eq!(
        row.get::<String>("json_val")?,
        r#"{"level":5,"role":"admin"}"#
    );
    assert_eq!(row.get::<wkt::Struct>("json_val")?, expected.json_val);
    assert_eq!(row.get::<String>("geography")?, expected.geography);
    assert_eq!(
        row.get::<Vec<Range<google_cloud_type::model::Date>>>("date_ranges")?,
        expected.date_ranges
    );
    assert_eq!(
        row.get::<Vec<String>>("date_ranges")?,
        vec!["[2026-05-28, 2026-05-29)".to_string()]
    );
    assert_eq!(
        row.get::<wkt::Value>("date_ranges")?,
        wkt::Value::Array(vec![wkt::Value::String(
            "[2026-05-28, 2026-05-29)".to_string()
        )])
    );
    assert_eq!(
        row.get::<Vec<wkt::Struct>>("json_vals")?,
        expected.json_vals
    );
    assert_eq!(row.get::<Vec<String>>("geographies")?, expected.geographies);

    #[derive(google_cloud_bigquery::query::FromSql, Debug, PartialEq)]
    struct JsonRole {
        role: String,
        level: i64,
    }
    assert_eq!(
        row.get::<JsonRole>("json_val")?,
        JsonRole {
            role: "admin".to_string(),
            level: 5,
        }
    );
    assert!(matches!(
        row.get::<JsonRole>("nullable_age"),
        Err(google_cloud_bigquery::error::RowError::TypeConversion {
            source: google_cloud_bigquery::error::ConvertError::NotNull,
            ..
        })
    ));

    let data: UserData = row.try_into()?;
    assert_eq!(data, expected);

    assert!(iter.next().await.is_none());

    Ok(())
}

pub async fn query_client_numeric_limits(format: QueryResultsFormat) -> Result<()> {
    let project_id = project_id()?;
    let bq = BigQuery::builder().build().await?;

    let query = bq
        .query(
            "SELECT \
                 CAST('99999999999999999999999999999.999999999' AS NUMERIC) AS max_numeric, \
                 CAST('99999999999999999999999999999999999999.99999999999999999999999999999999999999' AS BIGNUMERIC) AS max_bignumeric, \
                 CAST('123.123456789' AS NUMERIC) AS standard_numeric, \
                 CAST('1234567890.1234567890' AS BIGNUMERIC) AS standard_bignumeric",
        )
        .with_project_id(project_id)
        .with_format(format)
        .set_labels(vec![(INSTANCE_LABEL, "true")])
        .until_done()
        .await?;

    assert_eq!(query.metadata().total_rows, Some(1));

    let mut iter = query.read();
    let row = iter.next().await.expect("row must exist")?;

    // Verify google_cloud_type::model::Decimal preserves values for NUMERIC (38 digits) and BIGNUMERIC (76 digits).
    assert_eq!(
        row.get::<Decimal>("max_numeric")?,
        Decimal::new().set_value("99999999999999999999999999999.999999999")
    );
    assert_eq!(
        row.get::<Decimal>("max_bignumeric")?,
        Decimal::new().set_value(
            "99999999999999999999999999999999999999.99999999999999999999999999999999999999"
        )
    );

    // Verify rust_decimal handles numbers within its 96-bit bounds (around 28 digits)
    // and errors on out-of-range values.
    assert_eq!(
        row.get::<RustDecimal>("standard_numeric")?,
        "123.123456789".parse().expect("valid decimal")
    );
    assert_eq!(
        row.get::<RustDecimal>("standard_bignumeric")?,
        "1234567890.1234567890".parse().expect("valid decimal")
    );
    assert!(row.get::<RustDecimal>("max_numeric").is_err());
    assert!(row.get::<RustDecimal>("max_bignumeric").is_err());

    assert!(iter.next().await.is_none());

    Ok(())
}

pub async fn query_client_multi_page(format: QueryResultsFormat) -> Result<()> {
    let project_id = project_id()?;
    let bq = BigQuery::builder().build().await?;

    let query = bq
        .query("SELECT * FROM UNNEST(GENERATE_ARRAY(1, 10000)) AS val")
        .set_page_size(1000_u32)
        .with_format(format.clone())
        .with_project_id(&project_id)
        .set_labels(vec![(INSTANCE_LABEL, "true")])
        .until_done()
        .await?;

    assert_eq!(query.metadata().total_rows, Some(10000));

    let mut iter = query.read();
    let mut count = 0;
    while let Some(_row) = iter.next().await.transpose()? {
        count += 1;
    }
    assert_eq!(count, 10000);

    // Verify hybrid Arrow page 1 -> REST JSON page 2+ pagination with RANGE columns.
    let range_query = bq
        .query(
            "SELECT x, \
                    RANGE(DATE '2026-05-28', DATE '2026-05-29') AS r, \
                    ARRAY[RANGE(DATE '2026-05-28', DATE '2026-05-29')] AS r_arr \
             FROM UNNEST(GENERATE_ARRAY(1, 20)) AS x",
        )
        .set_page_size(5_u32)
        .with_format(format)
        .with_project_id(project_id)
        .set_labels(vec![(INSTANCE_LABEL, "true")])
        .until_done()
        .await?;

    assert_eq!(range_query.metadata().total_rows, Some(20));
    let expected_range = Range::new()
        .set_start(
            google_cloud_type::model::Date::new()
                .set_year(2026)
                .set_month(5)
                .set_day(28),
        )
        .set_end(
            google_cloud_type::model::Date::new()
                .set_year(2026)
                .set_month(5)
                .set_day(29),
        );
    let mut range_iter = range_query.read();
    let mut range_count = 0;
    while let Some(row) = range_iter.next().await.transpose()? {
        assert_eq!(
            row.get::<Range<google_cloud_type::model::Date>>("r")?,
            expected_range
        );
        assert_eq!(
            row.get::<Vec<Range<google_cloud_type::model::Date>>>("r_arr")?,
            vec![expected_range.clone()]
        );
        range_count += 1;
    }
    assert_eq!(range_count, 20);

    Ok(())
}

pub async fn query_client_job() -> Result<()> {
    let project_id = project_id()?;
    let bq = BigQuery::builder().build().await?;

    let query = bq
        .query("SELECT 2 as two")
        .set_priority("INTERACTIVE") // force job path
        .with_project_id(project_id.clone())
        .set_labels(vec![(INSTANCE_LABEL, "true")])
        .until_done()
        .await?;

    assert_eq!(query.metadata().total_rows, Some(1));

    // fetch full job metadata
    let req = query
        .get_job()
        .expect("get_job() should return a request for jobs.insert call");
    let job = req.send().await?;

    let job_ref = job
        .job_reference
        .as_ref()
        .expect("job should have job_reference");
    assert_eq!(job_ref.project_id, project_id);
    assert!(!job_ref.job_id.is_empty(), "{job_ref:?}");
    assert!(job.status.is_some(), "{job:?}");
    assert!(job.statistics.is_some(), "{job:?}");

    let config_query = job
        .configuration
        .as_ref()
        .and_then(|c| c.query.as_ref())
        .map(|q| q.query.as_str())
        .expect("job should have configuration.query");
    assert_eq!(config_query, "SELECT 2 as two");

    // read the results
    let mut iter = query.read();
    let row = iter.next().await.expect("should return first row")?;
    assert_eq!(row.get::<i64>("two")?, 2);
    assert!(iter.next().await.is_none(), "{iter:?}");

    // attach_job to a successful job
    let attached = bq.attach_job(job_ref.clone()).await?;
    let mut attached_iter = attached.until_done().await?.read();
    let attached_row = attached_iter
        .next()
        .await
        .expect("should return first row")?;
    assert_eq!(attached_row.get::<i64>("two")?, 2);

    // attach_job to a failed job should return QueryError::JobFailed immediately
    let failed_query = bq
        .query("DECLARE x INT64 DEFAULT 1; SELECT ERROR('boom');")
        .set_priority("INTERACTIVE") // force jobs.insert path so job is created
        .with_project_id(project_id.clone())
        .set_labels(vec![(INSTANCE_LABEL, "true")])
        .send()
        .await?;
    let failed_job_ref = failed_query
        .metadata()
        .job_reference
        .clone()
        .expect("failed job should have job_reference");
    let _ = failed_query.until_done().await;

    let attach_err = bq
        .attach_job(failed_job_ref)
        .await
        .expect_err("attach_job on failed job should fail");
    assert!(
        matches!(
            attach_err,
            google_cloud_bigquery::error::QueryError::JobFailed { .. }
        ),
        "expected JobFailed from attach_job, got {attach_err:?}"
    );

    Ok(())
}

// Check if data plumbing from jobs.insert to jobs.query compatible struct is working.
pub async fn query_client_metadata() -> Result<()> {
    let project_id = project_id()?;
    let bq = BigQuery::builder().build().await?;

    // Force the `jobs.insert` path via `set_priority("INTERACTIVE")`.
    let running = bq
        .query("SELECT 1 AS one")
        .set_priority("INTERACTIVE")
        .with_project_id(&project_id)
        .set_labels(vec![(INSTANCE_LABEL, "true")])
        .send()
        .await?;

    let running_metadata = running.metadata().clone();

    // Verify fields populated during conversion from Job to QueryMetadata.
    let creation_time = running_metadata
        .creation_time
        .expect("running query metadata must have creation_time");
    assert!(creation_time > 0, "creation_time must be positive");
    assert!(
        !running_metadata.location.is_empty(),
        "running query metadata must have non-empty location"
    );
    let running_job_ref = running_metadata
        .job_reference
        .as_ref()
        .expect("running query metadata must have job_reference");
    assert_eq!(running_job_ref.project_id, project_id);
    assert!(!running_job_ref.job_id.is_empty());
    assert!(
        running_metadata.configuration.is_some(),
        "running query metadata must have configuration"
    );

    let complete = running.until_done().await?;
    let complete_metadata = complete.metadata();

    // Verify fields populated and preserved during conversion to CompleteQueryMetadata (merging QueryMetadata and GetQueryResultsResponse).
    assert_eq!(
        complete_metadata.creation_time,
        Some(creation_time),
        "creation_time must be preserved in CompleteQueryMetadata"
    );
    assert_eq!(
        complete_metadata.location, running_metadata.location,
        "location must be preserved in CompleteQueryMetadata"
    );
    assert_eq!(
        complete_metadata.job_complete,
        Some(true),
        "job_complete must be true in CompleteQueryMetadata"
    );
    assert_eq!(
        complete_metadata.total_rows,
        Some(1),
        "total_rows must be 1 in CompleteQueryMetadata"
    );
    assert!(
        complete_metadata.schema.is_some(),
        "schema must be present in CompleteQueryMetadata"
    );

    // If running_metadata already had start/end time or statement_type (e.g. job completed quickly),
    // verify they are preserved.
    if let Some(end_time) = running_metadata.end_time {
        assert_eq!(
            complete_metadata.end_time,
            Some(end_time),
            "end_time must match running_metadata when present"
        );
    }
    if !running_metadata.statement_type.is_empty() {
        assert_eq!(
            complete_metadata.statement_type, running_metadata.statement_type,
            "statement_type must match running_metadata when present"
        );
    }
    if let Some(start_time) = running_metadata.start_time {
        assert_eq!(
            complete_metadata.start_time,
            Some(start_time),
            "start_time must match running_metadata when present"
        );
    }

    // Verify full job details via get_job()
    let get_job_req = complete
        .get_job()
        .expect("CompleteQuery must have get_job() request");
    let job = get_job_req.send().await?;
    assert_eq!(
        job.status.as_ref().map(|s| s.state.as_str()),
        Some("DONE"),
        "job state must be DONE"
    );
    let stats = job.statistics.as_ref().expect("job must have statistics");
    assert!(
        stats.creation_time > 0,
        "job statistics creation_time must be positive"
    );
    assert!(
        stats.start_time > 0,
        "job statistics start_time must be positive"
    );
    assert!(
        stats.end_time > 0,
        "job statistics end_time must be positive"
    );
    let query_stats = stats
        .query
        .as_ref()
        .expect("job statistics must have query stats");
    assert_eq!(
        query_stats.statement_type, "SELECT",
        "job query statement_type must be SELECT"
    );

    // Verify row reading
    let mut rows = complete.read();
    let row = rows.next().await.expect("row must exist")?;
    assert_eq!(row.get::<i64>("one")?, 1);
    assert!(rows.next().await.is_none());

    Ok(())
}

#[derive(FromRow, FromSql, Debug, PartialEq)]
pub(crate) struct UserRecord {
    pub(crate) name: String,
    pub(crate) age: i64,
}

#[derive(FromSql, Debug, PartialEq)]
struct UserProfile {
    name: String,
    age: i64,
    birth_date: google_cloud_type::model::Date,
}

#[derive(FromSql, Debug, PartialEq)]
struct AnonTriple(i64, String, bool);

#[derive(FromSql, Debug, PartialEq)]
struct NamedZThenA {
    z: i64,
    a: i64,
}

#[derive(FromSql, Debug, PartialEq)]
struct PositionalPair(i64, i64);

#[derive(FromSql, Debug, PartialEq)]
struct DupIdNamed {
    id: i64,
}

#[derive(FromRow, Debug, PartialEq)]
struct RowData {
    user: UserRecord,
    numbers: Vec<i64>,
    users: Vec<UserRecord>,
    profile: UserProfile,
    pair: NamedZThenA,
}

pub async fn query_client_nested_types(format: QueryResultsFormat) -> Result<()> {
    let project_id = project_id()?;
    let bq = google_cloud_bigquery::client::BigQuery::builder()
        .build()
        .await?;

    println!("STARTING NESTED TYPES INTEGRATION TEST ({format:?})");

    let sql = "SELECT \
         STRUCT('Alice' AS name, 25 AS age) AS user, \
         ARRAY[1, 2, 3] AS numbers, \
         ARRAY[STRUCT('Bob' AS name, 28 AS age), STRUCT('Charlie' AS name, 31 AS age)] AS users, \
         STRUCT('Dave' AS name, 40 AS age, DATE '1986-05-28' AS birth_date) AS profile, \
         STRUCT(10, 'hello', true) AS anon, \
         STRUCT(1 AS z, 2 AS a) AS pair, \
         STRUCT(100 AS id, 200 AS id) AS dup";

    let query = bq
        .query(sql)
        .with_project_id(project_id)
        .with_format(format)
        .set_labels(vec![(INSTANCE_LABEL, "true")])
        .until_done()
        .await?;

    let mut rows = query.read();

    let row = rows.next().await.expect("row must exist")?;

    // Verify positional extraction on `pair` preserves SQL declaration order (z=1, a=2)
    let pair_by_pos: PositionalPair = row.get("pair")?;
    assert_eq!(pair_by_pos, PositionalPair(1, 2));

    // Verify positional extraction on `dup` accesses both duplicate `id` fields (100, 200)
    let dup_by_pos: PositionalPair = row.get("dup")?;
    assert_eq!(dup_by_pos, PositionalPair(100, 200));

    // verify anonymous struct preserves all unnamed fields
    let anon: AnonTriple = row.get("anon")?;
    assert_eq!(anon, AnonTriple(10, "hello".to_string(), true));

    // verify named extraction on `dup` returns the first `id` field
    let dup: DupIdNamed = row.get("dup")?;
    assert_eq!(dup, DupIdNamed { id: 100 });

    // verify wkt::Struct extraction on STRUCT and ARRAY<STRUCT> columns
    assert_eq!(
        row.get::<wkt::Struct>("user")?,
        wkt::Struct::from_iter([
            ("name".to_string(), wkt::Value::String("Alice".to_string())),
            ("age".to_string(), wkt::Value::Number(25.into())),
        ])
    );
    assert_eq!(
        row.get::<Vec<wkt::Struct>>("users")?,
        vec![
            wkt::Struct::from_iter([
                ("name".to_string(), wkt::Value::String("Bob".to_string())),
                ("age".to_string(), wkt::Value::Number(28.into())),
            ]),
            wkt::Struct::from_iter([
                (
                    "name".to_string(),
                    wkt::Value::String("Charlie".to_string())
                ),
                ("age".to_string(), wkt::Value::Number(31.into())),
            ]),
        ]
    );

    // Deserialize the common nested fields as user defined struct
    let data: RowData = row.try_into()?;

    // verify nested struct
    assert_eq!(data.user.name, "Alice");
    assert_eq!(data.user.age, 25);

    // verify repeated basic type (ARRAY)
    assert_eq!(data.numbers, vec![1, 2, 3]);

    // verify repeated struct
    let bob = UserRecord {
        name: "Bob".to_string(),
        age: 28,
    };
    let charlie = UserRecord {
        name: "Charlie".to_string(),
        age: 31,
    };
    assert_eq!(data.users, [bob, charlie]);

    // verify user-defined struct with BQ-specific date field
    assert_eq!(data.profile.name, "Dave");
    assert_eq!(data.profile.age, 40);
    assert_eq!(data.profile.birth_date.year, 1986);
    assert_eq!(data.profile.birth_date.month, 5);
    assert_eq!(data.profile.birth_date.day, 28);

    // verify named extraction on `pair`
    assert_eq!(data.pair, NamedZThenA { z: 1, a: 2 });

    assert!(rows.next().await.is_none());

    Ok(())
}

pub async fn query_client_collation(format: QueryResultsFormat) -> Result<()> {
    let project_id = project_id()?;
    let bq = google_cloud_bigquery::client::BigQuery::builder()
        .build()
        .await?;

    let sql = "SELECT COLLATE('hello', 'und:ci') AS s";
    let query = bq
        .query(sql)
        .with_project_id(project_id)
        .with_format(format)
        .set_labels(vec![(INSTANCE_LABEL, "true")])
        .until_done()
        .await?;

    let mut rows = query.read();
    let row = rows.next().await.expect("row must exist")?;
    let s: String = row.get("s")?;
    assert_eq!(s, "hello");

    Ok(())
}

// Regression test for #7678: BigQuery may omit `pageToken` from a
// `maxResults=0` poll response when the result set is large.
pub async fn query_client_polled_large_result() -> Result<()> {
    let project_id = project_id()?;
    let bq = BigQuery::builder().build().await?;

    let expected_rows: u64 = 5000;
    // Use `jobs.query` with a short timeout and a brief compute CTE so the
    // initial RPC returns `job_complete = false` and `until_done()` polls via
    // `getQueryResults(maxResults=0)`.
    let sql = format!(
        "WITH heavy AS ( \
           SELECT COUNT(*) AS c \
           FROM UNNEST(GENERATE_ARRAY(1, 50000)) a \
           CROSS JOIN UNNEST(GENERATE_ARRAY(1, 1000)) b \
           WHERE MOD(a * b, 7) = 0 \
         ) \
         SELECT x, c, REPEAT('x', 200) AS pad \
         FROM UNNEST(GENERATE_ARRAY(1, {expected_rows})) x \
         CROSS JOIN heavy"
    );
    let running = bq
        .query(sql)
        .set_timeout_ms(1000u32)
        .set_use_query_cache(false)
        .with_project_id(project_id)
        .set_labels(vec![(INSTANCE_LABEL, "true")])
        .send()
        .await?;

    assert_eq!(
        running.metadata().job_complete,
        Some(false),
        "expected jobs.query to return incomplete so until_done() polls"
    );

    let query = running.until_done().await?;
    assert_eq!(query.metadata().total_rows, Some(expected_rows));

    let mut rows = query.read();
    let mut count = 0u64;
    while let Some(_row) = rows.next().await.transpose()? {
        count += 1;
    }
    assert_eq!(count, expected_rows);

    Ok(())
}

// Regression test for spilled inline results (>10 MB) where `jobs.query` omits
// inline rows/batch and `RowIterator` must populate schema from subsequent pages.
pub async fn query_client_spilled_result(format: QueryResultsFormat) -> Result<()> {
    let project_id = project_id()?;
    let bq = BigQuery::builder().build().await?;

    let expected_rows: u64 = 35_000;
    // Generate ~18 MB of incompressible data so even Zstd-compressed Arrow spills
    // past the 10 MB inline response limit.
    let sql = format!(
        "SELECT x, \
                CONCAT( \
                    TO_HEX(SHA256(CONCAT(CAST(x AS STRING), 'a'))), \
                    TO_HEX(SHA256(CONCAT(CAST(x AS STRING), 'b'))), \
                    TO_HEX(SHA256(CONCAT(CAST(x AS STRING), 'c'))), \
                    TO_HEX(SHA256(CONCAT(CAST(x AS STRING), 'd'))), \
                    TO_HEX(SHA256(CONCAT(CAST(x AS STRING), 'e'))), \
                    TO_HEX(SHA256(CONCAT(CAST(x AS STRING), 'f'))), \
                    TO_HEX(SHA256(CONCAT(CAST(x AS STRING), 'g'))), \
                    TO_HEX(SHA256(CONCAT(CAST(x AS STRING), 'h'))) \
                ) AS pad \
         FROM UNNEST(GENERATE_ARRAY(1, {expected_rows})) AS x"
    );

    let query = bq
        .query(sql)
        .with_project_id(project_id)
        .with_format(format)
        .set_use_query_cache(false)
        .set_labels(vec![(INSTANCE_LABEL, "true")])
        .until_done()
        .await?;

    assert_eq!(query.metadata().total_rows, Some(expected_rows));

    let mut rows = query.read();
    let first = rows.next().await.expect("first row must exist")?;
    assert_eq!(first.get::<i64>("x")?, 1);
    let mut count = 1u64;
    while let Some(_row) = rows.next().await.transpose()? {
        count += 1;
    }
    assert_eq!(count, expected_rows);

    Ok(())
}
