// Copyright 2025 Google LLC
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

use anyhow::Result;
use google_cloud_gax::exponential_backoff::{ExponentialBackoff, ExponentialBackoffBuilder};
use google_cloud_gax::options::RequestOptionsBuilder;
use google_cloud_gax::paginator::ItemPaginator as _;
use google_cloud_gax::retry_policy::{AlwaysRetry, RetryPolicyExt};
use google_cloud_lro::Poller;
use google_cloud_test_utils::resource_names::random_workflow_id;
use google_cloud_test_utils::runtime_config::{project_id, region_id, test_service_account};
use google_cloud_workflows_executions_v1::{
    client::Executions, model::Execution, model::ExecutionView,
};
use google_cloud_workflows_v1::{client::Workflows, model::Workflow, model::workflow::SourceCode};
use std::time::Duration;

// Verify enum query parameters are serialized correctly.
pub async fn run() -> Result<()> {
    // Create a workflow so we can list its executions. We rely on the other
    // workflows integration tests to delete it if something fails or crashes
    // in this test.
    let parent = create_test_workflow().await?;
    let client = Executions::builder().with_tracing().build().await?;

    // Create an execution with a label. The label is not returned for the `BASIC` view.
    let start = client
        .create_execution()
        .set_parent(&parent)
        .set_execution(Execution::new().set_labels([("test-label", "test-value")]))
        .send()
        .await?;
    tracing::info!("start was successful={start:?}");

    // The execution list using the `BASIC` view.
    let mut executions = client
        .list_executions()
        .set_parent(&parent)
        .set_view(ExecutionView::Basic)
        .by_item();

    while let Some(execution) = executions.next().await {
        let execution = execution?;
        tracing::info!("list item={execution:?}");
        assert!(execution.labels.is_empty(), "{execution:?}");
    }

    // The execution list using the `FULL` view.
    let mut executions = client
        .list_executions()
        .set_parent(&parent)
        .set_view(ExecutionView::Full)
        .by_item();

    while let Some(execution) = executions.next().await {
        let execution = execution?;
        tracing::info!("list item={execution:?}");
        assert!(!execution.labels.is_empty(), "{execution:?}");
    }

    if let Err(e) = delete_test_workflow(&parent).await {
        tracing::warn!("error deleting test workflow {parent}: {e:?}");
    }
    Ok(())
}

async fn delete_test_workflow(name: &str) -> Result<()> {
    let client = workflow_client().await?;
    client
        .delete_workflow()
        .set_name(name)
        .poller()
        .until_done()
        .await?;
    Ok(())
}

async fn create_test_workflow() -> Result<String> {
    let project_id = project_id()?;
    let location_id = region_id();
    let workflows_runner = test_service_account()?;
    let client = workflow_client().await?;

    let source_contents = r###"# Test only workflow
main:
    steps:
        - sayHello:
            return: Hello World
"###;
    let source_code = SourceCode::SourceContents(source_contents.to_string());
    let workflow_id = random_workflow_id();

    tracing::info!("Start create_workflow() LRO and poll it to completion");
    let response = client
        .create_workflow()
        .set_parent(format!("projects/{project_id}/locations/{location_id}"))
        .set_workflow_id(&workflow_id)
        .set_workflow(
            Workflow::new()
                .set_labels([("integration-test", "true")])
                .set_service_account(&workflows_runner)
                .set_source_code(source_code),
        )
        .with_polling_backoff_policy(test_backoff())
        .poller()
        .until_done()
        .await?;
    tracing::info!("create LRO finished, name={}", &response.name);

    Ok(response.name)
}

async fn workflow_client() -> Result<Workflows> {
    let client = Workflows::builder()
        .with_retry_policy(
            AlwaysRetry
                .with_time_limit(Duration::from_secs(15))
                .with_attempt_limit(5),
        )
        .build()
        .await?;
    Ok(client)
}

fn test_backoff() -> ExponentialBackoff {
    ExponentialBackoffBuilder::new()
        .with_initial_delay(Duration::from_millis(100))
        .with_maximum_delay(Duration::from_secs(1))
        .build()
        .unwrap()
}
