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

mod buckets;
mod client;
mod control;
mod objects;
mod quickstart;

use google_cloud_auth::credentials::Builder as CredentialsBuilder;
use google_cloud_gax::options::RequestOptionsBuilder;
use google_cloud_gax::paginator::ItemPaginator as _;
use google_cloud_gax::throttle_result::ThrottleResult;
use google_cloud_gax::{
    exponential_backoff::{ExponentialBackoff, ExponentialBackoffBuilder},
    retry_policy::RetryPolicyExt,
    retry_state::RetryState,
};
use google_cloud_storage::client::{Storage, StorageControl};
use google_cloud_storage::model::bucket::{
    CustomPlacementConfig, ObjectRetention,
    iam_config::UniformBucketLevelAccess,
    {HierarchicalNamespace, IamConfig},
};
use google_cloud_storage::model::{Bucket, Object};
use google_cloud_storage::retry_policy::RetryableErrors;
use google_cloud_test_utils::resource_names::random_bucket_id;
use google_cloud_wkt::FieldMask;
use std::time::Duration;

const STALE_BUCKET_CLEANUP_TIMEOUT: Duration = Duration::from_secs(5 * 60);
/// How long to wait for a rapid cache to reach the "disabled" state. The state
/// changes within seconds, even though the disable operation can take over an
/// hour to complete.
const RAPID_CACHE_DISABLE_TIMEOUT: Duration = Duration::from_secs(60);
const RAPID_CACHE_DISABLE_POLL_PERIOD: Duration = Duration::from_secs(5);

pub async fn run_anywhere_cache_examples(buckets: &mut Vec<String>) -> anyhow::Result<()> {
    let _guard = enable_info_tracing();

    let zone = "us-central1-f";
    tracing::info!("Create bucket for anywhere cache examples");
    let (client, bucket) = create_test_hns_bucket().await?;
    let id = bucket
        .name
        .strip_prefix("projects/_/buckets/")
        .expect("bucket name has prefix");
    buckets.push(id.to_string());

    tracing::info!("running control_create_anywhere_cache");
    control::create_anywhere_cache::sample(&client, id, zone).await?;
    tracing::info!("running control_get_anywhere_cache");
    control::get_anywhere_cache::sample(&client, id, zone).await?;
    tracing::info!("running control_list_anywhere_caches");
    control::list_anywhere_caches::sample(&client, id).await?;
    tracing::info!("running control_pause_anywhere_caches");
    control::pause_anywhere_cache::sample(&client, id, zone).await?;
    tracing::info!("running control_resume_anywhere_caches");
    control::resume_anywhere_cache::sample(&client, id, zone).await?;
    tracing::info!("running control_update_anywhere_caches");
    control::update_anywhere_cache::sample(&client, id, zone).await?;
    tracing::info!("running control_disable_anywhere_caches");
    control::disable_anywhere_cache::sample(&client, id, zone).await?;

    Ok(())
}

pub async fn run_rapid_cache_examples(buckets: &mut Vec<String>) -> anyhow::Result<()> {
    use google_cloud_test_utils::runtime_config::zone_id;
    let _guard = enable_info_tracing();

    // Rapid Cache requires a regional, HNS-enabled bucket in the same region
    // as the cache zone.
    let zone = zone_id();
    let region = zone
        .rsplit_once('-')
        .map(|(region, _)| region)
        .unwrap_or(zone.as_str());
    tracing::info!("Create bucket for rapid cache examples in {region}");
    let (client, bucket) = create_test_hns_bucket_in_location(region).await?;
    let id = bucket
        .name
        .strip_prefix("projects/_/buckets/")
        .expect("bucket name has prefix");
    buckets.push(id.to_string());

    // The Rapid Cache ID must be the same as the zone.
    let cache_id = zone.as_str();
    let cache_name = format!("{}/rapidCaches/{cache_id}", bucket.name);

    tracing::info!("running control_create_rapid_cache");
    // If the create sample fails there is no cache to disable here. The bucket
    // cleanup still disables any rapid cache left in the bucket.
    control::create_rapid_cache::sample(&client, id, &zone).await?;

    // The cache exists now. Run the remaining samples, and then always disable
    // the cache, even if one of them failed.
    let result = run_rapid_cache_samples_after_create(&client, id, cache_id, &cache_name).await;
    tracing::info!("running control_disable_rapid_cache");
    let disable = disable_rapid_cache_and_wait(&client, id, cache_id, &cache_name).await;
    if let (Err(_), Err(e)) = (&result, &disable) {
        tracing::error!("error disabling rapid cache {cache_name}: {e:?}");
    }
    result?;
    disable
}

async fn run_rapid_cache_samples_after_create(
    client: &StorageControl,
    bucket_id: &str,
    cache_id: &str,
    cache_name: &str,
) -> anyhow::Result<()> {
    let created = client.get_rapid_cache().set_name(cache_name).send().await?;
    anyhow::ensure!(
        created.state.eq_ignore_ascii_case("running"),
        "unexpected state after create: {created:?}"
    );
    anyhow::ensure!(
        created.cache_type == "rapid-cache-ultra",
        "unexpected cache type after create: {created:?}"
    );

    tracing::info!("running control_get_rapid_cache");
    control::get_rapid_cache::sample(client, bucket_id, cache_id).await?;

    tracing::info!("running control_list_rapid_caches");
    control::list_rapid_caches::sample(client, bucket_id).await?;
    let mut found = false;
    let mut caches = client
        .list_rapid_caches()
        .set_parent(format!("projects/_/buckets/{bucket_id}"))
        .by_item();
    while let Some(cache) = caches.next().await {
        if cache?.name == cache_name {
            found = true;
            break;
        }
    }
    anyhow::ensure!(found, "cannot find {cache_name} in list_rapid_caches()");

    tracing::info!("running control_update_rapid_cache");
    control::update_rapid_cache::sample(client, bucket_id, cache_id).await?;
    let updated = client.get_rapid_cache().set_name(cache_name).send().await?;
    anyhow::ensure!(
        updated.ttl == Some(google_cloud_wkt::Duration::clamp(172800, 0)),
        "unexpected ttl after update: {updated:?}"
    );
    Ok(())
}

/// Runs the disable sample and waits, with a short bound, for the cache to
/// reach the "disabled" state.
///
/// The disable sample does not wait for its long-running operation, which
/// completes only after the cache is fully removed (often more than an hour).
/// The cache state changes to "disabled" within seconds, so poll that instead.
async fn disable_rapid_cache_and_wait(
    client: &StorageControl,
    bucket_id: &str,
    cache_id: &str,
    cache_name: &str,
) -> anyhow::Result<()> {
    control::disable_rapid_cache::sample(client, bucket_id, cache_id).await?;
    let wait = async {
        loop {
            let cache = client.get_rapid_cache().set_name(cache_name).send().await?;
            if cache.state.eq_ignore_ascii_case("disabled") {
                return anyhow::Ok(());
            }
            tokio::time::sleep(RAPID_CACHE_DISABLE_POLL_PERIOD).await;
        }
    };
    tokio::time::timeout(RAPID_CACHE_DISABLE_TIMEOUT, wait)
        .await
        .map_err(|_| {
            anyhow::anyhow!(
                "rapid cache {cache_name} not disabled after {RAPID_CACHE_DISABLE_TIMEOUT:?}"
            )
        })?
}

pub async fn run_bucket_examples(buckets: &mut Vec<String>) -> anyhow::Result<()> {
    let _guard = enable_info_tracing();

    let client = control_client().await?;
    let project_id = std::env::var("GOOGLE_CLOUD_PROJECT")?;
    let service_account = std::env::var("GOOGLE_CLOUD_RUST_TEST_SERVICE_ACCOUNT")?;
    let kms_ring = std::env::var("GOOGLE_CLOUD_RUST_TEST_STORAGE_KMS_RING")?;

    // We create multiple buckets because there is a rate limit on bucket
    // changes.
    let id = random_bucket_id();
    buckets.push(id.clone());
    tracing::info!("running create_bucket example");
    buckets::create_bucket::sample(&client, &project_id, &id).await?;
    tracing::info!("running list_buckets example");
    buckets::list_buckets::sample(&client, &project_id).await?;
    tracing::info!("running delete_bucket example");
    buckets::delete_bucket::sample(&client, &id).await?;

    // Create a new bucket for several tests.
    let id = random_bucket_id();
    buckets.push(id.clone());
    tracing::info!("running create_bucket example [2]");
    buckets::create_bucket::sample(&client, &project_id, &id).await?;
    tracing::info!("running change_default_storage_class example");
    buckets::change_default_storage_class::sample(&client, &id).await?;
    tracing::info!("running get_bucket_metadata example");
    buckets::get_bucket_metadata::sample(&client, &id).await?;
    tracing::info!("running add_bucket_label example");
    buckets::add_bucket_label::sample(&client, &id, "test-label", "test-value").await?;
    tracing::info!("running remove_bucket_label example");
    buckets::remove_bucket_label::sample(&client, &id, "test-label").await?;
    tracing::info!("running get_default_event_based_hold example");
    buckets::get_default_event_based_hold::sample(&client, &id).await?;
    tracing::info!("running enable_default_event_based_hold example");
    buckets::enable_default_event_based_hold::sample(&client, &id).await?;
    tracing::info!("running disable_default_event_based_hold example");
    buckets::disable_default_event_based_hold::sample(&client, &id).await?;
    tracing::info!("running set_public_access_prevention_unspecified example");
    buckets::set_public_access_prevention_unspecified::sample(&client, &id).await?;
    tracing::info!("running set_public_access_prevention_inherited example");
    buckets::set_public_access_prevention_inherited::sample(&client, &id).await?;
    tracing::info!("running get_public_access_prevention example");
    buckets::get_public_access_prevention::sample(&client, &id).await?;
    tracing::info!("running set_public_access_prevention_enforced example");
    buckets::set_public_access_prevention_enforced::sample(&client, &id).await?;
    tracing::info!("running get_public_access_prevention example");
    buckets::get_public_access_prevention::sample(&client, &id).await?;
    tracing::info!("running enable_uniform_bucket_level_access example");
    buckets::enable_uniform_bucket_level_access::sample(&client, &id).await?;
    tracing::info!("running get_uniform_bucket_level_access example");
    buckets::get_uniform_bucket_level_access::sample(&client, &id).await?;
    tracing::info!("running disable_uniform_bucket_level_access example");
    buckets::disable_uniform_bucket_level_access::sample(&client, &id).await?;
    tracing::info!("running view_versioning_status example");
    buckets::view_versioning_status::sample(&client, &id).await?;
    tracing::info!("running enable_versioning example");
    buckets::enable_versioning::sample(&client, &id).await?;
    tracing::info!("running view_versioning_status example");
    buckets::view_versioning_status::sample(&client, &id).await?;
    tracing::info!("running disable_versioning example");
    buckets::disable_versioning::sample(&client, &id).await?;
    tracing::info!("running view_versioning_status example");
    buckets::view_versioning_status::sample(&client, &id).await?;
    tracing::info!("running view_lifecycle_management_configuration example");
    buckets::view_lifecycle_management_configuration::sample(&client, &id).await?;
    tracing::info!("running enable_bucket_lifecycle_management example");
    buckets::enable_bucket_lifecycle_management::sample(&client, &id).await?;
    tracing::info!("running set_lifecycle_abort_multipart_upload example");
    buckets::set_lifecycle_abort_multipart_upload::sample(&client, &id).await?;
    tracing::info!("running disable_bucket_lifecycle_management example");
    buckets::disable_bucket_lifecycle_management::sample(&client, &id).await?;
    tracing::info!("running print_bucket_website_configuration example");
    buckets::print_bucket_website_configuration::sample(&client, &id).await?;
    tracing::info!("running define_bucket_website_configuration example");
    buckets::define_bucket_website_configuration::sample(&client, &id, "index.html", "404.html")
        .await?;
    tracing::info!("running cors_configuration example");
    buckets::cors_configuration::sample(&client, &id).await?;
    tracing::info!("running remove_cors_configuration example");
    buckets::remove_cors_configuration::sample(&client, &id).await?;
    tracing::info!("running remove_retention_policy example");
    buckets::remove_retention_policy::sample(&client, &id).await?;
    tracing::info!("running set_retention_policy example");
    buckets::set_retention_policy::sample(&client, &id, 60).await?;
    tracing::info!("running get_retention_policy example");
    buckets::get_retention_policy::sample(&client, &id).await?;
    tracing::info!("running lock_retention_policy example");
    buckets::lock_retention_policy::sample(&client, &id).await?;
    tracing::info!("running print_bucket_acl example");
    buckets::print_bucket_acl::sample(&client, &id).await?;
    tracing::info!("running add_bucket_owner example");
    buckets::add_bucket_owner::sample(&client, &id, &service_account).await?;
    tracing::info!("running remove_bucket_owner example");
    buckets::remove_bucket_owner::sample(&client, &id, &service_account).await?;
    tracing::info!("running add_bucket_default_owner example");
    buckets::add_bucket_default_owner::sample(&client, &id, &service_account).await?;
    tracing::info!("running remove_bucket_default_owner example");
    buckets::remove_bucket_default_owner::sample(&client, &id, &service_account).await?;
    tracing::info!("running print_bucket_acl_for_user example");
    buckets::print_bucket_acl_for_user::sample(&client, &id).await?;

    let id = random_bucket_id();
    buckets.push(id.clone());
    tracing::info!("running create_bucket example [3]");
    buckets::create_bucket::sample(&client, &project_id, &id).await?;
    tracing::info!("running set_autoclass example");
    buckets::set_autoclass::sample(&client, &id).await?;
    tracing::info!("running get_autoclass example");
    buckets::get_autoclass::sample(&client, &id).await?;

    tracing::info!("running enable_requester_pays example");
    buckets::enable_requester_pays::sample(&client, &id).await?;
    tracing::info!("running get_requester_pays_status example");
    buckets::get_requester_pays_status::sample(&client, &id, &project_id).await?;
    tracing::info!("running disable_requester_pays example");
    buckets::disable_requester_pays::sample(&client, &id, &project_id).await?;

    let id = random_bucket_id();
    buckets.push(id.clone());
    tracing::info!("running quickstart example");
    quickstart::sample(&client, &project_id, &id).await?;

    let id = random_bucket_id();
    buckets.push(id.clone());
    tracing::info!("running create_bucket_class_location example");
    buckets::create_bucket_class_location::sample(&client, &project_id, &id).await?;

    let id = random_bucket_id();
    buckets.push(id.clone());
    tracing::info!("running create_bucket_with_encryption_enforcement example");
    buckets::create_bucket_with_encryption_enforcement::sample(&client, &project_id, &id).await?;
    tracing::info!("running set_bucket_encryption_enforcement example");
    buckets::set_bucket_encryption_enforcement::sample(&client, &id).await?;

    let id = random_bucket_id();
    buckets.push(id.clone());
    tracing::info!("running create_bucket_dual_region example");
    buckets::create_bucket_dual_region::sample(&client, &project_id, &id).await?;

    let id = random_bucket_id();
    buckets.push(id.clone());
    tracing::info!("running create_bucket_turbo_replication example");
    buckets::create_bucket_turbo_replication::sample(&client, &project_id, &id).await?;
    tracing::info!("running set_rpo_default example");
    buckets::set_rpo_default::sample(&client, &id).await?;
    tracing::info!("running set_rpo_async_turbo example");
    buckets::set_rpo_async_turbo::sample(&client, &id).await?;

    let id = random_bucket_id();
    buckets.push(id.clone());
    tracing::info!("running create_bucket_hierarchical_namespace example");
    buckets::create_bucket_hierarchical_namespace::sample(&client, &project_id, &id).await?;

    let id = random_bucket_id();
    buckets.push(id.clone());
    tracing::info!("running create_bucket_with_object_retention example");
    buckets::create_bucket_with_object_retention::sample(&client, &project_id, &id).await?;

    // Use a new bucket to avoid clashing policies from the previous examples.
    let id = random_bucket_id();
    buckets.push(id.clone());
    tracing::info!("running create_bucket_hierarchical_namespace example [2]");
    buckets::create_bucket_hierarchical_namespace::sample(&client, &project_id, &id).await?;
    tracing::info!("running add_bucket_iam_member example");
    buckets::add_bucket_iam_member::sample(
        &client,
        &id,
        "roles/storage.objectViewer",
        &format!("serviceAccount:{service_account}"),
    )
    .await?;
    tracing::info!("running remove_bucket_iam_member example");
    buckets::remove_bucket_iam_member::sample(
        &client,
        &id,
        "roles/storage.objectViewer",
        &format!("serviceAccount:{service_account}"),
    )
    .await?;
    #[cfg(feature = "skipped-integration-tests")]
    {
        // Skip, the internal Google policies prevent granting public access to
        // any buckets in our test projects.
        tracing::info!("running set_bucket_public_iam example");
        buckets::set_bucket_public_iam::sample(&client, &id).await?;
    }
    tracing::info!("running add_bucket_conditional_iam_binding example");
    buckets::add_bucket_conditional_iam_binding::sample(&client, &id, &service_account).await?;
    tracing::info!("running remove_bucket_conditional_iam_binding example");
    buckets::remove_bucket_conditional_iam_binding::sample(&client, &id).await?;
    tracing::info!("running view_bucket_iam_members example");
    buckets::view_bucket_iam_members::sample(&client, &id).await?;

    let id = random_bucket_id();
    buckets.push(id.clone());
    tracing::info!("create bucket for KMS tests");
    let kms_key = create_bucket_kms_key(&client, project_id, kms_ring, &id).await?;
    tracing::info!("running set_bucket_default_kms_key example");
    buckets::set_bucket_default_kms_key::sample(&client, &id, &kms_key).await?;
    tracing::info!("running get_bucket_default_kms_key example");
    buckets::get_bucket_default_kms_key::sample(&client, &id).await?;
    tracing::info!("running delete_bucket_default_kms_key example");
    buckets::delete_bucket_default_kms_key::sample(&client, &id).await?;

    Ok(())
}

pub async fn run_managed_folder_examples(buckets: &mut Vec<String>) -> anyhow::Result<()> {
    let _guard = enable_info_tracing();

    let client = control_client().await?;
    let project_id = std::env::var("GOOGLE_CLOUD_PROJECT")?;

    let id = random_bucket_id();
    buckets.push(id.clone());
    buckets::create_bucket_hierarchical_namespace::sample(&client, &project_id, &id).await?;

    tracing::info!("running control::quickstart example");
    control::quickstart::sample(&client, &id).await?;

    tracing::info!("running control::managed_folder_create example");
    control::managed_folder_create::sample(&client, &id).await?;
    tracing::info!("running control::managed_folder_get example");
    control::managed_folder_get::sample(&client, &id).await?;
    tracing::info!("running control::managed_folder_list example");
    control::managed_folder_list::sample(&client, &id).await?;
    tracing::info!("running control::managed_folder_delete example");
    control::managed_folder_delete::sample(&client, &id).await?;

    tracing::info!("running control::create_folder example");
    control::create_folder::sample(&client, &id).await?;
    tracing::info!("running control::get_folder example");
    control::get_folder::sample(&client, &id).await?;
    tracing::info!("running control::rename_folder example");
    control::rename_folder::sample(&client, &id).await?;
    tracing::info!("running control::list_folders example");
    control::list_folders::sample(&client, &id).await?;

    // Create a folder for the delete_folder example.
    let _ = client
        .create_folder()
        .set_parent(format!("projects/_/buckets/{id}"))
        .set_folder_id("deleted-folder-id")
        .send()
        .await?;

    tracing::info!("running control::delete_folder example");
    control::delete_folder::sample(&client, &id).await?;

    // Create a nested folder so the recursive delete example removes a
    // non-empty folder.
    let _ = client
        .create_folder()
        .set_parent(format!("projects/_/buckets/{id}"))
        .set_folder_id("parent-folder-id/child-folder-id")
        .set_recursive(true)
        .send()
        .await?;

    tracing::info!("running control::delete_folder_recursive example");
    control::delete_folder_recursive::sample(&client, &id, "parent-folder-id").await?;

    Ok(())
}

pub async fn run_object_examples(buckets: &mut Vec<String>) -> anyhow::Result<()> {
    let _guard = enable_info_tracing();

    let control = control_client().await?;
    let client = Storage::builder().build().await?;
    let project_id = std::env::var("GOOGLE_CLOUD_PROJECT")?;
    let service_account = std::env::var("GOOGLE_CLOUD_RUST_TEST_SERVICE_ACCOUNT")?;
    let kms_ring = std::env::var("GOOGLE_CLOUD_RUST_TEST_STORAGE_KMS_RING")?;

    let id = random_bucket_id();
    buckets.push(id.clone());
    buckets::create_bucket::sample(&control, &project_id, &id).await?;

    let (archived_copy, archived_delete) = make_test_objects(&client, &id).await?;

    tracing::info!("create temp file for upload");
    let file_to_upload = tempfile::NamedTempFile::new()?;
    let file_to_upload_path = file_to_upload.path().to_str().unwrap();
    tokio::fs::write(file_to_upload_path, "hello world from file").await?;

    run_object_file_and_stream_examples(&client, &id, file_to_upload_path).await?;
    run_object_management_examples(&control, &id, &archived_copy, &archived_delete).await?;
    run_object_kms_and_csek_examples(
        &control,
        &client,
        &project_id,
        &kms_ring,
        buckets,
        file_to_upload_path,
    )
    .await?;

    #[cfg(google_cloud_unstable_storage_bidi)]
    run_object_appendable_examples(&control, &client, &project_id, buckets).await?;

    run_object_retention_examples(&control, &client, &project_id, &service_account, buckets)
        .await?;

    Ok(())
}

async fn make_test_objects(client: &Storage, id: &str) -> anyhow::Result<(Object, Object)> {
    tracing::info!("create test objects for the examples");
    // Need a vector to accumulate the data. Using a slice of futures overflows
    // the stack on macOS.
    let mut writers = Vec::new();
    [
        "object-to-download.txt",
        "prefixes/are-not-always/folders-001",
        "prefixes/are-not-always/folders-002",
        "prefixes/are-not-always/folders-003",
        "prefixes/are-not-always/folders-004/abc",
        "prefixes/are-not-always/folders-004/def",
        "object-to-copy",
        "object-to-update",
        "object-to-read",
        "deleted-object-name",
        "object-with-contexts",
        "compose-source-object-1",
        "compose-source-object-2",
        "update-storage-class",
        "object-to-move",
    ]
    .into_iter()
    .for_each(|name| writers.push(Box::pin(make_object(client, id, name))));
    let _ = futures::future::join_all(writers)
        .await
        .into_iter()
        .collect::<anyhow::Result<Vec<_>>>()?;
    // We need to remember the metadata for these objects, so we create them
    // outside of the loop.
    let archived_copy = make_object(client, id, "object-generation-to-copy").await?;
    let archived_delete = make_object(client, id, "object-generation-to-delete").await?;
    Ok((archived_copy, archived_delete))
}

async fn run_object_file_and_stream_examples(
    client: &Storage,
    id: &str,
    file_to_upload_path: &str,
) -> anyhow::Result<()> {
    tracing::info!("running stream_file_upload example");
    objects::stream_file_upload::sample(client, id).await?;
    tracing::info!("running stream_file_download example");
    objects::stream_file_download::sample(client, id).await?;

    tracing::info!("running upload_file example");
    objects::upload_file::sample(client, id, "uploaded-file.txt", file_to_upload_path).await?;
    tracing::info!("running download_file example");
    let downloaded_file = tempfile::NamedTempFile::new()?;
    let downloaded_file_path = downloaded_file.path().to_str().unwrap();
    objects::download_file::sample(client, id, "uploaded-file.txt", downloaded_file_path).await?;
    tracing::info!("checking downloaded file content");
    let content = tokio::fs::read_to_string(downloaded_file_path).await?;
    assert_eq!(content, "hello world from file");

    tracing::info!("running download_public_file example");
    // Public object containing 2B of data.
    let public_bucket = "gcp-public-data-arco-era5";
    let public_object = "ar/1959-2022-1h-240x121_equiangular_with_poles_conservative.zarr/.zattrs";
    objects::download_public_file::sample(public_bucket, public_object).await?;

    tracing::info!("running download_byte_range example");
    objects::download_byte_range::sample(client, id, "object-to-download.txt", 4, 10).await?;

    tracing::info!("running open_object_single_ranged_read example");
    let downloaded_file = tempfile::NamedTempFile::new()?;
    let downloaded_file_name = downloaded_file.path().to_str().unwrap();
    let object_name = "object-to-download.txt";
    let range_start = 4;
    let range_end = 10;
    objects::open_object_single_ranged_read::sample(
        client,
        id,
        object_name,
        range_start,
        range_end,
        downloaded_file_name,
    )
    .await?;

    tracing::info!("running open_object_multiple_ranged_read example");
    objects::open_object_multiple_ranged_read::sample(client, id, object_name).await?;

    tracing::info!("running open_multiple_objects_ranged_read example");
    objects::open_multiple_objects_ranged_read::sample(
        client,
        id,
        &["object-to-download.txt", "object-to-read"],
    )
    .await?;

    tracing::info!("running open_object_read_full_object example");
    let downloaded_file = tempfile::NamedTempFile::new()?;
    let downloaded_file_name = downloaded_file.path().to_str().unwrap();
    objects::open_object_read_full_object::sample(client, id, object_name, downloaded_file_name)
        .await?;

    tracing::info!("running file_upload_from_memory example");
    objects::file_upload_from_memory::sample(client, id).await?;
    tracing::info!("running file_download_into_memory example");
    objects::file_download_into_memory::sample(client, id).await?;

    Ok(())
}

async fn run_object_management_examples(
    control: &StorageControl,
    id: &str,
    archived_copy: &Object,
    archived_delete: &Object,
) -> anyhow::Result<()> {
    tracing::info!("running list_files example");
    objects::list_files::sample(control, id).await?;
    tracing::info!("running list_files_with_prefix example");
    objects::list_files_with_prefix::sample(control, id).await?;
    tracing::info!("running list_file_archived_generations example");
    objects::list_file_archived_generations::sample(control, id).await?;
    tracing::info!("running set_metadata example");
    objects::set_metadata::sample(control, id).await?;
    tracing::info!("running get_metadata example");
    objects::get_metadata::sample(control, id).await?;
    tracing::info!("running print_file_acl example");
    objects::print_file_acl::sample(control, id).await?;
    tracing::info!("running print_file_acl_for_user example");
    objects::print_file_acl_for_user::sample(control, id).await?;
    tracing::info!("running get_kms_key example");
    objects::get_kms_key::sample(control, id).await?;
    tracing::info!("running set_event_based_hold example");
    objects::set_event_based_hold::sample(control, id).await?;
    tracing::info!("running release_event_based_hold example");
    objects::release_event_based_hold::sample(control, id).await?;
    tracing::info!("running set_temporary_hold example");
    objects::set_temporary_hold::sample(control, id).await?;
    tracing::info!("running release_temporary_hold example");
    objects::release_temporary_hold::sample(control, id).await?;
    tracing::info!("running delete_file example");
    objects::delete_file::sample(control, id).await?;
    tracing::info!("running delete_file_archived_generation example");
    objects::delete_file_archived_generation::sample(control, id, archived_delete.generation)
        .await?;
    tracing::info!("running copy_file example");
    objects::copy_file::sample(control, id, id).await?;
    tracing::info!("running copy_file_archived_generation example");
    objects::copy_file_archived_generation::sample(control, id, id, archived_copy.generation)
        .await?;
    tracing::info!("change_file_storage_class example");
    objects::change_file_storage_class::sample(control, id).await?;
    tracing::info!("running compose_file example");
    objects::compose_file::sample(control, id).await?;
    tracing::info!("running move_file example");
    objects::move_file::sample(control, id, id).await?;

    #[cfg(feature = "skipped-integration-tests")]
    {
        // Skip, the internal Google policies prevent granting public access to
        // any buckets in our test projects.
        tracing::info!("running make_public example");
        objects::make_public::sample(control, id).await?;
    }

    tracing::info!("running set_object_contexts example");
    objects::set_object_contexts::sample(control, id).await?;
    tracing::info!("running list_object_contexts example");
    objects::list_object_contexts::sample(control, id).await?;
    tracing::info!("running get_object_contexts example");
    objects::get_object_contexts::sample(control, id).await?;

    Ok(())
}

async fn run_object_kms_and_csek_examples(
    control: &StorageControl,
    client: &Storage,
    project_id: &str,
    kms_ring: &str,
    buckets: &mut Vec<String>,
    file_to_upload_path: &str,
) -> anyhow::Result<()> {
    let id = random_bucket_id();
    buckets.push(id.clone());
    tracing::info!("create bucket for KMS examples");
    let kms_key =
        create_bucket_kms_key(control, project_id.to_string(), kms_ring.to_string(), &id).await?;
    tracing::info!("running upload_with_kms_key example");
    objects::upload_with_kms_key::sample(client, &id, file_to_upload_path, &kms_key).await?;

    tracing::info!("running generate_encryption_key example");
    let csek_key = objects::generate_encryption_key::sample()?;
    tracing::info!("running upload_encrypted_file example");
    objects::upload_encrypted_file::sample(client, &id, "csek_file.txt", csek_key.clone()).await?;
    tracing::info!("running download_encrypted_file example");
    objects::download_encrypted_file::sample(client, &id, "csek_file.txt", csek_key.clone())
        .await?;
    tracing::info!("running rotate_encryption_key example");
    let new_csek_key = objects::generate_encryption_key::sample()?;
    objects::rotate_encryption_key::sample(
        control,
        &id,
        "csek_file.txt",
        csek_key.clone(),
        new_csek_key.clone(),
    )
    .await?;
    tracing::info!("running download_encrypted_file example with new key");
    objects::download_encrypted_file::sample(client, &id, "csek_file.txt", new_csek_key.clone())
        .await?;
    tracing::info!("running object_csek_to_cmek example");
    objects::object_csek_to_cmek::sample(control, &id, "csek_file.txt", new_csek_key, &kms_key)
        .await?;

    Ok(())
}

#[cfg(google_cloud_unstable_storage_bidi)]
async fn run_object_appendable_examples(
    control: &StorageControl,
    client: &Storage,
    project_id: &str,
    buckets: &mut Vec<String>,
) -> anyhow::Result<()> {
    tracing::info!("create rapid bucket for appendable examples");
    let (rapid_bucket_id, _) = create_rapid_bucket(control, project_id).await?;
    buckets.push(rapid_bucket_id.clone());

    tracing::info!("running open_appendable_object_send_and_append example");
    objects::open_appendable_object_send_and_append::sample(
        client,
        &rapid_bucket_id,
        "appendable-send-and-append",
    )
    .await?;

    tracing::info!("running create_and_write_appendable_object example");
    objects::create_and_write_appendable_object::sample(
        client,
        &rapid_bucket_id,
        "appendable-create-and-write",
    )
    .await?;

    tracing::info!("running pause_and_resume_appendable_upload example");
    objects::pause_and_resume_appendable_upload::sample(
        client,
        &rapid_bucket_id,
        "appendable-pause-resume",
    )
    .await?;

    tracing::info!("running finalize_appendable_object_upload example");
    objects::finalize_appendable_object_upload::sample(
        client,
        &rapid_bucket_id,
        "appendable-finalize",
    )
    .await?;

    tracing::info!("running read_appendable_object_tail example");
    objects::read_appendable_object_tail::sample(client, &rapid_bucket_id, "appendable-read-tail")
        .await?;

    Ok(())
}

async fn run_object_retention_examples(
    control: &StorageControl,
    client: &Storage,
    project_id: &str,
    service_account: &str,
    buckets: &mut Vec<String>,
) -> anyhow::Result<()> {
    tracing::info!("create bucket for object ACL, retention examples");
    let id = random_bucket_id();
    buckets.push(id.clone());
    let _ = control
        .create_bucket()
        .set_parent("projects/_")
        .set_bucket_id(id.clone())
        .set_bucket(
            Bucket::new()
                .set_project(format!("projects/{project_id}"))
                .set_iam_config(IamConfig::new().set_uniform_bucket_level_access(
                    UniformBucketLevelAccess::new().set_enabled(false),
                ))
                .set_object_retention(ObjectRetention::new().set_enabled(true))
                // Enable garbage collection.
                .set_labels([("integration-test", "true")]),
        )
        .send()
        .await?;
    tracing::info!("create test object for object ACL examples");
    let _ = make_object(client, &id, "object-to-update").await;
    tracing::info!("running add_file_owner example");
    objects::add_file_owner::sample(control, &id, service_account).await?;
    tracing::info!("running remove_file_owner example");
    objects::remove_file_owner::sample(control, &id, service_account).await?;
    tracing::info!("running set_object_retention_policy example");
    objects::set_object_retention_policy::sample(control, &id).await?;

    Ok(())
}

pub async fn run_signed_url_examples() -> anyhow::Result<()> {
    let _guard = enable_info_tracing();
    match CredentialsBuilder::default().build_signer() {
        Err(err) if err.is_not_supported() => {
            tracing::warn!(
                "skipping signed_urls examples because the credentials type is not supported"
            );
            return Ok(());
        }
        Err(e) => return Err(e.into()),
        Ok(_) => {}
    };
    let id = random_bucket_id();
    tracing::info!("running generate_signed_url_v4 example");
    objects::generate_signed_url_v4::sample(&id, "object-to-read").await?;
    tracing::info!("running generate_signed_post_policy_v4 example");
    objects::generate_signed_post_policy_v4::sample(&id, "object-to-upload-via-post").await?;
    tracing::info!("running generate_upload_signed_url_v4 example");
    objects::generate_upload_signed_url_v4::sample(&id, "object-to-upload").await?;
    Ok(())
}

pub async fn run_client_examples(buckets: &mut Vec<String>) -> anyhow::Result<()> {
    let _guard = enable_info_tracing();

    let control = control_client().await?;
    let client = Storage::builder().build().await?;
    let project_id = std::env::var("GOOGLE_CLOUD_PROJECT")?;

    let id = random_bucket_id();
    buckets.push(id.clone());
    tracing::info!("create bucket for client examples");
    buckets::create_bucket_hierarchical_namespace::sample(&control, &project_id, &id).await?;
    make_object(&client, &id, "hello-world.txt").await?;

    tracing::info!("running set_client_endpoint example");
    client::set_client_endpoint::sample(&id).await?;

    tracing::info!("running storage_configure_retries example");
    client::configure_retries::sample(&id).await?;

    tracing::info!("running storage_quota_project example");
    client::quota_project::sample(&id, &project_id).await?;

    tracing::info!("running storage_custom_headers example");
    client::custom_headers::sample(&id).await?;

    tracing::info!("running storage_enable_otel_tracing example");
    client::enable_otel_tracing::sample(&id).await?;

    Ok(())
}

/// Returns an exponential backoff policy suitable for integration tests that
/// create, mutate, or delete buckets under GCS project-level rate limits.
///
/// GCS enforces project-level rate limits on bucket creation (at most one
/// bucket every 2 seconds) and bucket mutations (at most once per second):
/// <https://cloud.google.com/storage/quotas>
pub fn test_backoff_policy() -> ExponentialBackoff {
    const BUCKET_CREATION_DELAY: Duration = Duration::from_secs(2);
    const BUCKET_MUTATION_DELAY: Duration = Duration::from_secs(1);

    // Use a longer than normal initial backoff to handle bucket creation and
    // mutation rate limit errors.
    ExponentialBackoffBuilder::new()
        .with_initial_delay(std::cmp::max(BUCKET_CREATION_DELAY, BUCKET_MUTATION_DELAY))
        .with_maximum_delay(Duration::from_secs(60))
        .build()
        .expect("static backoff policy configuration should succeed")
}

/// Returns a retry policy suitable for integration tests that create, mutate,
/// or delete buckets against a shared CI project.
///
/// Uses a time limit rather than a small attempt count so transient
/// `RESOURCE_EXHAUSTED` bursts from concurrent CI runs can back off and
/// succeed while permanent errors still fail immediately.
pub fn test_retry_policy() -> impl RetryPolicy {
    RetryableErrors.with_time_limit(Duration::from_secs(300))
}

/// Returns a [`StorageControl`] client builder pre-configured with
/// [`test_backoff_policy()`] and [`test_retry_policy()`].
pub fn test_control_builder() -> google_cloud_storage::builder::storage_control::ClientBuilder {
    StorageControl::builder()
        .with_backoff_policy(test_backoff_policy())
        .with_retry_policy(test_retry_policy())
}

async fn control_client() -> anyhow::Result<StorageControl> {
    let control = StorageControl::builder()
        .with_backoff_policy(test_backoff_policy())
        .with_retry_policy(
            // Retry all errors, the examples are tested with on newly created
            // buckets, using a static configuration. Most likely the errors are
            // network problems and can be safely retried. Or at least, we will
            // get fewer flakes from retrying failures vs. not.
            RetryableErrors
                .with_time_limit(Duration::from_secs(900))
                .always_idempotent(),
        )
        .build()
        .await?;
    Ok(control)
}

async fn make_object(client: &Storage, bucket_id: &str, name: &str) -> anyhow::Result<Object> {
    const VEXING: &str = "how vexingly quick daft zebras jump\n";
    let object = client
        .write_object(format!("projects/_/buckets/{bucket_id}"), name, VEXING)
        // Creating test objects in a temporary test bucket is safe to
        // retry on transient network errors by overwriting with the same data.
        .with_idempotency(true)
        .send_buffered()
        .await?;
    Ok(object)
}

async fn create_bucket_kms_key(
    client: &StorageControl,
    project_id: String,
    kms_ring: String,
    id: &String,
) -> Result<String, anyhow::Error> {
    let _ = client
        .create_bucket()
        .set_parent("projects/_")
        .set_bucket_id(id)
        .set_bucket(
            google_cloud_storage::model::Bucket::new()
                .set_project(format!("projects/{project_id}"))
                .set_location("US-CENTRAL1")
                .set_labels([("integration-test", "true")]),
        )
        .send()
        .await?;
    let kms_key = format!(
        "projects/{project_id}/locations/us-central1/keyRings/{kms_ring}/cryptoKeys/storage-examples"
    );
    Ok(kms_key)
}

pub async fn create_test_bucket() -> anyhow::Result<(StorageControl, Bucket)> {
    let project_id = std::env::var("GOOGLE_CLOUD_PROJECT")?;
    let client = test_control_builder().with_tracing().build().await?;
    cleanup_stale_buckets(&client, &project_id).await;

    let bucket_id = crate::random_bucket_id();

    tracing::info!("create_test_bucket()");
    let create = client
        .create_bucket()
        .set_parent("projects/_")
        .set_bucket_id(bucket_id)
        .set_bucket(
            Bucket::new()
                .set_project(format!("projects/{project_id}"))
                .set_location("us-central1")
                .set_labels([("integration-test", "true")]),
        )
        .with_idempotency(true)
        .send()
        .await?;
    println!("create_test_bucket(): {create:?}");
    Ok((client, create))
}

pub async fn create_test_hns_bucket() -> anyhow::Result<(StorageControl, Bucket)> {
    create_test_hns_bucket_in_location("us-central1").await
}

pub async fn create_test_hns_bucket_in_location(
    location: &str,
) -> anyhow::Result<(StorageControl, Bucket)> {
    let project_id = std::env::var("GOOGLE_CLOUD_PROJECT")?;
    let client = test_control_builder().with_tracing().build().await?;
    cleanup_stale_buckets(&client, &project_id).await;

    let bucket_id = crate::random_bucket_id();

    let create = client
        .create_bucket()
        .set_parent("projects/_")
        .set_bucket_id(bucket_id)
        .set_bucket(
            Bucket::new()
                .set_project(format!("projects/{project_id}"))
                .set_location(location)
                .set_labels([("integration-test", "true")])
                .set_hierarchical_namespace(HierarchicalNamespace::new().set_enabled(true))
                .set_iam_config(IamConfig::new().set_uniform_bucket_level_access(
                    UniformBucketLevelAccess::new().set_enabled(true),
                )),
        )
        .with_idempotency(true)
        .send()
        .await?;
    println!("create_test_hns_bucket(): {create:?}");
    Ok((client, create))
}

pub async fn create_test_rapid_bucket() -> anyhow::Result<(StorageControl, Bucket)> {
    let project_id = std::env::var("GOOGLE_CLOUD_PROJECT")?;
    let client = test_control_builder().with_tracing().build().await?;
    cleanup_stale_buckets(&client, &project_id).await;

    let (_, create) = create_rapid_bucket(&client, &project_id).await?;
    Ok((client, create))
}

fn rapid_candidate_zones(default_zone: &str, default_region: &str) -> (String, Vec<String>) {
    let region = default_zone
        .rsplit_once('-')
        .map(|(r, _)| r.to_string())
        .unwrap_or_else(|| default_region.to_string());

    // Try the preferred zone first, followed by other standard zones in the same region.
    let mut candidate_zones = vec![default_zone.to_string()];
    for suffix in ["a", "b", "c", "f"] {
        let zone = format!("{region}-{suffix}");
        if !candidate_zones.contains(&zone) {
            candidate_zones.push(zone);
        }
    }
    (region, candidate_zones)
}

async fn create_rapid_bucket(
    client: &StorageControl,
    project_id: &str,
) -> anyhow::Result<(String, Bucket)> {
    use google_cloud_test_utils::runtime_config::{region_id, zone_id};
    let (region, candidate_zones) = rapid_candidate_zones(&zone_id(), &region_id());
    create_rapid_bucket_in_zones(client, project_id, &region, &candidate_zones).await
}

async fn create_rapid_bucket_in_zones(
    client: &StorageControl,
    project_id: &str,
    region: &str,
    candidate_zones: &[String],
) -> anyhow::Result<(String, Bucket)> {
    let mut last_error = None;
    for zone in candidate_zones {
        let bucket_id = crate::random_bucket_id();
        tracing::info!("attempting to create rapid bucket {bucket_id} in {zone}");

        let create = client
            .create_bucket()
            .set_parent("projects/_")
            .set_bucket_id(&bucket_id)
            .set_bucket(
                Bucket::new()
                    .set_project(format!("projects/{project_id}"))
                    .set_location(region)
                    .set_custom_placement_config(
                        CustomPlacementConfig::new().set_data_locations([zone]),
                    )
                    .set_storage_class("RAPID")
                    .set_labels([("integration-test", "true")])
                    .set_hierarchical_namespace(HierarchicalNamespace::new().set_enabled(true))
                    .set_iam_config(IamConfig::new().set_uniform_bucket_level_access(
                        UniformBucketLevelAccess::new().set_enabled(true),
                    )),
            )
            // Limit attempts per zone so zonal stockout errors fall back to
            // the next candidate zone quickly instead of retrying one zone for
            // the full time limit.
            .with_retry_policy(RetryableErrors.with_attempt_limit(5))
            .with_idempotency(true)
            .send()
            .await;

        match create {
            Ok(bucket) => {
                println!("create_test_rapid_bucket(): created {bucket_id} in {zone}: {bucket:?}");
                return Ok((bucket_id, bucket));
            }
            Err(e) => {
                tracing::warn!("failed to create rapid bucket in {zone}: {e:?}");
                last_error = Some(e);
            }
        }
    }

    Err(last_error
        .map(anyhow::Error::from)
        .unwrap_or_else(|| anyhow::anyhow!("no candidate zones available")))
}

pub async fn cleanup_stale_buckets(client: &StorageControl, project_id: &str) {
    run_stale_bucket_cleanup(
        STALE_BUCKET_CLEANUP_TIMEOUT,
        cleanup_stale_buckets_inner(client, project_id),
    )
    .await
}

async fn run_stale_bucket_cleanup<F>(timeout: Duration, cleanup: F)
where
    F: std::future::Future<Output = anyhow::Result<()>>,
{
    match tokio::time::timeout(timeout, cleanup).await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => {
            tracing::warn!("stale bucket cleanup failed; continuing: {e:?}");
        }
        Err(_) => {
            tracing::warn!(
                "stale bucket cleanup timed out after {:.1}s; continuing",
                timeout.as_secs_f64()
            );
        }
    }
}

async fn cleanup_stale_buckets_inner(
    client: &StorageControl,
    project_id: &str,
) -> anyhow::Result<()> {
    use std::time::{SystemTime, UNIX_EPOCH};
    let stale_deadline = SystemTime::now().duration_since(UNIX_EPOCH)?;
    let stale_deadline = stale_deadline - Duration::from_secs(48 * 60 * 60);
    let stale_deadline = google_cloud_wkt::Timestamp::clamp(stale_deadline.as_secs() as i64, 0);

    let mut buckets = client
        .list_buckets()
        .set_parent(format!("projects/{project_id}"))
        .by_item();
    let mut buckets_to_cleanup = Vec::new();
    while let Some(bucket) = buckets.next().await {
        let bucket = bucket?;
        if bucket
            .labels
            .get("integration-test")
            .is_some_and(|v| v == "true")
            && bucket.create_time.is_some_and(|v| v < stale_deadline)
        {
            buckets_to_cleanup.push(bucket.name);
        }
    }

    println!("cleaning up {} buckets", buckets_to_cleanup.len());

    // Many integration-test workers can run at once against the same project.
    // A fixed sleep between `DeleteBucket` calls in *this* process does not
    // coordinate with other processes, so it does not prevent shared rate limits.
    //
    // Instead we:
    // 1) Empty buckets in parallel — listing/deleting objects and other child
    //    resources per bucket still uses `join_all` inside each bucket so work
    //    completes quickly; different buckets are emptied concurrently.
    // 2) Call `DeleteBucket` strictly one-after-another, and on retryable /
    //    rate-limit-style errors back off with exponential delay whose **initial**
    //    wait is at least 2 seconds. That slows down *every* runner when the API
    //    pushes back, which is the practical mitigation across processes.
    let bucket_names = buckets_to_cleanup;
    let empty_tasks = bucket_names.iter().map(|name| {
        let client = client.clone();
        let project_id = project_id.to_string();
        async move { empty_bucket_contents(&client, name, &project_id).await }
    });
    for result in futures::future::join_all(empty_tasks).await {
        if let Err(e) = result {
            tracing::error!("error emptying stale bucket before delete: {e:?}");
        }
    }

    for name in bucket_names {
        if let Err(e) = delete_bucket_with_error_backoff(client, &name).await {
            println!("error deleting bucket {name}: {e:?}");
        }
    }

    Ok(())
}

/// Delete one bucket, using the client's retry loop with exponential backoff
/// (initial delay >= 2s, capped). See [`cleanup_stale_buckets`].
async fn delete_bucket_with_error_backoff(
    client: &StorageControl,
    name: &str,
) -> anyhow::Result<()> {
    let backoff = ExponentialBackoffBuilder::new()
        .with_initial_delay(Duration::from_secs(2))
        .with_maximum_delay(Duration::from_secs(120))
        .build()?;
    client
        .delete_bucket()
        .set_name(name)
        .with_backoff_policy(backoff)
        .with_idempotency(true)
        .send()
        .await?;
    Ok(())
}

fn clean_project_id(project_id: &str) -> &str {
    project_id.strip_prefix("projects/").unwrap_or(project_id)
}

pub async fn cleanup_bucket(
    client: StorageControl,
    name: String,
    project_id: String,
) -> anyhow::Result<()> {
    let project_id = clean_project_id(&project_id);
    empty_bucket_contents(&client, &name, project_id).await?;
    delete_bucket_with_error_backoff(&client, &name).await
}

/// List and remove objects, managed folders, folders, anywhere caches, and
/// rapid caches so the bucket can be deleted. Per-resource deletes are still
/// parallelized with `join_all` inside this bucket.
async fn empty_bucket_contents(
    client: &StorageControl,
    name: &str,
    project_id: &str,
) -> anyhow::Result<()> {
    use google_cloud_gax::{Result as GaxResult, paginator::ItemPaginator};

    // Configure the bucket to be garbage collected. Some buckets are created by
    // sample code, which does not (and should not) include setting labels to
    // automatically garbage collect the bucket.
    let current = client
        .get_bucket()
        .set_name(name)
        .with_quota_project(project_id)
        .send()
        .await?;

    let needs_disable_requester_pays = current.billing.as_ref().is_some_and(|b| b.requester_pays);
    let needs_test_label = current
        .labels
        .get("integration-test")
        .is_none_or(|v| v != "true");

    if needs_disable_requester_pays || needs_test_label {
        let mut updated = current.clone();
        let mut paths = vec![];

        if needs_disable_requester_pays {
            if let Some(billing) = updated.billing.as_mut() {
                billing.requester_pays = false;
            }
            paths.push("billing.requester_pays");
        }

        if needs_test_label {
            updated
                .labels
                .insert("integration-test".to_string(), "true".to_string());
            paths.push("labels");
        }

        if let Err(e) = client
            .update_bucket()
            .set_bucket(updated)
            .set_update_mask(FieldMask::default().set_paths(paths))
            .with_quota_project(project_id)
            .send()
            .await
        {
            tracing::error!(
                "error configuring bucket {name} for automatic garbage collection: {e:?}"
            );
        }
    }

    let mut objects = client
        .list_objects()
        .set_parent(name)
        .set_versions(true)
        .by_item();
    let mut pending = Vec::new();
    while let Some(item) = objects.next().await {
        let Ok(object) = item else {
            continue;
        };
        pending.push(
            client
                .delete_object()
                .set_bucket(object.bucket)
                .set_object(object.name)
                .set_generation(object.generation)
                .send(),
        );
    }
    if let Err(e) = futures::future::join_all(pending)
        .await
        .into_iter()
        .collect::<GaxResult<Vec<_>>>()
    {
        tracing::error!("Error cleaning up objects in bucket {name}: {e:?}");
    }

    if current
        .hierarchical_namespace
        .as_ref()
        .is_some_and(|h| h.enabled)
    {
        let mut pending = Vec::new();
        let mut folders = client.list_managed_folders().set_parent(name).by_item();
        while let Some(item) = folders.next().await {
            let Ok(folder) = item else {
                continue;
            };
            pending.push(client.delete_managed_folder().set_name(folder.name).send());
        }
        if let Err(e) = futures::future::join_all(pending)
            .await
            .into_iter()
            .collect::<GaxResult<Vec<_>>>()
        {
            tracing::error!("Error cleaning up managed folders in bucket {name}: {e:?}");
        }

        let mut pending = Vec::new();
        let mut folders = client.list_folders().set_parent(name).by_item();
        while let Some(item) = folders.next().await {
            let Ok(folder) = item else {
                continue;
            };
            pending.push(client.delete_folder().set_name(folder.name).send());
        }
        if let Err(e) = futures::future::join_all(pending)
            .await
            .into_iter()
            .collect::<GaxResult<Vec<_>>>()
        {
            tracing::error!("Error cleaning up folders in bucket {name}: {e:?}");
        }
    }

    let mut pending = Vec::new();
    let mut caches = client.list_anywhere_caches().set_parent(name).by_item();
    while let Some(item) = caches.next().await {
        let Ok(cache) = item else {
            continue;
        };
        pending.push(client.disable_anywhere_cache().set_name(cache.name).send());
    }
    if let Err(e) = futures::future::join_all(pending)
        .await
        .into_iter()
        .collect::<GaxResult<Vec<_>>>()
    {
        tracing::error!("Error cleaning up caches in bucket {name}: {e:?}");
    }

    // Rapid caches are not removed immediately after they are disabled. Until
    // they are, deleting the bucket fails with `409 Conflict`. Disable them
    // here (best-effort), and let the stale bucket cleanup delete the bucket
    // later if needed. Rapid caches require HNS-enabled buckets.
    if current
        .hierarchical_namespace
        .as_ref()
        .is_some_and(|h| h.enabled)
    {
        let mut pending = Vec::new();
        let mut caches = client.list_rapid_caches().set_parent(name).by_item();
        while let Some(item) = caches.next().await {
            let Ok(cache) = item else {
                continue;
            };
            if cache.state.eq_ignore_ascii_case("disabled") {
                continue;
            }
            pending.push(client.disable_rapid_cache().set_name(cache.name).send());
        }
        if let Err(e) = futures::future::join_all(pending)
            .await
            .into_iter()
            .collect::<GaxResult<Vec<_>>>()
        {
            tracing::error!("Error cleaning up rapid caches in bucket {name}: {e:?}");
        }
    }

    Ok(())
}

fn enable_info_tracing() -> tracing::subscriber::DefaultGuard {
    use tracing_subscriber::fmt::format::FmtSpan;
    let subscriber = tracing_subscriber::fmt()
        .with_level(true)
        .with_thread_ids(true)
        .with_span_events(FmtSpan::NEW | FmtSpan::CLOSE)
        .with_max_level(tracing::Level::INFO)
        .finish();

    tracing::subscriber::set_default(subscriber)
}

trait RetryPolicyExt2: Sized {
    fn always_idempotent(self) -> AlwaysIdempotent<Self> {
        AlwaysIdempotent { inner: self }
    }
}

impl<T> RetryPolicyExt2 for T where T: RetryPolicy {}

#[derive(Clone, Debug)]
struct AlwaysIdempotent<T> {
    inner: T,
}

use google_cloud_gax::error::Error as GaxError;
use google_cloud_gax::retry_policy::RetryPolicy;
use google_cloud_gax::retry_result::RetryResult;

impl<T> RetryPolicy for AlwaysIdempotent<T>
where
    T: RetryPolicy,
{
    fn on_error(&self, state: &RetryState, error: GaxError) -> RetryResult {
        self.inner
            .on_error(&state.clone().set_idempotent(true), error)
    }
    fn on_throttle(&self, state: &RetryState, error: GaxError) -> ThrottleResult {
        self.inner.on_throttle(state, error)
    }

    fn remaining_time(&self, state: &RetryState) -> Option<Duration> {
        self.inner.remaining_time(state)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_clean_project_id() {
        assert_eq!(clean_project_id("projects/1234567890"), "1234567890");
        assert_eq!(clean_project_id("projects/my-project-id"), "my-project-id");
        assert_eq!(clean_project_id("my-project-id"), "my-project-id");
        assert_eq!(clean_project_id("1234567890"), "1234567890");
    }

    #[tokio::test]
    async fn stale_bucket_cleanup_ignores_errors() {
        // Should not panic
        run_stale_bucket_cleanup(Duration::from_secs(1), async {
            anyhow::bail!("test-only cleanup error")
        })
        .await;
    }

    #[tokio::test]
    async fn stale_bucket_cleanup_stops_at_timeout() {
        // Should not block
        run_stale_bucket_cleanup(
            Duration::from_millis(1),
            std::future::pending::<anyhow::Result<()>>(),
        )
        .await;
    }

    #[test]
    fn test_rapid_candidate_zones() {
        let (region, zones) = rapid_candidate_zones("us-central1-a", "us-central1");
        assert_eq!(region, "us-central1");
        assert_eq!(
            zones,
            vec![
                "us-central1-a",
                "us-central1-b",
                "us-central1-c",
                "us-central1-f"
            ]
        );

        let (region, zones) = rapid_candidate_zones("us-central1-c", "us-central1");
        assert_eq!(region, "us-central1");
        assert_eq!(
            zones,
            vec![
                "us-central1-c",
                "us-central1-a",
                "us-central1-b",
                "us-central1-f"
            ]
        );

        let (region, zones) = rapid_candidate_zones("us-east4-b", "us-central1");
        assert_eq!(region, "us-east4");
        assert_eq!(
            zones,
            vec!["us-east4-b", "us-east4-a", "us-east4-c", "us-east4-f"]
        );
    }

    #[derive(Debug)]
    struct ZonalStockoutStub {
        attempted_zones: std::sync::Mutex<Vec<String>>,
        fail_zones: Vec<String>,
    }

    impl google_cloud_storage::stub::StorageControl for ZonalStockoutStub {
        async fn create_bucket(
            &self,
            req: google_cloud_storage::model::CreateBucketRequest,
            _options: google_cloud_gax::options::RequestOptions,
        ) -> google_cloud_gax::Result<google_cloud_gax::response::Response<Bucket>> {
            use google_cloud_gax::error::rpc::{Code, Status};
            let bucket = req.bucket.expect("bucket must be set");
            let zone = bucket
                .custom_placement_config
                .as_ref()
                .and_then(|c| c.data_locations.first())
                .cloned()
                .unwrap_or_default();
            self.attempted_zones.lock().unwrap().push(zone.clone());

            if self.fail_zones.contains(&zone) {
                return Err(GaxError::service(
                    Status::default()
                        .set_code(Code::Internal)
                        .set_message("A zonal bucket can't currently be created in this zone. Try again later, or try creating the bucket in another zone."),
                ));
            }

            Ok(google_cloud_gax::response::Response::from(
                bucket.set_name(format!("projects/_/buckets/{}", req.bucket_id)),
            ))
        }
    }

    #[tokio::test]
    async fn create_rapid_bucket_falls_back_on_zonal_stockout() -> anyhow::Result<()> {
        let stub = std::sync::Arc::new(ZonalStockoutStub {
            attempted_zones: std::sync::Mutex::new(Vec::new()),
            fail_zones: vec!["us-central1-a".to_string()],
        });
        let client = StorageControl::from_stub::<ZonalStockoutStub>(stub.clone());
        let zones = vec!["us-central1-a".to_string(), "us-central1-b".to_string()];

        let (bucket_id, bucket) =
            create_rapid_bucket_in_zones(&client, "my-project", "us-central1", &zones).await?;

        assert_eq!(bucket.name, format!("projects/_/buckets/{bucket_id}"));
        assert_eq!(
            *stub.attempted_zones.lock().unwrap(),
            vec!["us-central1-a".to_string(), "us-central1-b".to_string()]
        );
        Ok(())
    }

    #[tokio::test]
    async fn create_rapid_bucket_returns_error_when_all_zones_fail() {
        let stub = std::sync::Arc::new(ZonalStockoutStub {
            attempted_zones: std::sync::Mutex::new(Vec::new()),
            fail_zones: vec!["us-central1-a".to_string(), "us-central1-b".to_string()],
        });
        let client = StorageControl::from_stub::<ZonalStockoutStub>(stub.clone());
        let zones = vec!["us-central1-a".to_string(), "us-central1-b".to_string()];

        let err = create_rapid_bucket_in_zones(&client, "my-project", "us-central1", &zones)
            .await
            .unwrap_err();

        assert!(
            format!("{err:?}").contains("A zonal bucket can't currently be created in this zone"),
            "unexpected error: {err:?}"
        );
        assert_eq!(
            *stub.attempted_zones.lock().unwrap(),
            vec!["us-central1-a".to_string(), "us-central1-b".to_string()]
        );
    }
}
