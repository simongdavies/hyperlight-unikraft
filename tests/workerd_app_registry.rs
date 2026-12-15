// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Hyperlight Authors.

//! Real hypervisor tests for multi-app routing (boundary 3): missing
//! fixture/hypervisor is a failure, not a skip (see `tests/workerd_sandbox.rs`).

use hyperlight_unikraft::workerd::{
    AppConfig, AppPoolConfig, AppRegistry, AppRegistryError, AppRoute, ConnectionAffinity,
    DisposablePoolConfig, FetchBroker, HostConfig, PROTOCOL_VERSION, PrewarmedPoolConfig,
    RequestEnvelope, ResidentPoolConfigJson, StoragePolicy, TimerLimits, WorkerBundle,
    WorkerCapabilityPolicy, WorkerCapabilityPolicyConfig, WorkerVersionId, WorkerVersionSandbox,
};
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::time::Duration;

fn artifacts() -> (PathBuf, PathBuf) {
    let dir =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("build-elfloader/workerd-executor-fixture");
    let rootfs = dir.join("rootfs.cpio");
    let executor = dir.join("executor");
    assert!(
        rootfs.is_file() && executor.is_file(),
        "run just guests first"
    );
    (rootfs, executor)
}

fn bundles_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("examples/workerd-bundles")
}

/// Writes a minimal single-script bundle to `dir` as JSON, matching the
/// on-disk shape `HostConfig`'s `bundle_path` expects (`WorkerBundle::from_path`).
/// The lightweight fixture executor used by these tests does not run real
/// JS (see `tests/workerd_resident.rs`): only the bundle/version identity and
/// routing are exercised here, not worker script semantics.
fn write_script_bundle(dir: &Path, file_name: &str, version: &str) -> PathBuf {
    let bundle = WorkerBundle::single_script(
        WorkerVersionId::new(version).unwrap(),
        "2025-01-01",
        "worker.js",
        "export default {}",
    )
    .unwrap();
    let path = dir.join(file_name);
    std::fs::write(&path, serde_json::to_vec(&bundle).unwrap()).unwrap();
    path
}

fn request(id: &str, url: &str) -> RequestEnvelope {
    RequestEnvelope {
        protocol_version: PROTOCOL_VERSION,
        request_id: id.into(),
        method: "GET".into(),
        url: url.into(),
        headers: vec![],
        body_base64: String::new(),
    }
}

fn disposable_app(app_id: &str, hostname: &str, bundle_path: PathBuf) -> AppConfig {
    AppConfig {
        route: AppRoute {
            app_id: app_id.into(),
            hostnames: vec![hostname.into()],
            path_prefix: None,
        },
        bundle_path,
        scratch_memory_mb: 64,
        execute_timeout_secs: 10,
        capability_policy: WorkerCapabilityPolicyConfig::default(),
        pool: AppPoolConfig::Disposable(DisposablePoolConfig {
            max_concurrent_sandboxes: 2,
            queue_capacity: 2,
        }),
        connection_affinity: ConnectionAffinity::None,
        snapshot_dir: None,
        instance_home: None,
        streaming: false,
    }
}

#[test]
fn prewarmed_pool_config_has_one_canonical_wire_shape() {
    let pool: AppPoolConfig = serde_json::from_value(serde_json::json!({
        "kind": "prewarmed",
        "max_concurrent_sandboxes": 2,
        "queue_capacity": 8,
        "prewarmed_sandboxes": 3,
        "max_concurrent_restores": 1,
        "warm_floor": 1,
        "ready_low_watermark": 1,
        "ready_high_watermark": 3,
        "max_replenish_batch": 1
    }))
    .unwrap();
    assert_eq!(
        pool,
        AppPoolConfig::Prewarmed(PrewarmedPoolConfig {
            max_concurrent_sandboxes: 2,
            queue_capacity: 8,
            prewarmed_sandboxes: 3,
            max_concurrent_restores: 1,
            warm_floor: 1,
            ready_low_watermark: 1,
            ready_high_watermark: 3,
            max_replenish_batch: 1,
        })
    );
}

#[test]
#[cfg(unix)]
fn expiry_capability_and_policy_identity_do_not_read_credential_publications() {
    use hyperlight_unikraft::workerd::{
        CredentialSource, EXPIRING_CREDENTIAL_CAPABILITY, FetchCredential,
    };
    let directory = tempfile::tempdir().unwrap();
    let bundle = write_script_bundle(directory.path(), "expiry.json", "expiry-v1");
    let mut app = disposable_app("expiry", "expiry.example.test", bundle);
    let value_file = directory.path().join("not-published");
    app.capability_policy.fetch.credential = Some(FetchCredential {
        reference: "provider".into(),
        value_file: value_file.clone(),
        header: "authorization".into(),
        scheme: "https".into(),
        host: "api.example.test".into(),
        port: 443,
        source: Some(CredentialSource::ExpiringHeaderV1 {
            safety_margin_ms: 30_000,
        }),
    });
    let before = app
        .capability_policy
        .sha256_for("expiry", "expiry-v1")
        .unwrap();
    std::fs::write(&value_file, b"deliberately invalid credential envelope").unwrap();
    assert_eq!(
        before,
        app.capability_policy
            .sha256_for("expiry", "expiry-v1")
            .unwrap()
    );
    let (rootfs_path, executor_path) = artifacts();
    let registry = AppRegistry::from_host_config(HostConfig {
        rootfs_path,
        executor_path,
        apps: vec![app],
    })
    .unwrap();
    assert!(
        registry
            .app("expiry")
            .unwrap()
            .identity()
            .capabilities
            .iter()
            .any(|capability| capability == EXPIRING_CREDENTIAL_CAPABILITY)
    );
}

#[test]
fn standard_sql_api_is_not_ready_when_actual_guest_lacks_its_capability() {
    let directory = tempfile::tempdir().unwrap();
    let bundle = write_script_bundle(directory.path(), "api.json", "sql-api-v1");
    let mut app = disposable_app("sql-api", "sql.example.test", bundle);
    app.capability_policy.bindings = vec![hyperlight_unikraft::workerd::LogicalBindingConfig::D1 {
        name: "DB".into(),
        api: Some(hyperlight_unikraft::workerd::WorkerBindingApi::D1),
        backing_path: directory.path().join("store.sqlite"),
        read_only: false,
        limits: Default::default(),
    }];
    let (rootfs_path, executor_path) = artifacts();
    match AppRegistry::from_host_config(HostConfig {
        rootfs_path,
        executor_path,
        apps: vec![app],
    }) {
        Err(AppRegistryError::WorkerInit { source, .. }) => {
            assert!(
                matches!(source, hyperlight_unikraft::workerd::Error::Protocol(message)
                if message == "guest capability negotiation failed")
            );
        }
        Err(error) => panic!("unexpected admission failure: {error}"),
        Ok(_) => panic!("guest without the native SQL API was admitted as ready"),
    }
}

/// Same shape as [`disposable_app`], but configured to restore the worker
/// from a prebuilt `snapshot_dir` instead of booting `bundle_path` fresh
/// (see `WorkerVersionSandbox::initialize_from_snapshot_dir`).
fn disposable_app_from_snapshot(
    app_id: &str,
    hostname: &str,
    bundle_path: PathBuf,
    snapshot_dir: PathBuf,
) -> AppConfig {
    AppConfig {
        snapshot_dir: Some(snapshot_dir),
        ..disposable_app(app_id, hostname, bundle_path)
    }
}

fn resident_app(app_id: &str, hostname: &str, bundle_path: PathBuf) -> AppConfig {
    AppConfig {
        route: AppRoute {
            app_id: app_id.into(),
            hostnames: vec![hostname.into()],
            path_prefix: None,
        },
        bundle_path,
        scratch_memory_mb: 64,
        execute_timeout_secs: 10,
        capability_policy: WorkerCapabilityPolicyConfig::default(),
        pool: AppPoolConfig::Resident(ResidentPoolConfigJson {
            capacity: 1,
            queue_capacity: 2,
            max_requests_per_vm: None,
            max_lifetime_secs: None,
        }),
        connection_affinity: ConnectionAffinity::None,
        snapshot_dir: None,
        instance_home: None,
        streaming: false,
    }
}

fn submit_and_wait(
    registry: &AppRegistry,
    host: &str,
    path: &str,
    request_id: &str,
) -> hyperlight_unikraft::workerd::Result<hyperlight_unikraft::workerd::ResponseEnvelope> {
    let handle = registry
        .route(Some(host), path)
        .unwrap_or_else(|| panic!("no route for host {host} path {path}"));
    let (tx, rx) = mpsc::channel();
    handle
        .try_submit(
            request(request_id, &format!("https://{host}{path}")),
            Duration::from_secs(10),
            move |execution| {
                let _ = tx.send(execution.result);
            },
        )
        .unwrap();
    rx.recv().unwrap()
}

#[test]
fn routes_mixed_resident_and_disposable_apps_in_isolation() {
    #[cfg(windows)]
    hyperlight_unikraft::configure_surrogates(4);
    let (rootfs, executor) = artifacts();
    let tmp = tempfile::tempdir().unwrap();
    let hello_bundle = write_script_bundle(tmp.path(), "hello.json", "hello-app-v1");
    let streams_bundle = write_script_bundle(tmp.path(), "streams.json", "streams-app-v1");

    let config = HostConfig {
        rootfs_path: rootfs,
        executor_path: executor,
        apps: vec![
            disposable_app("hello", "hello.test", hello_bundle),
            resident_app("streams", "streams.test", streams_bundle),
        ],
    };

    let registry = AppRegistry::from_host_config(config).unwrap();
    assert_eq!(registry.len(), 2);
    assert!(registry.route(Some("unknown.test"), "/").is_none());
    for app in ["hello", "streams"] {
        let capabilities = &registry.app(app).unwrap().identity().capabilities;
        assert!(
            capabilities
                .iter()
                .any(|capability| capability == "tracked-work-drain")
        );
        assert!(
            !capabilities
                .iter()
                .any(|capability| capability == "secure-entropy-v1")
        );
    }

    let hello = submit_and_wait(&registry, "hello.test", "/", "hello-1").unwrap();
    assert_eq!(hello.status, 200);

    let streams = submit_and_wait(&registry, "streams.test", "/sync", "streams-1").unwrap();
    assert_eq!(streams.status, 200);

    // Hitting the same resident app twice reuses its one resident VM.
    let streams_again = submit_and_wait(&registry, "streams.test", "/async", "streams-2").unwrap();
    assert_eq!(streams_again.status, 200);

    // A `Host` header with a port suffix still matches.
    let hello_with_port = submit_and_wait(&registry, "hello.test:8080", "/", "hello-2").unwrap();
    assert_eq!(hello_with_port.status, 200);
}

#[test]
fn ambiguous_routes_are_rejected_before_any_app_starts() {
    let (rootfs, executor) = artifacts();
    let bundles = bundles_dir();
    let config = HostConfig {
        rootfs_path: rootfs,
        executor_path: executor,
        apps: vec![
            disposable_app("a", "shared.test", bundles.join("helloworld_esm.json")),
            disposable_app("b", "shared.test", bundles.join("web-streams.json")),
        ],
    };
    match AppRegistry::from_host_config(config) {
        Ok(_) => panic!("expected ambiguous route rejection"),
        Err(error) => assert!(matches!(error, AppRegistryError::AmbiguousRoute { .. })),
    }
}

#[test]
fn duplicate_app_ids_are_rejected_before_any_app_starts() {
    let (rootfs, executor) = artifacts();
    let bundles = bundles_dir();
    let config = HostConfig {
        rootfs_path: rootfs,
        executor_path: executor,
        apps: vec![
            disposable_app("same", "a.test", bundles.join("helloworld_esm.json")),
            disposable_app("same", "b.test", bundles.join("web-streams.json")),
        ],
    };
    match AppRegistry::from_host_config(config) {
        Ok(_) => panic!("expected duplicate app id rejection"),
        Err(error) => {
            assert!(matches!(error, AppRegistryError::DuplicateAppId(id) if id == "same"))
        }
    }
}

#[test]
fn host_config_round_trips_through_json() {
    let (rootfs, executor) = artifacts();
    let bundles = bundles_dir();
    let config = HostConfig {
        rootfs_path: rootfs,
        executor_path: executor,
        apps: vec![disposable_app(
            "hello",
            "hello.test",
            bundles.join("helloworld_esm.json"),
        )],
    };
    let json = serde_json::to_vec(&config).unwrap();
    let path = std::env::temp_dir().join(format!("host-config-{}.json", std::process::id()));
    std::fs::write(&path, &json).unwrap();
    let loaded = HostConfig::from_path(&path).unwrap();
    std::fs::remove_file(&path).ok();
    assert_eq!(loaded.apps.len(), 1);
    assert_eq!(loaded.apps[0].route.app_id, "hello");
}

/// `AppConfig.capability_policy` is always `WorkerCapabilityPolicyConfig {}`
/// today (see `.build()` above), which always builds the same deny-all
/// `WorkerCapabilityPolicy` this helper uses, so a snapshot saved here binds
/// to exactly the policy `AppRegistry::from_host_config` will build.
fn denied_policy() -> WorkerCapabilityPolicy {
    WorkerCapabilityPolicy::new(
        FetchBroker::denied(),
        TimerLimits::default(),
        StoragePolicy::denied(),
    )
}

#[test]
fn disposable_app_restores_from_snapshot_dir_instead_of_booting_fresh() {
    #[cfg(windows)]
    hyperlight_unikraft::configure_surrogates(4);
    let (rootfs, executor) = artifacts();
    let tmp = tempfile::tempdir().unwrap();
    let bundle_path = write_script_bundle(tmp.path(), "snapshot-app.json", "snapshot-app-v1");

    let bundle = WorkerBundle::from_path(&bundle_path).unwrap();
    let prebuilt = WorkerVersionSandbox::initialize_with_policy(
        bundle,
        &rootfs,
        &executor,
        64,
        Duration::from_secs(10),
        denied_policy(),
    )
    .unwrap();
    let snapshot_dir = tmp.path().join("snapshot-app.snapshot");
    prebuilt.snapshot().save(&snapshot_dir).unwrap();
    drop(prebuilt);

    let config = HostConfig {
        rootfs_path: rootfs,
        executor_path: executor,
        apps: vec![disposable_app_from_snapshot(
            "snapshot-app",
            "snapshot.test",
            bundle_path,
            snapshot_dir,
        )],
    };
    let registry = AppRegistry::from_host_config(config).unwrap();
    let response = submit_and_wait(&registry, "snapshot.test", "/", "snapshot-1").unwrap();
    assert_eq!(response.status, 200);
}

#[test]
fn snapshot_dir_mismatched_with_bundle_path_is_rejected_before_serving() {
    #[cfg(windows)]
    hyperlight_unikraft::configure_surrogates(4);
    let (rootfs, executor) = artifacts();
    let tmp = tempfile::tempdir().unwrap();
    let saved_bundle_path = write_script_bundle(tmp.path(), "saved.json", "saved-app-v1");
    let other_bundle_path = write_script_bundle(tmp.path(), "other.json", "other-app-v1");

    let saved_bundle = WorkerBundle::from_path(&saved_bundle_path).unwrap();
    let prebuilt = WorkerVersionSandbox::initialize_with_policy(
        saved_bundle,
        &rootfs,
        &executor,
        64,
        Duration::from_secs(10),
        denied_policy(),
    )
    .unwrap();
    let snapshot_dir = tmp.path().join("saved.snapshot");
    prebuilt.snapshot().save(&snapshot_dir).unwrap();
    drop(prebuilt);

    // `other_bundle_path` has a different worker version/source than the
    // bundle the snapshot at `snapshot_dir` was built from: this must fail
    // closed (reject the whole registry) rather than silently restoring the
    // wrong code under the "other-app" route.
    let config = HostConfig {
        rootfs_path: rootfs,
        executor_path: executor,
        apps: vec![disposable_app_from_snapshot(
            "other-app",
            "other.test",
            other_bundle_path,
            snapshot_dir,
        )],
    };
    match AppRegistry::from_host_config(config) {
        Ok(_) => panic!("expected snapshot/bundle mismatch rejection"),
        Err(AppRegistryError::WorkerInit { app_id, .. }) => assert_eq!(app_id, "other-app"),
        Err(other) => panic!("unexpected error: {other}"),
    }
}
