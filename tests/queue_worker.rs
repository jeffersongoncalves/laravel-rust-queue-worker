use std::path::{Path, PathBuf};

use laravel::config::Env;
use laravel::testing::prelude::*;
use laravel_rust_queue_worker::{
    QueueWorkerServiceProvider, RunEnvironmentJob, Runtime, resolve_path,
};
use serde_json::json;

fn root(name: &str) -> PathBuf {
    let root = std::env::temp_dir().join(format!("queue-worker-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(root.join("shop")).unwrap();
    std::fs::write(root.join("shop").join("artisan"), "<?php").unwrap();
    std::fs::create_dir_all(root.join("empty")).unwrap();
    root
}

fn app(root: &Path, https: bool) -> Application {
    let root = root.display().to_string();
    Application::configure()
        .replace_env(Env::from_iter([
            ("QUEUE_WORKER_TOKEN".to_owned(), "secret".to_owned()),
            ("QUEUE_WORKER_ALLOWED_ROOT".to_owned(), root),
            ("QUEUE_WORKER_QUEUE".to_owned(), "hub".to_owned()),
            ("QUEUE_WORKER_REQUIRE_HTTPS".to_owned(), https.to_string()),
            ("CACHE_STORE".to_owned(), "memory".to_owned()),
        ]))
        .with_providers(|providers| {
            providers.add(QueueWorkerServiceProvider);
        })
        .create()
}

#[test]
fn validates_paths() {
    let root = root("paths");
    let shop = root.join("shop").display().to_string();
    let (_, runtime) = resolve_path(Some(&root), &shop, "shop").unwrap();
    assert_eq!(runtime, Runtime::Php);
    assert!(
        resolve_path(None, &shop, "shop")
            .unwrap_err()
            .contains("not set")
    );
    assert!(
        resolve_path(Some(&root), &shop, "other")
            .unwrap_err()
            .contains("slug")
    );
    let empty = root.join("empty").display().to_string();
    assert!(
        resolve_path(Some(&root), &empty, "empty")
            .unwrap_err()
            .contains("No artisan")
    );
    let outside = std::env::temp_dir().display().to_string();
    assert!(
        resolve_path(Some(&root.join("shop")), &outside, "x")
            .unwrap_err()
            .contains("outside")
    );
    assert!(
        resolve_path(Some(&root), "/no/such/dir", "dir")
            .unwrap_err()
            .contains("Unable to resolve")
    );
}

#[tokio::test]
async fn queues_jobs_from_authorized_apps() {
    let root = root("store");
    let app = app(&root, false);
    let queue = app.scope(async || laravel::queue::fake()).await;
    let shop = root.join("shop").display().to_string();
    let body = |payload: serde_json::Value| {
        json!({ "slug": "shop", "path": shop, "queue": "emails", "delay": 5, "payload": payload.to_string() })
            .to_string()
    };

    app.post("/api/jobs")
        .header("x-laravel-queue-token", "wrong")
        .body(body(json!({ "uuid": "a" })))
        .await
        .assert_status(403);
    app.post("/api/jobs")
        .header("x-laravel-queue-token", "secret")
        .body(json!({ "slug": "shop", "path": "/etc", "payload": "{}" }).to_string())
        .await
        .assert_status(422);
    app.post("/api/jobs")
        .header("x-laravel-queue-token", "secret")
        .body(body(json!({ "uuid": "a", "timeout": 0 })))
        .await
        .assert_status(422);

    let response = app
        .post("/api/jobs")
        .header("x-laravel-queue-token", "secret")
        .body(body(
            json!({ "uuid": "job-1", "displayName": "SendInvoice", "maxTries": 3, "timeout": 90 }),
        ))
        .await;
    response.assert_status(202);
    assert_eq!(response.text(), r#"{"id":"job-1"}"#);
    queue.assert_pushed_where::<RunEnvironmentJob>(|job| {
        job.queue() == "hub"
            && job.original_queue == "emails"
            && job.max_tries == 3
            && job.timeout == 90
            && job.display_name == "SendInvoice"
    });
}

#[tokio::test]
async fn requires_https() {
    let root = root("https");
    let app = app(&root, true);
    app.post("/api/jobs")
        .header("x-laravel-queue-token", "secret")
        .body("{}")
        .await
        .assert_status(426);
}

#[cfg(unix)]
#[tokio::test]
async fn runs_a_rust_app_with_the_job_in_its_environment() {
    use std::os::unix::fs::PermissionsExt;

    let root = root("run");
    let app_dir = root.join("billing");
    std::fs::create_dir_all(&app_dir).unwrap();
    let script = app_dir.join("billing");
    std::fs::write(
        &script,
        "#!/bin/sh\necho \"$1 $2 $3|$QUEUE_CONSUMER_QUEUE|$QUEUE_CONSUMER_ATTEMPTS|$QUEUE_CONSUMER_PAYLOAD|$QUEUE_WORKER_TOKEN\" > out.txt\n",
    )
    .unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();

    let app = app(&root, false);
    app.scope(async || {
        laravel::queue::dispatch_sync(RunEnvironmentJob {
            slug: "billing".into(),
            path: app_dir.display().to_string(),
            payload: "{}".into(),
            uuid: "run-1".into(),
            display_name: "x".into(),
            max_tries: 1,
            timeout: 10,
            original_queue: "emails".into(),
        })
        .await
    })
    .await
    .unwrap();
    let out = std::fs::read_to_string(app_dir.join("out.txt")).unwrap();
    assert_eq!(out.trim(), "queue:work hub --max-jobs=1|emails|1|e30=|");
}
