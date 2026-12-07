//! Queue hub for Laravel for Rust.
//!
//! Apps using `laravel-queue-consumer` (PHP) or `laravel-rust-queue-consumer` POST their jobs to
//! `POST /<prefix>/jobs` here (HTTPS, `X-Laravel-Queue-Token`). The hub checks that the app's
//! directory sits under `QUEUE_WORKER_ALLOWED_ROOT` and is named after its slug, then queues a
//! [`RunEnvironmentJob`] on its own queue. When that job runs, it starts the app once for the job
//! (`php artisan queue-consumer:run ...` for a PHP app, `./<slug> queue:work hub --max-jobs=1` for
//! a Rust one), with a clean environment and a timeout, and retries on failure up to the job's
//! tries.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use laravel::config::{Config, Env};
use laravel::container::Registrar;
use laravel::foundation::ServiceProvider;
use laravel::http::{Request, Response, StatusCode};
use laravel::queue::{Attempt, job};
use laravel::time::ToSpan;
use serde::Deserialize;
use serde_json::{Value, json};

/// Seconds the hub job gets on top of the child's timeout.
pub const TIMEOUT_MARGIN: u64 = 60;
/// The longest child timeout a payload may declare (the hub job's own timeout is one hour).
pub const MAX_TIMEOUT: u64 = 3600 - TIMEOUT_MARGIN;
const MAX_BODY: usize = 8 * 1024 * 1024;
const MAX_OUTPUT: usize = 4000;

/// Package config, read from `QUEUE_WORKER_*` env vars.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueWorkerConfig {
    /// `QUEUE_WORKER_TOKEN`: every request must send it as `X-Laravel-Queue-Token`.
    pub token: String,
    /// `QUEUE_WORKER_ALLOWED_ROOT`: app directories must live under it. Unset refuses every path.
    pub allowed_root: Option<PathBuf>,
    /// `QUEUE_WORKER_QUEUE`: the hub queue every job joins, instead of the app's queue name.
    pub queue: Option<String>,
    /// `QUEUE_WORKER_REQUIRE_HTTPS`, default true.
    pub require_https: bool,
    /// `QUEUE_WORKER_ROUTE_PREFIX`, default `api`: the endpoint is `POST /<prefix>/jobs`.
    pub route_prefix: String,
    /// `QUEUE_WORKER_DEDUP_WINDOW_HOURS`, default 24: a job id runs once within this window.
    pub dedup_window_hours: i64,
    /// `QUEUE_WORKER_PHP_BINARY`, default `php`: for PHP apps whose `require.php` isn't mapped.
    pub php_binary: String,
    /// PHP `major.minor` → binary, picked from the app's `composer.json` `require.php`.
    pub php_binaries: BTreeMap<String, String>,
}

impl Default for QueueWorkerConfig {
    fn default() -> Self {
        Self {
            token: String::new(),
            allowed_root: None,
            queue: None,
            require_https: true,
            route_prefix: "api".into(),
            dedup_window_hours: 24,
            php_binary: "php".into(),
            php_binaries: ["8.1", "8.2", "8.3"]
                .map(|v| (v.to_owned(), format!("/usr/bin/php{v}")))
                .into(),
        }
    }
}

fn config() -> QueueWorkerConfig {
    laravel::config::config()
        .section::<QueueWorkerConfig>()
        .clone()
}

/// What kind of app a directory holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Runtime {
    /// An `artisan` file: runs `queue-consumer:run`.
    Php,
    /// An executable named after the slug: runs `queue:work hub --max-jobs=1`.
    Rust,
}

/// Check an app directory: under the allowed root, named `slug`, a PHP or Rust app, and not the
/// hub's own directory. Returns the canonical path and its runtime.
///
/// # Errors
///
/// A message saying which check failed.
pub fn resolve_path(
    allowed_root: Option<&Path>,
    path: &str,
    slug: &str,
) -> Result<(PathBuf, Runtime), String> {
    let Some(root) = allowed_root else {
        return Err("QUEUE_WORKER_ALLOWED_ROOT is not set. Refusing every path.".into());
    };
    let root = root
        .canonicalize()
        .map_err(|_| format!("The allowed root [{}] does not exist.", root.display()))?;
    let real = Path::new(path)
        .canonicalize()
        .map_err(|_| format!("Unable to resolve path [{path}]."))?;
    if !real.starts_with(&root) || real == root {
        return Err(format!("Path [{path}] is outside the allowed root."));
    }
    if real.file_name().and_then(|n| n.to_str()) != Some(slug) {
        return Err(format!("Path [{path}] does not belong to slug [{slug}]."));
    }
    if std::env::current_dir()
        .and_then(|dir| dir.canonicalize())
        .is_ok_and(|hub| hub == real)
    {
        return Err(format!(
            "Path [{path}] is this hub's own directory. Deploy the hub outside the allowed root."
        ));
    }
    let runtime = if real.join("artisan").is_file() {
        Runtime::Php
    } else if rust_binary(&real, slug).is_file() {
        Runtime::Rust
    } else {
        return Err(format!(
            "No artisan file or [{slug}] executable found in [{path}]."
        ));
    };
    Ok((real, runtime))
}

fn rust_binary(dir: &Path, slug: &str) -> PathBuf {
    let binary = dir.join(slug);
    if cfg!(windows) && !binary.is_file() {
        return dir.join(format!("{slug}.exe"));
    }
    binary
}

/// What the hub reads from a payload: PHP payloads carry `uuid`, `displayName`, `maxTries` and
/// `timeout`; Rust payloads carry `id` and `job` (tries and timeouts stay with the app's worker).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobMetadata {
    pub uuid: String,
    pub display_name: String,
    pub max_tries: u32,
    pub timeout: u64,
}

impl JobMetadata {
    /// # Errors
    ///
    /// When the payload isn't a JSON object.
    pub fn from_payload(payload: &str) -> Result<Self, String> {
        let value: Value =
            serde_json::from_str(payload).map_err(|_| "The payload is not valid JSON.")?;
        if !value.is_object() {
            return Err("The payload is not valid JSON.".into());
        }
        let text = |key: &str| match &value[key] {
            Value::String(s) => Some(s.clone()),
            Value::Number(n) => Some(n.to_string()),
            _ => None,
        };
        Ok(Self {
            uuid: text("uuid").or_else(|| text("id")).unwrap_or_default(),
            display_name: text("displayName")
                .or_else(|| text("display_name"))
                .or_else(|| text("job"))
                .unwrap_or_else(|| "unknown".into()),
            max_tries: value["maxTries"]
                .as_u64()
                .map_or(1, |n| u32::try_from(n).unwrap_or(u32::MAX)),
            timeout: match &value["timeout"] {
                Value::Null => 60,
                other => other.as_u64().unwrap_or(0),
            },
        })
    }
}

/// Runs one app's job in that app.
#[derive(laravel::queue::Queueable)]
pub struct RunEnvironmentJob {
    pub slug: String,
    pub path: String,
    pub payload: String,
    pub uuid: String,
    pub display_name: String,
    pub max_tries: u32,
    pub timeout: u64,
    /// The app's own queue name, which a released job goes back to.
    pub original_queue: String,
}

// ponytail: tries are per payload, so the worker's limit is high and `handle` fails the job for
// good once the payload's own `max_tries` is used up.
#[job(name = "queue-worker.run-environment", tries = 255, timeout = 1.hours())]
impl RunEnvironmentJob {
    async fn handle(self, attempt: &Attempt) -> laravel::Result<()> {
        let last = attempt.number() >= self.max_tries;
        if attempt.number() <= 1 && !self.mark_as_seen().await? {
            return Ok(());
        }
        if !Path::new(&self.path).is_dir() {
            attempt.delete();
            return Ok(());
        }
        if let Err(error) = self.run(last, attempt.number()).await {
            if last {
                attempt.fail(error);
                return Ok(());
            }
            return Err(error);
        }
        Ok(())
    }
}

impl RunEnvironmentJob {
    async fn mark_as_seen(&self) -> laravel::Result<bool> {
        if self.uuid.is_empty() {
            return Ok(true);
        }
        let hours = config().dedup_window_hours;
        laravel::cache::add(
            &format!("queue-worker:seen:{}", self.uuid),
            true,
            hours.hours(),
        )
        .await
    }

    /// The program and arguments that run the job in its app.
    fn command(
        &self,
        runtime: Runtime,
        last_attempt: bool,
        attempt: u32,
    ) -> (PathBuf, Vec<String>, Vec<(String, String)>) {
        let dir = Path::new(&self.path);
        match runtime {
            Runtime::Php => {
                let mut args = vec![
                    "artisan".to_owned(),
                    "queue-consumer:run".to_owned(),
                    format!("--payload={}", STANDARD.encode(&self.payload)),
                    format!("--queue={}", self.original_queue),
                ];
                if last_attempt {
                    args.push("--last-attempt".into());
                }
                (PathBuf::from(php_binary(&config(), dir)), args, Vec::new())
            }
            Runtime::Rust => (
                rust_binary(dir, &self.slug),
                ["queue:work", "hub", "--max-jobs=1"]
                    .map(str::to_owned)
                    .to_vec(),
                vec![
                    (
                        "QUEUE_CONSUMER_PAYLOAD".into(),
                        STANDARD.encode(&self.payload),
                    ),
                    ("QUEUE_CONSUMER_QUEUE".into(), self.original_queue.clone()),
                    ("QUEUE_CONSUMER_ATTEMPTS".into(), attempt.to_string()),
                ],
            ),
        }
    }

    async fn run(&self, last_attempt: bool, attempt: u32) -> laravel::Result<()> {
        let dir = Path::new(&self.path);
        let runtime = if dir.join("artisan").is_file() {
            Runtime::Php
        } else {
            Runtime::Rust
        };
        let (program, args, env) = self.command(runtime, last_attempt, attempt);
        let mut command = tokio::process::Command::new(&program);
        command
            .args(&args)
            .current_dir(dir)
            // The app reads its own .env; none of the hub's variables leak into it.
            .env_clear()
            .envs(inherited_env())
            .envs(env)
            .stdin(Stdio::null())
            .kill_on_drop(true);
        let output =
            tokio::time::timeout(Duration::from_secs(self.timeout.max(1)), command.output())
                .await
                .map_err(|_| {
                    laravel::Error::msg(format!(
                        "Child process for environment [{}] timed out after {} seconds",
                        self.slug, self.timeout
                    ))
                })?
                .map_err(|e| {
                    laravel::Error::msg(format!(
                        "Unable to start [{}] for environment [{}]: {e}",
                        program.display(),
                        self.slug
                    ))
                })?;
        if output.status.success() {
            return Ok(());
        }
        let details = format!(
            "{}\n{}",
            String::from_utf8_lossy(&output.stderr),
            String::from_utf8_lossy(&output.stdout)
        );
        Err(laravel::Error::msg(format!(
            "Child process for environment [{}] exited with code [{}]: {}",
            self.slug,
            output.status.code().unwrap_or(-1),
            truncate(details.trim())
        )))
    }
}

/// `PATH` (and on Windows what processes need to start) is all a child inherits.
fn inherited_env() -> Vec<(String, String)> {
    ["PATH", "SystemRoot", "TEMP", "TMP", "HOME"]
        .into_iter()
        .filter_map(|key| Some((key.to_owned(), std::env::var(key).ok()?)))
        .collect()
}

fn php_binary(config: &QueueWorkerConfig, dir: &Path) -> String {
    // ponytail: first `major.minor` in require.php, like the PHP hub; unmapped → php_binary.
    std::fs::read_to_string(dir.join("composer.json"))
        .ok()
        .and_then(|text| serde_json::from_str::<Value>(&text).ok())
        .and_then(|composer| {
            let constraint = composer["require"]["php"].as_str()?.to_owned();
            let version = constraint
                .split(|c: char| !c.is_ascii_digit() && c != '.')
                .find_map(|part| {
                    let mut pieces = part.split('.');
                    let (major, minor) = (pieces.next()?, pieces.next()?);
                    (!major.is_empty() && !minor.is_empty()).then(|| format!("{major}.{minor}"))
                })?;
            config.php_binaries.get(&version).cloned()
        })
        .unwrap_or_else(|| config.php_binary.clone())
}

fn truncate(output: &str) -> String {
    let chars: Vec<char> = output.chars().collect();
    if chars.len() <= MAX_OUTPUT {
        return output.to_owned();
    }
    let marker = "\n[... truncated ...]\n";
    let half = (MAX_OUTPUT - marker.len()) / 2;
    format!(
        "{}{marker}{}",
        chars[..half].iter().collect::<String>(),
        chars[chars.len() - half..].iter().collect::<String>()
    )
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

#[derive(Debug, Deserialize)]
struct JobRequest {
    slug: Option<String>,
    path: Option<String>,
    queue: Option<String>,
    delay: Option<i64>,
    payload: Option<String>,
}

fn json_response(status: StatusCode, body: &Value) -> Response {
    let mut response =
        Response::new(body.to_string()).with_headers([("content-type", "application/json")]);
    *response.status_mut() = status;
    response
}

fn invalid(field: &str, message: impl Into<String>) -> Response {
    let message = message.into();
    json_response(
        StatusCode::UNPROCESSABLE_ENTITY,
        &json!({ "message": message, "errors": { field: [message] } }),
    )
}

/// `POST /<prefix>/jobs`: `426` over plain HTTP (unless `QUEUE_WORKER_REQUIRE_HTTPS=false`),
/// `403` for a wrong token, `422` for a bad body, path or payload, `202 {"id": uuid}` once the
/// job is queued.
///
/// # Errors
///
/// `500` when `QUEUE_WORKER_TOKEN` isn't set; otherwise when the body can't be read or the job
/// can't be queued.
pub async fn store(request: Request) -> laravel::Result<Response> {
    let config = config();
    if config.require_https && !request.is_secure() {
        return Err(laravel::abort_with(
            426,
            "This endpoint requires HTTPS. Set QUEUE_WORKER_REQUIRE_HTTPS=false only when the transport is already private.",
        ));
    }
    if config.token.is_empty() {
        return Err(laravel::abort_with(
            500,
            "QUEUE_WORKER_TOKEN is not set. Refusing every request.",
        ));
    }
    let provided = request.header("x-laravel-queue-token").unwrap_or_default();
    if !constant_time_eq(config.token.as_bytes(), provided.as_bytes()) {
        return Err(laravel::abort_with(
            403,
            "Invalid or missing X-Laravel-Queue-Token header.",
        ));
    }

    let body = laravel::axum::body::to_bytes(request.into_http().into_body(), MAX_BODY)
        .await
        .map_err(|e| laravel::Error::msg(e.to_string()))?;
    let Ok(data) = serde_json::from_slice::<JobRequest>(&body) else {
        return Ok(invalid(
            "payload",
            "The request body must be a JSON object.",
        ));
    };
    let required = |value: Option<String>, field: &str| {
        value
            .filter(|v| !v.is_empty())
            .ok_or_else(|| invalid(field, format!("The {field} field is required.")))
    };
    let slug = match required(data.slug, "slug") {
        Ok(v) => v,
        Err(response) => return Ok(response),
    };
    let path = match required(data.path, "path") {
        Ok(v) => v,
        Err(response) => return Ok(response),
    };
    let payload = match required(data.payload, "payload") {
        Ok(v) => v,
        Err(response) => return Ok(response),
    };
    let delay = data.delay.unwrap_or(0);
    if delay < 0 {
        return Ok(invalid("delay", "The delay field must be at least 0."));
    }
    if let Err(message) = resolve_path(config.allowed_root.as_deref(), &path, &slug) {
        return Ok(invalid("path", message));
    }
    let metadata = match JobMetadata::from_payload(&payload) {
        Ok(metadata) => metadata,
        Err(message) => return Ok(invalid("payload", message)),
    };
    if metadata.timeout < 1 || metadata.timeout > MAX_TIMEOUT {
        return Ok(invalid(
            "payload",
            format!("The payload timeout must be between 1 and {MAX_TIMEOUT} seconds."),
        ));
    }

    let original_queue = data
        .queue
        .filter(|q| !q.is_empty())
        .unwrap_or_else(|| "default".into());
    let queue = config
        .queue
        .clone()
        .unwrap_or_else(|| original_queue.clone());
    let uuid = metadata.uuid.clone();
    laravel::queue::dispatch(RunEnvironmentJob {
        slug,
        path,
        payload,
        uuid: metadata.uuid,
        display_name: metadata.display_name,
        max_tries: metadata.max_tries.max(1),
        timeout: metadata.timeout,
        original_queue,
    })
    .on_queue(queue)
    .delay(delay.seconds())
    .await?;
    Ok(json_response(StatusCode::ACCEPTED, &json!({ "id": uuid })))
}

/// Reads `QUEUE_WORKER_*` and registers `POST /<prefix>/jobs` (no middleware group).
pub struct QueueWorkerServiceProvider;

impl ServiceProvider for QueueWorkerServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        let defaults = QueueWorkerConfig::default();
        let text = |name: &str| env.get::<String>(name).filter(|v| !v.is_empty());
        config.set(QueueWorkerConfig {
            token: text("QUEUE_WORKER_TOKEN").unwrap_or_default(),
            allowed_root: text("QUEUE_WORKER_ALLOWED_ROOT").map(PathBuf::from),
            queue: text("QUEUE_WORKER_QUEUE"),
            require_https: env
                .get("QUEUE_WORKER_REQUIRE_HTTPS")
                .unwrap_or(defaults.require_https),
            route_prefix: text("QUEUE_WORKER_ROUTE_PREFIX")
                .unwrap_or(defaults.route_prefix.clone()),
            dedup_window_hours: env
                .get("QUEUE_WORKER_DEDUP_WINDOW_HOURS")
                .unwrap_or(defaults.dedup_window_hours),
            php_binary: text("QUEUE_WORKER_PHP_BINARY").unwrap_or(defaults.php_binary.clone()),
            ..defaults
        });
    }

    fn register(&self, app: &mut Registrar) {
        let prefix = app
            .config()
            .section::<QueueWorkerConfig>()
            .route_prefix
            .trim_matches('/')
            .to_owned();
        let path = if prefix.is_empty() {
            "/jobs".to_owned()
        } else {
            format!("/{prefix}/jobs")
        };
        app.routing().routes(move |route| {
            route.post(&path, store);
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_php_and_rust_payloads() {
        let php = JobMetadata::from_payload(
            r#"{"uuid":"u1","displayName":"App\\Jobs\\Send","maxTries":3,"timeout":120}"#,
        )
        .unwrap();
        assert_eq!(
            (
                php.uuid.as_str(),
                php.display_name.as_str(),
                php.max_tries,
                php.timeout
            ),
            ("u1", "App\\Jobs\\Send", 3, 120)
        );
        let rust = JobMetadata::from_payload(r#"{"id":"r1","job":"invoices.send","timeout":null}"#)
            .unwrap();
        assert_eq!(
            (
                rust.uuid.as_str(),
                rust.display_name.as_str(),
                rust.max_tries,
                rust.timeout
            ),
            ("r1", "invoices.send", 1, 60)
        );
        assert!(JobMetadata::from_payload("nope").is_err());
        assert!(JobMetadata::from_payload("[1]").is_err());
    }

    #[test]
    fn helpers() {
        assert!(
            constant_time_eq(b"abc", b"abc")
                && !constant_time_eq(b"abc", b"abd")
                && !constant_time_eq(b"a", b"ab")
        );
        let long = "x".repeat(5000);
        assert!(truncate(&long).contains("[... truncated ...]"));
        assert!(truncate(&long).chars().count() <= MAX_OUTPUT);
    }
}
