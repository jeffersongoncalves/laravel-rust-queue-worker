![Laravel Rust Queue Worker](banners/laravel-rust-queue-worker.png)

# Laravel Rust Queue Worker

[![Release](https://img.shields.io/github/v/release/jeffersongoncalves/laravel-rust-queue-worker?style=flat-square)](https://github.com/jeffersongoncalves/laravel-rust-queue-worker/releases)
[![Tests](https://img.shields.io/github/actions/workflow/status/jeffersongoncalves/laravel-rust-queue-worker/tests.yml?branch=main&label=tests&style=flat-square)](https://github.com/jeffersongoncalves/laravel-rust-queue-worker/actions/workflows/tests.yml)
[![License](https://img.shields.io/github/license/jeffersongoncalves/laravel-rust-queue-worker?style=flat-square)](LICENSE.md)

A queue hub for [Laravel for Rust](https://laravel.com/rust). Apps on the same machine that use [laravel-queue-consumer](https://github.com/jeffersongoncalves/laravel-queue-consumer) (PHP) or [laravel-rust-queue-consumer](https://github.com/jeffersongoncalves/laravel-rust-queue-consumer) send their jobs here over HTTP, and the hub's own workers run each job in its app, so many review environments share one set of workers.

- **Endpoint:** `POST /api/jobs` with `{slug, path, queue, delay, payload}`. Requires HTTPS and the `X-Laravel-Queue-Token` header (constant-time check); answers `202 {"id": ..}`.
- **Path checks:** the app's directory must sit under `QUEUE_WORKER_ALLOWED_ROOT`, be named after its slug, hold an `artisan` file (PHP) or an executable named after the slug (Rust), and not be the hub itself.
- **Run:** a `RunEnvironmentJob` on the hub queue starts the app once for the job, in its directory, with a clean environment (only `PATH` is inherited, so the app reads its own `.env`) and the payload's timeout:
  - PHP: `php artisan queue-consumer:run --payload=<base64> --queue=<queue> [--last-attempt]`, with the PHP binary picked from `composer.json` `require.php`.
  - Rust: `./<slug> queue:work hub --max-jobs=1` with `QUEUE_CONSUMER_PAYLOAD`, `QUEUE_CONSUMER_QUEUE` and `QUEUE_CONSUMER_ATTEMPTS`.
- **Retries and dedup:** a failed run (non-zero exit, with stderr/stdout in the error) is retried up to the payload's `maxTries`; a job id runs once within the dedup window; a job whose app directory is gone is dropped.

Rust port of [jeffersongoncalves/laravel-queue-worker](https://github.com/jeffersongoncalves/laravel-queue-worker), which ran PHP apps only. Not ported: the `failed_jobs` slug/display-name columns, and the check against the connection's `retry_after` (Laravel for Rust workers renew their reservations, so a long job isn't handed to a second worker).

> Laravel for Rust is in beta (0.x). This crate follows it and may break with it until 1.0.

## Installation

```toml
[dependencies]
laravel-rust-queue-worker = { git = "https://github.com/jeffersongoncalves/laravel-rust-queue-worker" }
```

```rust
providers.add(laravel_rust_queue_worker::QueueWorkerServiceProvider);
```

Run the hub's workers as usual (`queue:work`) on a queue backend such as the database or Redis.

| Env | Default | |
|---|---|---|
| `QUEUE_WORKER_TOKEN` | unset | Required: requests get `500` without it |
| `QUEUE_WORKER_ALLOWED_ROOT` | unset | Required: every path is refused without it |
| `QUEUE_WORKER_QUEUE` | the app's queue | Hub queue for every job |
| `QUEUE_WORKER_REQUIRE_HTTPS` | `true` | Turn off only on loopback or a private network |
| `QUEUE_WORKER_ROUTE_PREFIX` | `api` | Endpoint at `/<prefix>/jobs` |
| `QUEUE_WORKER_DEDUP_WINDOW_HOURS` | `24` | |
| `QUEUE_WORKER_PHP_BINARY` | `php` | For PHP apps whose PHP version isn't in `QueueWorkerConfig::php_binaries` (8.1–8.3 → `/usr/bin/phpX.Y`) |

## Errors

The endpoint answers `426` over plain HTTP, `403` for a wrong token and `422` (Laravel-style `errors`) for a missing field, a negative delay, a refused path, a payload that isn't JSON or a timeout outside 1–3540 seconds. A job run fails with the child's exit code and output, or with a timeout.

## Testing

```bash
cargo test
```

## License

The MIT License (MIT). See [LICENSE](LICENSE.md).
