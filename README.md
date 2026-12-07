# neotales-notification-sinks

Multi-sink notification and alerting router for Rust with severity filtering, burst deduplication, retries, and feature-gated transports.

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-notification-sinks)

By [x0craft](https://github.com/x0craft).

[![crates.io](https://img.shields.io/crates/v/neotales-notification-sinks.svg)](https://crates.io/crates/neotales-notification-sinks) [![docs.rs](https://docs.rs/neotales-notification-sinks/badge.svg)](https://docs.rs/neotales-notification-sinks) [![CI](https://github.com/neotales/rs-notification-sinks/actions/workflows/ci.yml/badge.svg)](https://github.com/neotales/rs-notification-sinks/actions/workflows/ci.yml)

## Install

```sh
cargo add neotales-notification-sinks
```

Enable SMTP delivery or compile every built-in sink with:

```sh
cargo add neotales-notification-sinks --features all-sinks
```

Supported sink features:

| Feature | Sink | Delivery protocol |
|---|---|---|
| `webhook` | `WebhookSink` | JSON `POST` with optional HMAC-SHA256 (`X-Signature-256`) and custom headers |
| `slack` | `SlackSink` | Slack Incoming Webhook with Block Kit payload |
| `discord` | `DiscordSink` | Discord Webhook with severity-colored Embeds |
| `teams` | `TeamsSink` | Microsoft Teams Workflows with Adaptive Card 1.4 JSON |
| `gotify` | `GotifySink` | Gotify `POST /message` with `X-Gotify-Key` and priority mapping |
| `ntfy` | `NtfySink` | Self-hosted or `ntfy.sh` `POST /{topic}` with priority, tags, and auth |
| `sms` | `TwilioSmsSink` / `GenericSmsSink` | Twilio REST Messages API and generic HTTP SMS gateway hook |
| `email` | `EmailSink` | SMTP delivery via `lettre` (`STARTTLS`, `SMTPS`, or local relay) |
| *(always)* | `LogSink` / `MemorySink` | Structured `tracing` output and in-memory test collector |

## What you can do 🔔

**Route alerts to multiple sinks with per-sink severity rules.** Attach any mix of sinks to `AlertRouter`, filter events by `Severity`, and dispatch asynchronously on a bounded channel so request handlers never block.

```rust
use std::sync::Arc;
use std::time::Duration;
use neotales_notification_sinks::sinks::gotify::{GotifyConfig, GotifySink};
use neotales_notification_sinks::{AlertEvent, AlertRouter, Severity, SinkRule};

# async fn demo() -> Result<(), Box<dyn std::error::Error>> {
let gotify = GotifySink::new(GotifyConfig::new(
    "https://gotify.example.com",
    "app-token-here",
))?;

let router = Arc::new(
    AlertRouter::new()
        .with_dedupe_window(Duration::from_secs(60))
        .with_rule(SinkRule::new(Arc::new(gotify)).min_severity(Severity::Warn)),
);

let handle = router.spawn_dispatcher(256);

handle.try_notify(
    AlertEvent::new(
        Severity::Critical,
        "security.anomaly",
        "Password spray detected",
        "Multiple failed logins from 203.0.113.0/24",
    )
    .with_source("auth-service")
    .with_field("ip_cidr", "203.0.113.0/24")
    .with_dedupe_key("spray:203.0.113.0/24"),
);
# Ok(())
# }
```

**Deduplicate noisy alert bursts.** Set a deduplication window on `AlertRouter` and attach `.with_dedupe_key(...)` to suppress repeated notifications for the same incident within that window.

**Build declarative sink pipelines from configuration.** Deserialize `AlertsConfig` (including `SinkConfig` and `SinkRuleConfig`) directly from config files to instantiate enabled sinks without hardcoding transports.

**Retry transient delivery failures cleanly.** HTTP-based sinks combine `neotales-retry` with `neotales-resilience-http` circuit-breaking and jittered backoff out of the box.

## Licence

[MIT](LICENSE.md)
