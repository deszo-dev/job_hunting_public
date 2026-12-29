use super::*;
use std::sync::{Arc, Mutex};
use tokio::sync::Barrier;
use tracing::{Instrument, instrument::WithSubscriber};

struct Capture(Arc<Mutex<Vec<u8>>>);

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Capture {
    type Writer = tracing_subscriber::fmt::writer::MutexGuardWriter<'a, Vec<u8>>;
    fn make_writer(&'a self) -> Self::Writer {
        self.0.as_ref().make_writer()
    }
}

type TestResult = Result<(), Box<dyn std::error::Error + Send + Sync>>;

#[test]
fn invalid_config() {
    assert!(init("operations", "bad-level", Format::Json).is_err());
    assert!(init("bad\nservice", "info", Format::Console).is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn isolated_operations() -> TestResult {
    let buffer = Arc::new(Mutex::new(Vec::new()));
    let subscriber = tracing_subscriber::registry().with(Output {
        service: "operations".into(),
        format: Format::Json,
        writer: Capture(buffer.clone()),
    });
    let _guard = tracing::subscriber::set_default(subscriber);
    let barrier = Arc::new(Barrier::new(2));
    let mut tasks = Vec::new();
    for id in ["first", "second"] {
        let ready = barrier.clone();
        let span = tracing::info_span!(
            "operation",
            operation_id = id,
            message_id = id,
            source_id = id,
            request_id = id,
            duration_ms = tracing::field::Empty
        );
        tasks.push(tokio::spawn(
            async move {
                tracing::info!(event = "started");
                ready.wait().await;
                tracing::Span::current().record("duration_ms", 42u64);
                tracing::error!(event = "failed", error_code = "TIMEOUT");
            }
            .instrument(span)
            .with_current_subscriber(),
        ));
    }
    for task in tasks {
        task.await?;
    }
    tracing::info!(event = "outside");
    let output = buffer.lock().map_err(|_| "lock")?;
    let rows = std::str::from_utf8(&output)?
        .lines()
        .map(serde_json::from_str::<Value>)
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(rows.len(), 5);
    assert!(rows[4].get("operation_id").is_none());
    for id in ["first", "second"] {
        let events: Vec<_> = rows
            .iter()
            .filter(|row| row["operation_id"] == id)
            .collect();
        assert_eq!(events.len(), 2);
        for row in &events {
            for key in ["request_id", "message_id", "source_id"] {
                assert_eq!(row[key], id);
            }
        }
        assert_eq!(events[0]["event"], "started");
        assert!(events[0].get("duration_ms").is_none());
        assert_eq!(events[1]["duration_ms"], 42);
        assert_eq!(events[1]["error_code"], "TIMEOUT");
    }
    Ok(())
}

#[test]
fn only_structured_fields() -> TestResult {
    for format in [Format::Console, Format::Json] {
        let buffer = Arc::new(Mutex::new(Vec::new()));
        let subscriber = tracing_subscriber::registry().with(Output {
            service: "operations".into(),
            format,
            writer: Capture(buffer.clone()),
        });
        tracing::subscriber::with_default(subscriber, || {
            let url = "https://private.example/path?signature=SECRET";
            let _span = tracing::info_span!(
                "SECRET",
                password = "SECRET-password",
                session = "SECRET-session",
                source_id = url
            )
            .entered();
            tracing::info!(
                event = "success",
                token = "SECRET-token",
                url,
                body = "SECRET-body",
                "SECRET-content"
            );
            tracing::error!(event="failure", password="SECRET-password", token="SECRET-token", session="SECRET-session", url, error=?url, "SECRET-content");
        });
        let output = buffer.lock().map_err(|_| "lock")?;
        let output = std::str::from_utf8(&output)?;
        assert!(output.contains("success") && output.contains("failure"));
        assert!(!output.contains("SECRET") && !output.contains("private.example"));
    }
    Ok(())
}

fn check_context(level: tracing::Level, format: Format) -> TestResult {
    let buffer = Arc::new(Mutex::new(Vec::new()));
    let subscriber = tracing_subscriber::registry()
        .with(event_filter(level))
        .with(Output {
            service: "operations".into(),
            format,
            writer: Capture(buffer.clone()),
        });
    tracing::subscriber::with_default(subscriber, || {
        let _operation = tracing::info_span!(
            "operation",
            operation_id = "op-1",
            request_id = "req-2",
            password = "SECRET-password",
            session = "SECRET-session"
        )
        .entered();
        let _source = tracing::debug_span!(
            "source",
            message_id = "msg-3",
            source_id = 4,
            signed_url = "https://example.org/?signature=SECRET"
        )
        .entered();
        tracing::info!(event = "filtered");
        tracing::warn!(event = "retry", token = "SECRET-token", "SECRET-message");
        tracing::error!(event = "failed", body = "SECRET-body", "SECRET-message");
    });
    let output = buffer.lock().map_err(|_| "lock")?;
    let output = std::str::from_utf8(&output)?;
    assert!(!output.contains("SECRET"));
    let expected = if level == tracing::Level::WARN {
        &["WARN", "ERROR"][..]
    } else {
        &["ERROR"][..]
    };
    assert_eq!(output.lines().count(), expected.len());
    for (line, &severity) in output.lines().zip(expected) {
        let ids = serde_json::json!({
            "operation_id": "op-1", "request_id": "req-2",
            "message_id": "msg-3", "source_id": 4
        });
        let ids = ids.as_object().ok_or("invalid fixture")?;
        match format {
            Format::Json => {
                let row: Value = serde_json::from_str(line)?;
                assert_eq!(row["level"], severity);
                for (key, value) in ids {
                    assert_eq!(&row[key], value);
                }
            }
            Format::Console => {
                assert!(line.contains(&format!(" {severity} operations ")));
                for (key, value) in ids {
                    assert!(line.contains(&format!(" {key}={value}")));
                }
            }
        }
    }
    Ok(())
}

#[test]
fn warn_keeps_span_context() -> TestResult {
    check_context(tracing::Level::WARN, Format::Console)?;
    check_context(tracing::Level::WARN, Format::Json)
}

#[test]
fn error_keeps_span_context() -> TestResult {
    check_context(tracing::Level::ERROR, Format::Console)?;
    check_context(tracing::Level::ERROR, Format::Json)
}
