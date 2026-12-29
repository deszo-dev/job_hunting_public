use observability::{Format, init};
use tracing::Instrument;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let format = match std::env::args().nth(1).as_deref() {
        None => Format::Console,
        Some("json") => Format::Json,
        _ => return Err("expected json or no arguments".into()),
    };
    init("operations", "info", format)?;
    tracing::debug!(event = "filtered");
    let span = tracing::info_span!(
        "operation",
        operation_id = "op-1",
        request_id = "req-1",
        message_id = "msg-1",
        source_id = 7
    );
    async {
        tracing::info!(event = "started");
        tokio::task::yield_now().await;
        tracing::error!(event = "failed", error_code = "TIMEOUT", duration_ms = 42);
    }
    .instrument(span)
    .await;
    Ok(())
}
