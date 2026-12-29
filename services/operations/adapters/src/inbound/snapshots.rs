//! Входящий адаптер JetStream для снимков event.operations.v1.status_changed.
pub use crate::proto::{
    DecodeSnapshotError, DetailsDropReason, LOAD_SUMMARY_TYPE_URL, MAX_ANY_TYPE_URL_BYTES,
    MAX_UNKNOWN_ANY_VALUE_BYTES, is_valid_any_type_url,
    normalize_details as sanitize_snapshot_details, normalize_error as sanitize_snapshot_error,
};
use async_nats::jetstream::{
    self,
    consumer::{PullConsumer, pull::MessagesErrorKind},
};
use contracts::operations::v1::StatusChanged;
use futures_util::StreamExt;
use operations_application::{
    ApplySnapshot, ApplySnapshotError, IncomingSnapshot, SnapshotDisposition, WriteOperations,
};
use std::fmt;
pub const EVENTS_STREAM: &str = "EVENTS";
pub const SNAPSHOTS_CONSUMER: &str = "operations";
pub const STATUS_CHANGED_SUBJECT: &str = "event.operations.v1.status_changed";
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessageOutcome {
    Acked(SnapshotDisposition),
    RetryScheduled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProcessError {
    AckFailed,
}

impl fmt::Display for ProcessError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AckFailed => write!(f, "failed to acknowledge JetStream message"),
        }
    }
}

impl std::error::Error for ProcessError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotConsumerError {
    OpenStream,
    Receive,
    StreamClosed,
}

impl fmt::Display for SnapshotConsumerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::OpenStream => write!(f, "failed to open JetStream pull stream"),
            Self::Receive => write!(f, "failed to receive JetStream message"),
            Self::StreamClosed => write!(f, "JetStream pull stream closed"),
        }
    }
}

impl std::error::Error for SnapshotConsumerError {}

fn decode_status_changed(
    payload: &[u8],
) -> Result<(IncomingSnapshot, Option<DetailsDropReason>), DecodeSnapshotError> {
    let msg: StatusChanged =
        messaging::decode(payload).map_err(|_| DecodeSnapshotError::InvalidProtobuf)?;
    crate::proto::decode_snapshot(msg)
}
pub fn parse_status_changed(payload: &[u8]) -> Result<IncomingSnapshot, DecodeSnapshotError> {
    let (incoming, drop_reason) = decode_status_changed(payload)?;
    if let Some(reason) = drop_reason {
        let op_id = incoming.operation_id.0.to_string();
        tracing::warn!(
            event = "snapshot_details_dropped",
            operation_id = op_id.as_str(),
            error_code = reason.code()
        );
    }
    Ok(incoming)
}

pub async fn open_consumer(
    client: &async_nats::Client,
    stream: &str,
    durable_name: &str,
) -> Result<PullConsumer, messaging::Error> {
    let js = jetstream::new(client.clone());
    messaging::consumer(&js, stream, durable_name, STATUS_CHANGED_SUBJECT).await
}

pub async fn process_message<W: WriteOperations>(
    use_case: &ApplySnapshot<W>,
    message: &jetstream::Message,
) -> Result<MessageOutcome, ProcessError> {
    let msg_id = match messaging::MessageId::from_headers(message.headers.as_ref()) {
        Ok(id) => Some(id.to_string()),
        Err(_) => {
            tracing::warn!(
                event = "snapshot_invalid_message_id",
                error_code = "INVALID_MESSAGE_ID"
            );
            None
        }
    };
    let (incoming, drop_reason) = match decode_status_changed(&message.payload) {
        Ok(decoded) => decoded,
        Err(err) => {
            tracing::warn!(
                event = "snapshot_rejected",
                message_id = msg_id.as_deref(),
                error_code = err.code()
            );
            messaging::ack(message)
                .await
                .map_err(|_| ProcessError::AckFailed)?;
            return Ok(MessageOutcome::Acked(SnapshotDisposition::RejectedInvalid));
        }
    };
    let op_id = incoming.operation_id.0.to_string();
    if let Some(reason) = drop_reason {
        tracing::warn!(
            event = "snapshot_details_dropped",
            operation_id = op_id.as_str(),
            message_id = msg_id.as_deref(),
            error_code = reason.code()
        );
    }
    match use_case.handle(incoming).await {
        Ok(disposition) => {
            match disposition {
                SnapshotDisposition::Applied => tracing::info!(
                    event = "snapshot_applied",
                    operation_id = op_id.as_str(),
                    message_id = msg_id.as_deref()
                ),
                SnapshotDisposition::IgnoredStaleOrFinal => tracing::debug!(
                    event = "snapshot_ignored",
                    operation_id = op_id.as_str(),
                    message_id = msg_id.as_deref()
                ),
                SnapshotDisposition::IgnoredUnknownOperation => tracing::warn!(
                    event = "snapshot_ignored",
                    operation_id = op_id.as_str(),
                    message_id = msg_id.as_deref(),
                    error_code = "OPERATION_NOT_FOUND"
                ),
                SnapshotDisposition::RejectedInvalid => tracing::warn!(
                    event = "snapshot_rejected",
                    operation_id = op_id.as_str(),
                    message_id = msg_id.as_deref(),
                    error_code = "INVALID_SNAPSHOT"
                ),
            }
            messaging::ack(message)
                .await
                .map_err(|_| ProcessError::AckFailed)?;
            Ok(MessageOutcome::Acked(disposition))
        }
        Err(ApplySnapshotError::StorageUnavailable) => {
            tracing::warn!(
                event = "snapshot_storage_unavailable",
                operation_id = op_id.as_str(),
                message_id = msg_id.as_deref(),
                error_code = "STORAGE_UNAVAILABLE"
            );
            Ok(MessageOutcome::RetryScheduled)
        }
    }
}

pub async fn serve_snapshots<W, S>(
    consumer: PullConsumer,
    use_case: ApplySnapshot<W>,
    shutdown: S,
) -> Result<(), SnapshotConsumerError>
where
    W: WriteOperations,
    S: Future<Output = ()>,
{
    // batch=1 исключает предвыборку сообщений, чтобы сбой БД и остановка не тратили попытки доставки.
    let mut messages = consumer
        .stream()
        .max_messages_per_batch(1)
        .messages()
        .await
        .map_err(|_| SnapshotConsumerError::OpenStream)?;
    tokio::pin!(shutdown);
    loop {
        let item = tokio::select! {
            biased;
            () = &mut shutdown => break,
            item = messages.next() => item,
        };
        match item {
            None => return Err(SnapshotConsumerError::StreamClosed),
            Some(Err(err)) => {
                if err.kind() == MessagesErrorKind::MissingHeartbeat {
                    tracing::warn!(
                        event = "snapshot_heartbeat_missed",
                        error_code = "NATS_HEARTBEAT_MISSED"
                    );
                    continue;
                }
                return Err(SnapshotConsumerError::Receive);
            }
            Some(Ok(message)) => {
                if let Err(ProcessError::AckFailed) = process_message(&use_case, &message).await {
                    tracing::warn!(
                        event = "snapshot_ack_failed",
                        error_code = "NATS_ACK_FAILED"
                    );
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::DateTime;
    use contracts::{
        common::v1::{Error as ProtoError, OperationId as ProtoOperationId},
        operations::v1::{OperationStatus, StatusChanged},
        telegram::v1::LoadSummary,
    };
    use operations_application::{LOAD_OPERATION_TYPE, TELEGRAM_EXECUTOR};
    use operations_domain::{Details, Failure, OperationId, Status};
    use prost::Message;
    use uuid::Uuid;

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    fn ts(seconds: i64, nanos: i32) -> Option<prost_types::Timestamp> {
        Some(prost_types::Timestamp { seconds, nanos })
    }

    fn base_status() -> StatusChanged {
        StatusChanged {
            operation_id: Some(ProtoOperationId {
                value: "39f03865-afb8-4b83-82d8-bbf1ac2a337d".into(),
            }),
            executor: TELEGRAM_EXECUTOR.into(),
            operation_type: LOAD_OPERATION_TYPE.into(),
            revision: 7,
            observed_at: ts(1_800_000_010, 123_456_000),
            started_at: ts(1_800_000_001, 0),
            finished_at: None,
            status: OperationStatus::Running.into(),
            processed: 9_007_199_254_740_993,
            total: Some(u64::MAX),
            details: None,
            error: None,
            created_at: ts(1_800_000_000, 0),
        }
    }

    #[test]
    fn parses_load_summary_and_large_counters() -> TestResult {
        let summary = LoadSummary {
            channels_with_data: 3,
            channels_empty: 1,
            channels_partial: 2,
            channels_failed: 0,
            messages_received: 9_007_199_254_740_993,
            messages_created: 100,
            messages_updated: 5,
            messages_unchanged: 20,
            messages_failed: 2,
            attachments_saved: 4,
            attachments_failed: 1,
            attachments_bytes: 20_971_520,
            messages_outcome_unknown: 3,
        };
        let encoded_summary = summary.encode_to_vec();
        let mut msg = base_status();
        msg.status = OperationStatus::PartiallyCompleted.into();
        msg.finished_at = ts(1_800_000_020, 0);
        msg.details = Some(prost_types::Any {
            type_url: "type.googleapis.com/telegram.v1.LoadSummary".into(),
            value: encoded_summary.clone(),
        });
        msg.error = Some(ProtoError {
            code: 4,
            message: "partial".into(),
        });

        let parsed = parse_status_changed(&msg.encode_to_vec())?;
        assert_eq!(
            parsed.operation_id,
            OperationId(Uuid::parse_str("39f03865-afb8-4b83-82d8-bbf1ac2a337d")?)
        );
        assert_eq!(parsed.executor, TELEGRAM_EXECUTOR);
        assert_eq!(parsed.operation_type, LOAD_OPERATION_TYPE);
        assert_eq!(parsed.snapshot.status, Status::PartiallyCompleted);
        assert_eq!(parsed.snapshot.revision, 7);
        assert_eq!(parsed.snapshot.processed, 9_007_199_254_740_993);
        assert_eq!(parsed.snapshot.total, Some(u64::MAX));
        assert_eq!(
            parsed.snapshot.observed_at,
            DateTime::from_timestamp(1_800_000_010, 123_456_000).ok_or("ts")?
        );
        assert_eq!(
            parsed.snapshot.started_at,
            DateTime::from_timestamp(1_800_000_001, 0)
        );
        assert_eq!(
            parsed.snapshot.finished_at,
            DateTime::from_timestamp(1_800_000_020, 0)
        );
        assert_eq!(
            parsed.snapshot.details,
            Some(Details {
                type_url: "type.googleapis.com/telegram.v1.LoadSummary".into(),
                value: encoded_summary,
            })
        );
        assert_eq!(
            parsed.snapshot.error,
            Some(Failure {
                code: 4,
                message: "operation failed: internal error".into(),
            })
        );
        Ok(())
    }

    #[test]
    fn parses_unknown_any_without_total() -> TestResult {
        let mut msg = base_status();
        msg.total = None;
        msg.details = Some(prost_types::Any {
            type_url: "type.googleapis.com/future.v1.UnknownSummary".into(),
            value: vec![0x00, 0x08, 0x2a, 0xff],
        });
        let parsed = parse_status_changed(&msg.encode_to_vec())?;
        assert_eq!(parsed.snapshot.status, Status::Running);
        assert_eq!(parsed.snapshot.total, None);
        assert_eq!(
            parsed.snapshot.details,
            Some(Details {
                type_url: "type.googleapis.com/future.v1.UnknownSummary".into(),
                value: vec![0x00, 0x08, 0x2a, 0xff],
            })
        );
        Ok(())
    }

    #[test]
    fn rejects_malformed_messages_with_safe_codes() {
        assert_eq!(
            parse_status_changed(&[0xff]),
            Err(DecodeSnapshotError::InvalidProtobuf)
        );

        let mut missing_id = base_status();
        missing_id.operation_id = None;
        assert_eq!(
            parse_status_changed(&missing_id.encode_to_vec()),
            Err(DecodeSnapshotError::InvalidOperationId)
        );

        let mut bad_id = base_status();
        bad_id.operation_id = Some(ProtoOperationId {
            value: "not-a-uuid".into(),
        });
        assert_eq!(
            parse_status_changed(&bad_id.encode_to_vec()),
            Err(DecodeSnapshotError::InvalidOperationId)
        );

        for raw_status in [OperationStatus::Unspecified as i32, 999] {
            let mut bad_status = base_status();
            bad_status.status = raw_status;
            assert_eq!(
                parse_status_changed(&bad_status.encode_to_vec()),
                Err(DecodeSnapshotError::InvalidStatus)
            );
        }

        let mut missing_observed = base_status();
        missing_observed.observed_at = None;
        assert_eq!(
            parse_status_changed(&missing_observed.encode_to_vec()),
            Err(DecodeSnapshotError::MissingObservedAt)
        );

        for bad_ts in [
            prost_types::Timestamp {
                seconds: 1_800_000_000,
                nanos: -1,
            },
            prost_types::Timestamp {
                seconds: 1_800_000_000,
                nanos: 1_000_000_000,
            },
            prost_types::Timestamp {
                seconds: -62_135_596_801,
                nanos: 0,
            },
            prost_types::Timestamp {
                seconds: 253_402_300_800,
                nanos: 0,
            },
        ] {
            let mut m1 = base_status();
            m1.observed_at = Some(bad_ts);
            assert_eq!(
                parse_status_changed(&m1.encode_to_vec()),
                Err(DecodeSnapshotError::InvalidTimestamp)
            );

            let mut m2 = base_status();
            m2.started_at = Some(bad_ts);
            assert_eq!(
                parse_status_changed(&m2.encode_to_vec()),
                Err(DecodeSnapshotError::InvalidTimestamp)
            );

            let mut m3 = base_status();
            m3.finished_at = Some(bad_ts);
            assert_eq!(
                parse_status_changed(&m3.encode_to_vec()),
                Err(DecodeSnapshotError::InvalidTimestamp)
            );

            let mut m4 = base_status();
            m4.created_at = Some(bad_ts);
            assert_eq!(
                parse_status_changed(&m4.encode_to_vec()),
                Err(DecodeSnapshotError::InvalidTimestamp)
            );
        }
    }

    #[test]
    fn parses_pending_and_interrupted_statuses() -> TestResult {
        let mut pending = base_status();
        pending.status = OperationStatus::Pending.into();
        assert_eq!(
            parse_status_changed(&pending.encode_to_vec())?
                .snapshot
                .status,
            Status::Pending
        );

        let mut interrupted = base_status();
        interrupted.status = OperationStatus::Interrupted.into();
        assert_eq!(
            parse_status_changed(&interrupted.encode_to_vec())?
                .snapshot
                .status,
            Status::Interrupted
        );
        Ok(())
    }

    #[test]
    fn normalizes_error_code_and_replaces_raw_message_with_safe_text() -> TestResult {
        use contracts::common::v1::ErrorCode;
        let secret_msg = "postgres://u:secret-token-39@db/ops https://s3.invalid/file?X-Amz-Signature=secret-token-39\0";
        for (raw, expected_code, expected_msg) in [
            (
                ErrorCode::InvalidArgument as i32,
                ErrorCode::InvalidArgument as i32,
                "operation failed: invalid argument",
            ),
            (
                ErrorCode::NotFound as i32,
                ErrorCode::NotFound as i32,
                "operation failed: resource not found",
            ),
            (
                ErrorCode::AlreadyExists as i32,
                ErrorCode::AlreadyExists as i32,
                "operation failed: already exists",
            ),
            (
                ErrorCode::Unavailable as i32,
                ErrorCode::Unavailable as i32,
                "operation failed: upstream unavailable",
            ),
            (
                ErrorCode::DeadlineExceeded as i32,
                ErrorCode::DeadlineExceeded as i32,
                "operation failed: deadline exceeded",
            ),
            (
                ErrorCode::Internal as i32,
                ErrorCode::Internal as i32,
                "operation failed: internal error",
            ),
            (
                ErrorCode::Unspecified as i32,
                ErrorCode::Internal as i32,
                "operation failed: internal error",
            ),
            (
                999,
                ErrorCode::Internal as i32,
                "operation failed: internal error",
            ),
            (
                -1,
                ErrorCode::Internal as i32,
                "operation failed: internal error",
            ),
        ] {
            let mut msg = base_status();
            msg.status = OperationStatus::Failed.into();
            msg.finished_at = ts(1_800_000_020, 0);
            msg.error = Some(ProtoError {
                code: raw,
                message: secret_msg.into(),
            });
            let parsed = parse_status_changed(&msg.encode_to_vec())?;
            assert_eq!(parsed.snapshot.status, Status::Failed);
            assert_eq!(
                parsed.snapshot.error,
                Some(Failure {
                    code: expected_code,
                    message: expected_msg.into(),
                })
            );
        }
        Ok(())
    }

    #[test]
    fn reencodes_load_summary_dropping_unknown_wire_fields() -> TestResult {
        let summary = LoadSummary {
            channels_with_data: 3,
            messages_received: 9_007_199_254_740_993,
            ..Default::default()
        };
        let mut with_unknown = summary.encode_to_vec();
        let secret = "secret-wire-field-39".to_owned();
        prost::encoding::string::encode(99, &secret, &mut with_unknown);
        assert!(
            with_unknown
                .windows(secret.len())
                .any(|w| w == secret.as_bytes())
        );

        let mut msg = base_status();
        msg.details = Some(prost_types::Any {
            type_url: "type.googleapis.com/telegram.v1.LoadSummary".into(),
            value: with_unknown,
        });
        let parsed = parse_status_changed(&msg.encode_to_vec())?;
        let details = parsed.snapshot.details.ok_or("expected LoadSummary")?;
        assert_eq!(
            details.type_url,
            "type.googleapis.com/telegram.v1.LoadSummary"
        );
        assert!(
            !details
                .value
                .windows(secret.len())
                .any(|w| w == secret.as_bytes())
        );
        assert_eq!(LoadSummary::decode(details.value.as_slice())?, summary);
        Ok(())
    }

    #[test]
    fn drops_invalid_details_without_losing_progress_or_final_status() -> TestResult {
        let secret = "secret-details-39";
        let too_long_type = format!("type.googleapis.com/pkg.{}", "A".repeat(256));
        for bad_type_url in [
            "",
            "unknown",
            "https://s3.invalid/file?X-Amz-Signature=secret-details-39",
            "type.googleapis.com/",
            "type.googleapis.com/SingleSegment",
            "type.googleapis.com/pkg..Summary",
            "type.googleapis.com/pkg.1Summary",
            "type.googleapis.com/pkg.Summary?x=1",
            "type.googleapis.com/pkg.Summary\0secret",
            too_long_type.as_str(),
        ] {
            let mut msg = base_status();
            msg.status = OperationStatus::Interrupted.into();
            msg.finished_at = ts(1_800_000_020, 0);
            msg.processed = 42;
            msg.details = Some(prost_types::Any {
                type_url: bad_type_url.into(),
                value: vec![1, 2, 3],
            });
            let parsed = parse_status_changed(&msg.encode_to_vec())?;
            assert_eq!(parsed.snapshot.status, Status::Interrupted);
            assert_eq!(parsed.snapshot.processed, 42);
            assert_eq!(parsed.snapshot.details, None);
        }

        // Corrupt LoadSummary is dropped while preserving final status and progress.
        let mut corrupt = vec![0xff, 0xff];
        corrupt.extend_from_slice(secret.as_bytes());
        let mut msg = base_status();
        msg.status = OperationStatus::Completed.into();
        msg.finished_at = ts(1_800_000_020, 0);
        msg.processed = 77;
        msg.details = Some(prost_types::Any {
            type_url: "type.googleapis.com/telegram.v1.LoadSummary".into(),
            value: corrupt,
        });
        let parsed = parse_status_changed(&msg.encode_to_vec())?;
        assert_eq!(parsed.snapshot.status, Status::Completed);
        assert_eq!(parsed.snapshot.processed, 77);
        assert_eq!(parsed.snapshot.details, None);

        // Unknown valid Any at exact 64 KiB boundary is preserved; 64 KiB + 1 byte is dropped.
        let exact_limit = vec![0xab; 64 * 1024];
        let mut at_limit = base_status();
        at_limit.details = Some(prost_types::Any {
            type_url: "type.googleapis.com/future.v2.Summary".into(),
            value: exact_limit.clone(),
        });
        let parsed_ok = parse_status_changed(&at_limit.encode_to_vec())?;
        assert_eq!(
            parsed_ok.snapshot.details,
            Some(Details {
                type_url: "type.googleapis.com/future.v2.Summary".into(),
                value: exact_limit,
            })
        );

        let mut over_limit = base_status();
        over_limit.status = OperationStatus::PartiallyCompleted.into();
        over_limit.finished_at = ts(1_800_000_020, 0);
        over_limit.processed = 99;
        over_limit.details = Some(prost_types::Any {
            type_url: "type.googleapis.com/future.v2.Summary".into(),
            value: vec![0xcd; 64 * 1024 + 1],
        });
        let parsed_over = parse_status_changed(&over_limit.encode_to_vec())?;
        assert_eq!(parsed_over.snapshot.status, Status::PartiallyCompleted);
        assert_eq!(parsed_over.snapshot.processed, 99);
        assert_eq!(parsed_over.snapshot.details, None);
        Ok(())
    }

    #[test]
    fn reports_safe_drop_reason_codes_and_type_url_boundaries() {
        let prefix = "type.googleapis.com/pkg.";
        let exact_256 = format!(
            "{prefix}{}",
            "A".repeat(MAX_ANY_TYPE_URL_BYTES - prefix.len())
        );
        let over_256 = format!("{exact_256}A");
        assert_eq!(exact_256.len(), MAX_ANY_TYPE_URL_BYTES);
        assert!(is_valid_any_type_url(&exact_256));
        assert!(!is_valid_any_type_url(&over_256));

        let bad_type = sanitize_snapshot_details(prost_types::Any {
            type_url: "https://s3.invalid/secret".into(),
            value: vec![1],
        });
        assert_eq!(bad_type, Err(DetailsDropReason::InvalidTypeUrl));
        assert_eq!(
            DetailsDropReason::InvalidTypeUrl.code(),
            "INVALID_DETAILS_TYPE_URL"
        );

        let bad_summary = sanitize_snapshot_details(prost_types::Any {
            type_url: LOAD_SUMMARY_TYPE_URL.into(),
            value: vec![0xff, 0xff],
        });
        assert_eq!(bad_summary, Err(DetailsDropReason::InvalidLoadSummary));
        assert_eq!(
            DetailsDropReason::InvalidLoadSummary.code(),
            "INVALID_LOAD_SUMMARY"
        );

        let too_large = sanitize_snapshot_details(prost_types::Any {
            type_url: "type.googleapis.com/future.v2.Summary".into(),
            value: vec![0; MAX_UNKNOWN_ANY_VALUE_BYTES + 1],
        });
        assert_eq!(too_large, Err(DetailsDropReason::PayloadTooLarge));
        assert_eq!(
            DetailsDropReason::PayloadTooLarge.code(),
            "DETAILS_PAYLOAD_TOO_LARGE"
        );
    }
}
