//! Конвертации между доменной моделью и Protobuf-контрактами.
use chrono::DateTime;
use contracts::{
    common::v1::{Error as PbError, ErrorCode, OperationId as PbOperationId, RegistryVersion},
    operations::v1::{Operation as PbOperation, OperationStatus, StatusChanged},
    telegram::v1::LoadSummary,
};
use operations_application::{IncomingSnapshot, OperationView, PortError, ReadError};
use operations_domain::{
    Details, EXECUTOR, Failure, OPERATION_TYPE, OperationId, Snapshot, Status, Timestamp,
};
use prost::Message;
use std::fmt;
use uuid::Uuid;

const MIN_PROTO_TIMESTAMP_SECONDS: i64 = -62_135_596_800;
const MAX_PROTO_TIMESTAMP_SECONDS: i64 = 253_402_300_799;

pub const LOAD_SUMMARY_TYPE_URL: &str = "type.googleapis.com/telegram.v1.LoadSummary";
const TYPE_URL_PREFIX: &str = "type.googleapis.com/";
pub const MAX_ANY_TYPE_URL_BYTES: usize = 256;
pub const MAX_UNKNOWN_ANY_VALUE_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DetailsDropReason {
    InvalidTypeUrl,
    InvalidLoadSummary,
    PayloadTooLarge,
}

impl DetailsDropReason {
    pub fn code(self) -> &'static str {
        match self {
            Self::InvalidTypeUrl => "INVALID_DETAILS_TYPE_URL",
            Self::InvalidLoadSummary => "INVALID_LOAD_SUMMARY",
            Self::PayloadTooLarge => "DETAILS_PAYLOAD_TOO_LARGE",
        }
    }
}

pub fn is_valid_any_type_url(type_url: &str) -> bool {
    if type_url.len() > MAX_ANY_TYPE_URL_BYTES {
        return false;
    }
    let Some(full_name) = type_url.strip_prefix(TYPE_URL_PREFIX) else {
        return false;
    };
    let mut segments = full_name.split('.');
    let mut count = 0_usize;
    for seg in &mut segments {
        let mut chars = seg.chars();
        let Some(first) = chars.next() else {
            return false;
        };
        if !(first.is_ascii_alphabetic() || first == '_') {
            return false;
        }
        if !chars.all(|c| c.is_ascii_alphanumeric() || c == '_') {
            return false;
        }
        count += 1;
    }
    count >= 2
}

/// Нормализует `ErrorCode` (`Unspecified`/неизвестные -> `INTERNAL`) и заменяет raw message
/// на фиксированное безопасное описание по коду (единообразно с #68; raw message не сохраняется).
pub fn normalize_error(raw_code: i32) -> Failure {
    let (code, message) = match ErrorCode::try_from(raw_code) {
        Ok(ErrorCode::InvalidArgument) => (
            ErrorCode::InvalidArgument,
            "operation failed: invalid argument",
        ),
        Ok(ErrorCode::NotFound) => (ErrorCode::NotFound, "operation failed: resource not found"),
        Ok(ErrorCode::AlreadyExists) => {
            (ErrorCode::AlreadyExists, "operation failed: already exists")
        }
        Ok(ErrorCode::Unavailable) => (
            ErrorCode::Unavailable,
            "operation failed: upstream unavailable",
        ),
        Ok(ErrorCode::DeadlineExceeded) => (
            ErrorCode::DeadlineExceeded,
            "operation failed: deadline exceeded",
        ),
        Ok(ErrorCode::Internal) | Ok(ErrorCode::Unspecified) | Err(_) => {
            (ErrorCode::Internal, "operation failed: internal error")
        }
    };
    Failure {
        code: code as i32,
        message: message.into(),
    }
}

/// Валидирует `Any.type_url`, перекодирует известный `LoadSummary` с отбросом неизвестных
/// wire-полей и ограничивает размер неизвестного `Any` до 64 KiB.
/// Валидные байты неизвестного `Any` сохраняются непрозрачно по #34; их безопасность
/// обеспечивается доверенной producer-side границей отдельно.
pub fn normalize_details(any: prost_types::Any) -> Result<Details, DetailsDropReason> {
    if !is_valid_any_type_url(&any.type_url) {
        return Err(DetailsDropReason::InvalidTypeUrl);
    }
    if any.type_url == LOAD_SUMMARY_TYPE_URL {
        let summary = LoadSummary::decode(any.value.as_slice())
            .map_err(|_| DetailsDropReason::InvalidLoadSummary)?;
        return Ok(Details {
            type_url: any.type_url,
            value: summary.encode_to_vec(),
        });
    }
    if any.value.len() > MAX_UNKNOWN_ANY_VALUE_BYTES {
        return Err(DetailsDropReason::PayloadTooLarge);
    }
    Ok(Details {
        type_url: any.type_url,
        value: any.value,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecodeSnapshotError {
    InvalidProtobuf,
    InvalidOperationId,
    InvalidStatus,
    MissingObservedAt,
    InvalidTimestamp,
}

impl DecodeSnapshotError {
    pub fn code(self) -> &'static str {
        match self {
            Self::InvalidProtobuf => "INVALID_PROTOBUF",
            Self::InvalidOperationId => "INVALID_OPERATION_ID",
            Self::InvalidStatus => "INVALID_STATUS",
            Self::MissingObservedAt => "MISSING_OBSERVED_AT",
            Self::InvalidTimestamp => "INVALID_TIMESTAMP",
        }
    }
}

impl fmt::Display for DecodeSnapshotError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.code())
    }
}

impl std::error::Error for DecodeSnapshotError {}

fn parse_timestamp(ts: prost_types::Timestamp) -> Result<Timestamp, DecodeSnapshotError> {
    if !(MIN_PROTO_TIMESTAMP_SECONDS..=MAX_PROTO_TIMESTAMP_SECONDS).contains(&ts.seconds) {
        return Err(DecodeSnapshotError::InvalidTimestamp);
    }
    let nanos = u32::try_from(ts.nanos).map_err(|_| DecodeSnapshotError::InvalidTimestamp)?;
    if nanos >= 1_000_000_000 {
        return Err(DecodeSnapshotError::InvalidTimestamp);
    }
    DateTime::from_timestamp(ts.seconds, nanos).ok_or(DecodeSnapshotError::InvalidTimestamp)
}

fn parse_optional_timestamp(
    ts: Option<prost_types::Timestamp>,
) -> Result<Option<Timestamp>, DecodeSnapshotError> {
    ts.map(parse_timestamp).transpose()
}

pub(crate) fn decode_snapshot(
    msg: StatusChanged,
) -> Result<(IncomingSnapshot, Option<DetailsDropReason>), DecodeSnapshotError> {
    let operation_id = parse_operation_id(msg.operation_id.as_ref())
        .map_err(|_| DecodeSnapshotError::InvalidOperationId)?;
    let status = status_from_proto(msg.status).map_err(|_| DecodeSnapshotError::InvalidStatus)?;
    let observed_at = parse_timestamp(
        msg.observed_at
            .ok_or(DecodeSnapshotError::MissingObservedAt)?,
    )?;
    let started_at = parse_optional_timestamp(msg.started_at)?;
    let finished_at = parse_optional_timestamp(msg.finished_at)?;
    let _ = parse_optional_timestamp(msg.created_at)?;
    let (details, drop_reason) = match msg.details {
        None => (None, None),
        Some(any) => match normalize_details(any) {
            Ok(sanitized) => (Some(sanitized), None),
            Err(reason) => (None, Some(reason)),
        },
    };
    let error = msg.error.map(|e| normalize_error(e.code));
    Ok((
        IncomingSnapshot {
            operation_id,
            executor: msg.executor,
            operation_type: msg.operation_type,
            snapshot: Snapshot {
                status,
                revision: msg.revision,
                observed_at,
                started_at,
                finished_at,
                processed: msg.processed,
                total: msg.total,
                details,
                error,
            },
        },
        drop_reason,
    ))
}

pub fn sanitize_snapshot_error(failure: &Failure) -> PbError {
    let safe = normalize_error(failure.code);
    PbError {
        code: safe.code,
        message: safe.message,
    }
}
pub fn sanitize_snapshot_details(details: &Details) -> Option<prost_types::Any> {
    normalize_details(prost_types::Any {
        type_url: details.type_url.clone(),
        value: details.value.clone(),
    })
    .ok()
    .map(|d| prost_types::Any {
        type_url: d.type_url,
        value: d.value,
    })
}
pub fn operation_id_to_proto(id: OperationId) -> PbOperationId {
    PbOperationId {
        value: id.0.to_string(),
    }
}

pub fn parse_operation_id(raw: Option<&PbOperationId>) -> Result<OperationId, ReadError> {
    let value = raw
        .map(|id| id.value.as_str())
        .filter(|s| !s.is_empty())
        .ok_or(ReadError::InvalidOperationId)?;
    let uuid = Uuid::parse_str(value).map_err(|_| ReadError::InvalidOperationId)?;
    // Принимаем только дефисный формат 8-4-4-4-12.
    if !uuid.to_string().eq_ignore_ascii_case(value) {
        return Err(ReadError::InvalidOperationId);
    }
    Ok(OperationId(uuid))
}

pub fn timestamp_to_proto(ts: Timestamp) -> prost_types::Timestamp {
    prost_types::Timestamp {
        seconds: ts.timestamp(),
        nanos: ts.timestamp_subsec_nanos().min(999_999_999) as i32,
    }
}

pub fn status_to_proto(status: Status) -> i32 {
    match status {
        Status::Pending => OperationStatus::Pending as i32,
        Status::Running => OperationStatus::Running as i32,
        Status::Completed => OperationStatus::Completed as i32,
        Status::PartiallyCompleted => OperationStatus::PartiallyCompleted as i32,
        Status::Failed => OperationStatus::Failed as i32,
        Status::Interrupted => OperationStatus::Interrupted as i32,
    }
}

/// В ответ не попадают request_id, message_id, expires_at и command_published_at.
pub fn operation_to_proto(view: &OperationView) -> PbOperation {
    let op = &view.operation;
    let snapshot = &op.snapshot;
    PbOperation {
        snapshot: Some(StatusChanged {
            operation_id: Some(operation_id_to_proto(op.launch.id)),
            executor: EXECUTOR.into(),
            operation_type: OPERATION_TYPE.into(),
            revision: snapshot.revision,
            observed_at: Some(timestamp_to_proto(snapshot.observed_at)),
            started_at: snapshot.started_at.map(timestamp_to_proto),
            finished_at: snapshot.finished_at.map(timestamp_to_proto),
            status: status_to_proto(snapshot.status),
            processed: snapshot.processed,
            total: snapshot.total,
            details: snapshot
                .details
                .as_ref()
                .and_then(sanitize_snapshot_details),
            error: snapshot.error.as_ref().map(sanitize_snapshot_error),
            created_at: Some(timestamp_to_proto(op.launch.created_at)),
        }),
        registry_version: Some(RegistryVersion {
            value: op.launch.registry.0.clone(),
        }),
        is_stale: view.is_stale,
    }
}

pub fn timestamp_from_proto(ts: prost_types::Timestamp) -> Result<Timestamp, PortError> {
    parse_timestamp(ts).map_err(|_| PortError::InvalidResponse)
}
pub fn status_from_proto(raw: i32) -> Result<Status, PortError> {
    match OperationStatus::try_from(raw) {
        Ok(OperationStatus::Pending) => Ok(Status::Pending),
        Ok(OperationStatus::Interrupted) => Ok(Status::Interrupted),
        Ok(OperationStatus::Running) => Ok(Status::Running),
        Ok(OperationStatus::Completed) => Ok(Status::Completed),
        Ok(OperationStatus::PartiallyCompleted) => Ok(Status::PartiallyCompleted),
        Ok(OperationStatus::Failed) => Ok(Status::Failed),
        _ => Err(PortError::InvalidResponse),
    }
}
pub fn finished_snapshot_from_proto(
    expected_id: OperationId,
    sc: StatusChanged,
) -> Result<Snapshot, PortError> {
    let (incoming, _) = decode_snapshot(sc).map_err(|_| PortError::InvalidResponse)?;
    if incoming.operation_id != expected_id
        || !incoming.is_valid()
        || !incoming.snapshot.status.is_final()
    {
        return Err(PortError::InvalidResponse);
    }
    Ok(incoming.snapshot)
}
pub fn pb_error(code: ErrorCode, message: &'static str) -> PbError {
    PbError {
        code: code as i32,
        message: message.into(),
    }
}

pub fn read_error_to_proto(err: ReadError) -> PbError {
    match err {
        ReadError::InvalidOperationId => {
            pb_error(ErrorCode::InvalidArgument, "invalid operation_id")
        }
        ReadError::InvalidPageToken => pb_error(ErrorCode::InvalidArgument, "invalid page_token"),
        ReadError::NotFound => pb_error(ErrorCode::NotFound, "operation not found"),
        ReadError::Unavailable => {
            pb_error(ErrorCode::Unavailable, "operations storage unavailable")
        }
        ReadError::Internal => pb_error(ErrorCode::Internal, "internal operations error"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Duration;
    use operations_domain::{Details, Failure, Launch, RegistryVersion, RequestId};

    #[test]
    fn parses_hyphenated_operation_ids_only() {
        let id = Uuid::from_u128(0x1472e7f0_fae0_438f_a660_519499ecda17);
        let lower = PbOperationId {
            value: id.to_string(),
        };
        let upper = PbOperationId {
            value: id.to_string().to_uppercase(),
        };
        assert_eq!(parse_operation_id(Some(&lower)), Ok(OperationId(id)));
        assert_eq!(parse_operation_id(Some(&upper)), Ok(OperationId(id)));
        assert_eq!(parse_operation_id(None), Err(ReadError::InvalidOperationId));
        for raw in [
            "",
            "not-a-uuid",
            "1472e7f0fae0438fa660519499ecda17",
            "{1472e7f0-fae0-438f-a660-519499ecda17}",
            "urn:uuid:1472e7f0-fae0-438f-a660-519499ecda17",
            " 1472e7f0-fae0-438f-a660-519499ecda17",
        ] {
            let pb = PbOperationId { value: raw.into() };
            assert_eq!(
                parse_operation_id(Some(&pb)),
                Err(ReadError::InvalidOperationId),
                "expected invalid id: {raw}"
            );
        }
    }

    #[test]
    fn maps_operation_without_internal_fields() -> Result<(), Box<dyn std::error::Error>> {
        let created = Timestamp::UNIX_EPOCH + Duration::seconds(1_800_000_000);
        let id = OperationId(Uuid::from_u128(0x1472e7f0_fae0_438f_a660_519499ecda17));
        let view = OperationView {
            operation: operations_domain::Operation {
                launch: Launch {
                    id,
                    request: RequestId("secret-req-id".into()),
                    registry: RegistryVersion("fixture-1".into()),
                    message_id: Uuid::from_u128(0x2472e7f0_fae0_438f_a660_519499ecda17),
                    created_at: created,
                },
                expires_at: created + Duration::hours(24),
                command_published_at: Some(created + Duration::seconds(2)),
                snapshot: Snapshot {
                    status: Status::Running,
                    revision: u64::MAX,
                    observed_at: created + Duration::seconds(5),
                    started_at: Some(created + Duration::seconds(3)),
                    finished_at: None,
                    processed: 9_007_199_254_740_993,
                    total: None,
                    details: Some(Details {
                        type_url: "type.googleapis.com/future.v2.Summary".into(),
                        value: vec![8, 42],
                    }),
                    error: Some(Failure {
                        code: ErrorCode::Unavailable as i32,
                        message: "temporary".into(),
                    }),
                },
            },
            is_stale: true,
        };
        let pb = operation_to_proto(&view);
        assert!(pb.is_stale);
        assert_eq!(
            pb.registry_version.as_ref().map(|v| v.value.as_str()),
            Some("fixture-1")
        );
        let snap = pb.snapshot.ok_or("missing snapshot")?;
        assert_eq!(snap.executor, EXECUTOR);
        assert_eq!(snap.operation_type, OPERATION_TYPE);
        assert_eq!(snap.revision, u64::MAX);
        assert_eq!(snap.processed, 9_007_199_254_740_993);
        assert_eq!(snap.total, None);
        assert_eq!(snap.status, OperationStatus::Running as i32);
        assert_eq!(
            snap.details
                .as_ref()
                .map(|d| (d.type_url.as_str(), d.value.as_slice())),
            Some(("type.googleapis.com/future.v2.Summary", &[8, 42][..]))
        );
        assert_eq!(
            snap.error.as_ref().map(|e| (e.code, e.message.as_str())),
            Some((
                ErrorCode::Unavailable as i32,
                "operation failed: upstream unavailable"
            ))
        );
        Ok(())
    }

    #[test]
    fn sanitizes_snapshot_errors_for_all_codes() {
        let marker = "secret-token-40 https://s3.invalid/?X-Amz-Signature=sig body";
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
            let pb = sanitize_snapshot_error(&Failure {
                code: raw,
                message: marker.into(),
            });
            assert_eq!(pb.code, expected_code);
            assert_eq!(pb.message, expected_msg);
            assert!(!pb.message.contains("secret-token-40"));
        }
    }

    #[test]
    fn validates_type_urls_and_reencodes_load_summary() -> Result<(), Box<dyn std::error::Error>> {
        assert!(is_valid_any_type_url(LOAD_SUMMARY_TYPE_URL));
        assert!(is_valid_any_type_url(
            "type.googleapis.com/future.v2.Summary"
        ));
        let too_long = format!(
            "{TYPE_URL_PREFIX}pkg.{}",
            "A".repeat(MAX_ANY_TYPE_URL_BYTES)
        );
        for invalid in [
            "",
            "unknown",
            "https://s3.invalid/file?X-Amz-Signature=secret",
            "type.googleapis.com/",
            "type.googleapis.com/SingleSegment",
            "type.googleapis.com/pkg..Summary",
            "type.googleapis.com/pkg.1Summary",
            "type.googleapis.com/pkg.Summary?x=1",
            "type.googleapis.com/pkg.Summary with space",
            "type.googleapis.com/pkg.Summary#frag",
            "type.googleapis.com/pkg.Summary@secret",
            too_long.as_str(),
        ] {
            assert!(
                !is_valid_any_type_url(invalid),
                "expected invalid type_url: {invalid}"
            );
            assert_eq!(
                sanitize_snapshot_details(&Details {
                    type_url: invalid.into(),
                    value: vec![1, 2, 3],
                }),
                None
            );
        }

        let summary = LoadSummary {
            channels_with_data: 3,
            messages_received: 9_007_199_254_740_993,
            ..Default::default()
        };
        let mut with_unknown = summary.encode_to_vec();
        let secret = "secret-token-40".to_owned();
        prost::encoding::string::encode(99, &secret, &mut with_unknown);
        assert!(
            with_unknown
                .windows(secret.len())
                .any(|w| w == secret.as_bytes())
        );

        let sanitized = sanitize_snapshot_details(&Details {
            type_url: LOAD_SUMMARY_TYPE_URL.into(),
            value: with_unknown,
        })
        .ok_or("expected sanitized LoadSummary")?;
        assert_eq!(sanitized.type_url, LOAD_SUMMARY_TYPE_URL);
        assert!(
            !sanitized
                .value
                .windows(secret.len())
                .any(|w| w == secret.as_bytes())
        );
        assert_eq!(LoadSummary::decode(sanitized.value.as_slice())?, summary);

        let mut corrupt = vec![0xff, 0xff];
        corrupt.extend_from_slice(secret.as_bytes());
        assert_eq!(
            sanitize_snapshot_details(&Details {
                type_url: LOAD_SUMMARY_TYPE_URL.into(),
                value: corrupt,
            }),
            None
        );

        let future = Details {
            type_url: "type.googleapis.com/future.v2.Summary".into(),
            value: vec![8, 42],
        };
        assert_eq!(
            sanitize_snapshot_details(&future),
            Some(prost_types::Any {
                type_url: future.type_url,
                value: future.value,
            })
        );
        Ok(())
    }

    #[test]
    fn finished_requires_a_matching_terminal_snapshot() -> Result<(), PortError> {
        let id = OperationId(Uuid::from_u128(42));
        let at = timestamp_to_proto(Timestamp::UNIX_EPOCH);
        let valid = StatusChanged {
            operation_id: Some(operation_id_to_proto(id)),
            executor: EXECUTOR.into(),
            operation_type: OPERATION_TYPE.into(),
            status: OperationStatus::Interrupted.into(),
            revision: 1,
            observed_at: Some(at),
            finished_at: Some(at),
            error: Some(PbError {
                code: 999,
                message: "private marker".into(),
            }),
            details: Some(prost_types::Any {
                type_url: "type.googleapis.com/future.v2.Summary".into(),
                value: vec![0; MAX_UNKNOWN_ANY_VALUE_BYTES + 1],
            }),
            ..Default::default()
        };
        let snapshot = finished_snapshot_from_proto(id, valid.clone())?;
        assert_eq!(snapshot.status, Status::Interrupted);
        assert_eq!(snapshot.error, Some(normalize_error(999)));
        assert!(snapshot.details.is_none());
        assert!(finished_snapshot_from_proto(OperationId(Uuid::nil()), valid.clone()).is_err());
        for invalid in [
            StatusChanged {
                executor: "other".into(),
                ..valid.clone()
            },
            StatusChanged {
                operation_type: "other".into(),
                ..valid.clone()
            },
            StatusChanged {
                revision: 0,
                ..valid.clone()
            },
            StatusChanged {
                finished_at: None,
                ..valid.clone()
            },
            StatusChanged {
                status: OperationStatus::Running.into(),
                finished_at: None,
                ..valid.clone()
            },
            StatusChanged {
                created_at: Some(prost_types::Timestamp {
                    seconds: MAX_PROTO_TIMESTAMP_SECONDS + 1,
                    nanos: 0,
                }),
                ..valid.clone()
            },
            StatusChanged {
                observed_at: Some(prost_types::Timestamp {
                    seconds: 59,
                    nanos: 1_000_000_000,
                }),
                ..valid
            },
        ] {
            assert!(finished_snapshot_from_proto(id, invalid).is_err());
        }
        Ok(())
    }
}
