use super::schema::operations;
use bigdecimal::{BigDecimal, ToPrimitive};
use diesel::{Queryable, Selectable};
use operations_application::StorageError;
use operations_domain::*;
use uuid::Uuid;

#[derive(Queryable, Selectable)]
#[diesel(table_name=operations,check_for_backend(diesel::pg::Pg))]
pub(super) struct Row {
    operation_id: Uuid,
    request_id: String,
    registry_version: String,
    message_id: Uuid,
    created_at: Timestamp,
    expires_at: Timestamp,
    command_published_at: Option<Timestamp>,
    status: String,
    revision: BigDecimal,
    observed_at: Timestamp,
    started_at: Option<Timestamp>,
    finished_at: Option<Timestamp>,
    processed: BigDecimal,
    total: Option<BigDecimal>,
    details_type: Option<String>,
    details_value: Option<Vec<u8>>,
    error_code: Option<i32>,
    error_message: Option<String>,
}

pub(super) fn encode(status: Status) -> &'static str {
    match status {
        Status::Pending => "PENDING",
        Status::Running => "RUNNING",
        Status::Completed => "COMPLETED",
        Status::PartiallyCompleted => "PARTIALLY_COMPLETED",
        Status::Failed => "FAILED",
        Status::Interrupted => "INTERRUPTED",
    }
}
pub(super) fn decode(value: &str) -> Result<Status, StorageError> {
    [
        Status::Pending,
        Status::Running,
        Status::Completed,
        Status::PartiallyCompleted,
        Status::Failed,
        Status::Interrupted,
    ]
    .into_iter()
    .find(|s| encode(*s) == value)
    .ok_or(StorageError::InvalidData)
}
pub(super) fn counter(n: BigDecimal) -> Result<u64, StorageError> {
    n.to_u64().ok_or(StorageError::InvalidData)
}
impl TryFrom<Row> for Operation {
    type Error = StorageError;
    fn try_from(r: Row) -> Result<Self, Self::Error> {
        Ok(Self {
            launch: Launch {
                id: OperationId(r.operation_id),
                request: RequestId(r.request_id),
                registry: RegistryVersion(r.registry_version),
                message_id: r.message_id,
                created_at: r.created_at,
            },
            expires_at: r.expires_at,
            command_published_at: r.command_published_at,
            snapshot: Snapshot {
                status: decode(&r.status)?,
                revision: counter(r.revision)?,
                observed_at: r.observed_at,
                started_at: r.started_at,
                finished_at: r.finished_at,
                processed: counter(r.processed)?,
                total: r.total.map(counter).transpose()?,
                details: r
                    .details_type
                    .zip(r.details_value)
                    .map(|(type_url, value)| Details { type_url, value }),
                error: r
                    .error_code
                    .zip(r.error_message)
                    .map(|(code, message)| Failure { code, message }),
            },
        })
    }
}
