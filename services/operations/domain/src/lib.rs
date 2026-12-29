//! Состояние выгрузки telegram/load. Срок принятия не ограничивает исполнение.
use chrono::{DateTime, Duration, Utc};
use uuid::Uuid;
pub type Timestamp = DateTime<Utc>;

pub const EXECUTOR: &str = "telegram";
pub const OPERATION_TYPE: &str = "load";
pub const STALE_AFTER: Duration = Duration::minutes(2);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OperationId(pub Uuid);
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestId(pub String);

impl RequestId {
    /// Ограничение в байтах UTF-8 с запасом для уникального индекса PostgreSQL.
    pub const MAX_BYTES: usize = 2048;

    pub fn is_valid(&self) -> bool {
        (1..=Self::MAX_BYTES).contains(&self.0.len())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegistryVersion(pub String);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    Pending,
    Running,
    Completed,
    PartiallyCompleted,
    Failed,
    Interrupted,
}

impl Status {
    pub fn is_final(self) -> bool {
        !matches!(self, Self::Pending | Self::Running)
    }
    /// Самодостаточный итог может прийти раньше RUNNING.
    pub fn accepts(self, current: u64, next: Self, revision: u64) -> bool {
        !self.is_final() && next.is_executor_status() && revision > current
    }
    pub fn is_executor_status(self) -> bool {
        !matches!(self, Self::Pending)
    }
    pub fn is_stale(self, observed: Timestamp, now: Timestamp) -> bool {
        self == Self::Running && now - observed >= STALE_AFTER
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Launch {
    pub id: OperationId,
    pub request: RequestId,
    pub registry: RegistryVersion,
    pub message_id: Uuid,
    pub created_at: Timestamp,
}

impl Launch {
    pub fn is_valid(&self) -> bool {
        self.request.is_valid()
            && !self.registry.0.is_empty()
            && self.message_id.get_version_num() == 4
            && self.message_id.get_variant() == uuid::Variant::RFC4122
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Details {
    pub type_url: String,
    pub value: Vec<u8>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Failure {
    pub code: i32,
    pub message: String,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Snapshot {
    pub status: Status,
    pub revision: u64,
    pub observed_at: Timestamp,
    pub started_at: Option<Timestamp>,
    pub finished_at: Option<Timestamp>,
    pub processed: u64,
    pub total: Option<u64>,
    pub details: Option<Details>,
    pub error: Option<Failure>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Operation {
    pub launch: Launch,
    pub expires_at: Timestamp,
    pub command_published_at: Option<Timestamp>,
    pub snapshot: Snapshot,
}
pub type Cursor = (Timestamp, OperationId);
impl Operation {
    pub fn needs_publish(&self, now: Timestamp) -> bool {
        self.snapshot.status == Status::Pending
            && self.command_published_at.is_none()
            && now < self.expires_at
    }
    pub fn cursor(&self) -> Cursor {
        (self.launch.created_at, self.launch.id)
    }
    pub fn is_stale(&self, now: Timestamp) -> bool {
        self.snapshot
            .status
            .is_stale(self.snapshot.observed_at, now)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn transitions_and_freshness() {
        use Status::*;
        let finals = [Completed, PartiallyCompleted, Failed, Interrupted];
        assert!(!Pending.is_executor_status());
        for status in [Running, Completed, PartiallyCompleted, Failed, Interrupted] {
            assert!(status.is_executor_status());
        }
        for from in [Pending, Running] {
            assert!(from.accepts(0, Running, 1));
            for to in finals {
                assert!(from.accepts(1, to, 3));
                assert!(!from.accepts(2, to, 2));
                assert!(!from.accepts(2, to, 1));
            }
            assert!(!from.accepts(1, Pending, 2));
            assert!(!from.accepts(2, Running, 2));
            assert!(!from.accepts(2, Completed, 1));
        }
        for from in finals {
            for to in [
                Pending,
                Running,
                Completed,
                PartiallyCompleted,
                Failed,
                Interrupted,
            ] {
                assert!(!from.accepts(2, to, 3));
            }
        }
        let at = Timestamp::UNIX_EPOCH;
        assert!(!Running.is_stale(at, at - Duration::seconds(10)));
        assert!(!Running.is_stale(at, at + Duration::seconds(119)));
        assert!(Running.is_stale(at, at + Duration::minutes(2)));
        for status in [Pending, Completed, PartiallyCompleted, Failed, Interrupted] {
            assert!(!status.is_stale(at, at + Duration::days(1)));
        }
        let op = Operation {
            launch: Launch {
                id: OperationId(Uuid::nil()),
                request: RequestId("req-1".into()),
                registry: RegistryVersion("v1".into()),
                message_id: Uuid::from_u128(0x1472e7f0_fae0_438f_a660_000000000001),
                created_at: at,
            },
            expires_at: at + Duration::hours(24),
            command_published_at: None,
            snapshot: Snapshot {
                status: Running,
                revision: 1,
                observed_at: at,
                started_at: Some(at),
                finished_at: None,
                processed: 0,
                total: None,
                details: None,
                error: None,
            },
        };
        assert!(!op.is_stale(at - Duration::seconds(5)));
        assert!(!op.is_stale(at + Duration::seconds(119)));
        assert!(op.is_stale(at + STALE_AFTER));
        for status in [Pending, Completed, PartiallyCompleted, Failed, Interrupted] {
            let mut other = op.clone();
            other.snapshot.status = status;
            assert!(!other.is_stale(at + Duration::days(1)));
        }
    }
    #[test]
    fn needs_publish_respects_status_ack_and_expiry() {
        let created = Timestamp::UNIX_EPOCH;
        let base = Operation {
            launch: Launch {
                id: OperationId(Uuid::from_u128(1)),
                request: RequestId("req-1".into()),
                registry: RegistryVersion("v1".into()),
                message_id: Uuid::from_u128(0x1472e7f0_fae0_438f_a660_000000000001),
                created_at: created,
            },
            expires_at: created + Duration::hours(24),
            command_published_at: None,
            snapshot: Snapshot {
                status: Status::Pending,
                revision: 0,
                observed_at: created,
                started_at: None,
                finished_at: None,
                processed: 0,
                total: None,
                details: None,
                error: None,
            },
        };
        assert!(base.needs_publish(created));
        assert!(base.needs_publish(base.expires_at - Duration::microseconds(1)));
        assert!(!base.needs_publish(base.expires_at));
        assert!(!base.needs_publish(base.expires_at + Duration::seconds(1)));

        let mut published = base.clone();
        published.command_published_at = Some(created + Duration::seconds(1));
        assert!(!published.needs_publish(created + Duration::seconds(2)));

        for status in [
            Status::Running,
            Status::Completed,
            Status::PartiallyCompleted,
            Status::Failed,
            Status::Interrupted,
        ] {
            let mut other = base.clone();
            other.snapshot.status = status;
            assert!(!other.needs_publish(created));
        }
    }
}
