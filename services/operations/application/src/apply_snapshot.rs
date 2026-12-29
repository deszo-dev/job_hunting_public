//! Применение снимка состояния операции от исполнителя telegram/load.
use crate::{StorageError, WriteOperations};
use operations_domain::{OperationId, Snapshot};
use std::fmt;

pub use operations_domain::{EXECUTOR as TELEGRAM_EXECUTOR, OPERATION_TYPE as LOAD_OPERATION_TYPE};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncomingSnapshot {
    pub operation_id: OperationId,
    pub executor: String,
    pub operation_type: String,
    pub snapshot: Snapshot,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotDisposition {
    Applied,
    IgnoredStaleOrFinal,
    IgnoredUnknownOperation,
    RejectedInvalid,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApplySnapshotError {
    StorageUnavailable,
}

impl fmt::Display for ApplySnapshotError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::StorageUnavailable => write!(f, "operations storage unavailable"),
        }
    }
}

impl std::error::Error for ApplySnapshotError {}

#[derive(Clone)]
pub struct ApplySnapshot<W> {
    writer: W,
}

impl<W> ApplySnapshot<W> {
    pub fn new(writer: W) -> Self {
        Self { writer }
    }
}

impl IncomingSnapshot {
    pub fn is_valid(&self) -> bool {
        let incoming = self;
        let snapshot = &incoming.snapshot;
        let details_ok = snapshot
            .details
            .as_ref()
            .is_none_or(|d| !d.type_url.is_empty() && !d.type_url.contains('\0'));
        let error_ok = snapshot
            .error
            .as_ref()
            .is_none_or(|e| !e.message.contains('\0'));
        incoming.executor == TELEGRAM_EXECUTOR
            && incoming.operation_type == LOAD_OPERATION_TYPE
            && snapshot.revision > 0
            && snapshot.status.is_executor_status()
            && snapshot.status.is_final() == snapshot.finished_at.is_some()
            && details_ok
            && error_ok
    }
}
impl<W: WriteOperations> ApplySnapshot<W> {
    pub async fn handle(
        &self,
        incoming: IncomingSnapshot,
    ) -> Result<SnapshotDisposition, ApplySnapshotError> {
        if !incoming.is_valid() {
            return Ok(SnapshotDisposition::RejectedInvalid);
        }
        match self
            .writer
            .apply(incoming.operation_id, incoming.snapshot)
            .await
        {
            Ok(true) => Ok(SnapshotDisposition::Applied),
            Ok(false) => Ok(SnapshotDisposition::IgnoredStaleOrFinal),
            Err(StorageError::NotFound) => Ok(SnapshotDisposition::IgnoredUnknownOperation),
            Err(StorageError::InvalidData) => Ok(SnapshotDisposition::RejectedInvalid),
            Err(StorageError::Unavailable) => Err(ApplySnapshotError::StorageUnavailable),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Creation, Prevented, Stored};
    use chrono::Duration;
    use operations_domain::{Details, Failure, Launch, Operation, RequestId, Status, Timestamp};
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};
    use uuid::Uuid;

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    #[derive(Clone, Default)]
    struct FakeWriter {
        state: Arc<Mutex<FakeState>>,
    }

    #[derive(Default)]
    struct FakeState {
        ops: HashMap<Uuid, Operation>,
        apply_calls: usize,
        fail_with: Option<StorageError>,
    }

    impl FakeWriter {
        fn insert(&self, id: OperationId, status: Status, revision: u64, observed_at: Timestamp) {
            let op = Operation {
                launch: Launch {
                    id,
                    request: RequestId("req-1".into()),
                    registry: operations_domain::RegistryVersion("v1".into()),
                    message_id: Uuid::from_u128(0x1472e7f0_fae0_438f_a660_000000000001),
                    created_at: observed_at,
                },
                expires_at: observed_at + Duration::hours(24),
                command_published_at: None,
                snapshot: Snapshot {
                    status,
                    revision,
                    observed_at,
                    started_at: None,
                    finished_at: status.is_final().then_some(observed_at),
                    processed: 0,
                    total: None,
                    details: None,
                    error: None,
                },
            };
            if let Ok(mut state) = self.state.lock() {
                state.ops.insert(id.0, op);
            }
        }

        fn set_error(&self, error: StorageError) {
            if let Ok(mut state) = self.state.lock() {
                state.fail_with = Some(error);
            }
        }

        fn apply_calls(&self) -> usize {
            self.state.lock().map(|s| s.apply_calls).unwrap_or(0)
        }

        fn get(&self, id: OperationId) -> Option<Operation> {
            self.state.lock().ok()?.ops.get(&id.0).cloned()
        }
    }

    impl WriteOperations for FakeWriter {
        async fn create(&self, launch: Launch) -> Stored<Creation> {
            Ok(Creation::Created(launch.id))
        }

        async fn mark_published(&self, _id: OperationId, _at: Timestamp) -> Stored<()> {
            Ok(())
        }

        async fn apply(&self, id: OperationId, snapshot: Snapshot) -> Stored<bool> {
            let mut state = self.state.lock().map_err(|_| StorageError::Unavailable)?;
            state.apply_calls += 1;
            if let Some(error) = state.fail_with {
                return Err(error);
            }
            let op = state.ops.get_mut(&id.0).ok_or(StorageError::NotFound)?;
            if !snapshot.status.is_executor_status()
                || snapshot.status.is_final() != snapshot.finished_at.is_some()
            {
                return Err(StorageError::InvalidData);
            }
            if !op
                .snapshot
                .status
                .accepts(op.snapshot.revision, snapshot.status, snapshot.revision)
            {
                return Ok(false);
            }
            op.snapshot = snapshot;
            Ok(true)
        }

        async fn interrupt(
            &self,
            id: OperationId,
            confirmation: Prevented,
            at: Timestamp,
        ) -> Stored<bool> {
            if confirmation.0 != id {
                return Err(StorageError::InvalidData);
            }
            let mut state = self.state.lock().map_err(|_| StorageError::Unavailable)?;
            let op = state.ops.get_mut(&id.0).ok_or(StorageError::NotFound)?;
            if op.snapshot.status.is_final() {
                return Ok(false);
            }
            op.snapshot.status = Status::Interrupted;
            op.snapshot.finished_at = Some(at);
            op.snapshot.observed_at = at;
            Ok(true)
        }
    }

    fn op_id(n: u128) -> OperationId {
        OperationId(Uuid::from_u128(n))
    }

    fn snap(status: Status, revision: u64, observed_secs: i64, processed: u64) -> Snapshot {
        let observed_at = Timestamp::UNIX_EPOCH + Duration::seconds(observed_secs);
        Snapshot {
            status,
            revision,
            observed_at,
            started_at: Some(Timestamp::UNIX_EPOCH + Duration::seconds(1)),
            finished_at: status.is_final().then_some(observed_at),
            processed,
            total: Some(10),
            details: None,
            error: None,
        }
    }

    fn incoming(id: OperationId, snapshot: Snapshot) -> IncomingSnapshot {
        IncomingSnapshot {
            operation_id: id,
            executor: TELEGRAM_EXECUTOR.into(),
            operation_type: LOAD_OPERATION_TYPE.into(),
            snapshot,
        }
    }

    #[tokio::test]
    async fn applies_newer_and_skipped_revisions() -> TestResult {
        let id = op_id(1);
        let writer = FakeWriter::default();
        writer.insert(id, Status::Pending, 0, Timestamp::UNIX_EPOCH);
        let use_case = ApplySnapshot::new(writer.clone());

        let s1 = snap(Status::Running, 1, 10, 2);
        assert_eq!(
            use_case.handle(incoming(id, s1.clone())).await?,
            SnapshotDisposition::Applied
        );
        assert_eq!(writer.get(id).ok_or("missing")?.snapshot, s1);

        let s4 = snap(Status::Running, 4, 20, 7);
        assert_eq!(
            use_case.handle(incoming(id, s4.clone())).await?,
            SnapshotDisposition::Applied
        );
        assert_eq!(writer.get(id).ok_or("missing")?.snapshot, s4);
        Ok(())
    }

    #[tokio::test]
    async fn applies_final_without_intermediate_running() -> TestResult {
        for (n, final_status) in [
            (1, Status::Completed),
            (2, Status::PartiallyCompleted),
            (3, Status::Failed),
            (4, Status::Interrupted),
        ] {
            let id = op_id(n);
            let writer = FakeWriter::default();
            writer.insert(id, Status::Pending, 0, Timestamp::UNIX_EPOCH);
            let use_case = ApplySnapshot::new(writer.clone());

            let terminal = snap(final_status, 1, 30, 5);
            assert_eq!(
                use_case.handle(incoming(id, terminal.clone())).await?,
                SnapshotDisposition::Applied
            );
            assert_eq!(writer.get(id).ok_or("missing")?.snapshot, terminal);
        }
        Ok(())
    }

    #[tokio::test]
    async fn ignores_duplicate_and_out_of_order_without_refreshing_time() -> TestResult {
        let id = op_id(1);
        let writer = FakeWriter::default();
        writer.insert(id, Status::Pending, 0, Timestamp::UNIX_EPOCH);
        let use_case = ApplySnapshot::new(writer.clone());

        let rev4 = snap(Status::Running, 4, 100, 6);
        assert_eq!(
            use_case.handle(incoming(id, rev4.clone())).await?,
            SnapshotDisposition::Applied
        );

        let dup = snap(Status::Running, 4, 500, 99);
        assert_eq!(
            use_case.handle(incoming(id, dup)).await?,
            SnapshotDisposition::IgnoredStaleOrFinal
        );
        assert_eq!(writer.get(id).ok_or("missing")?.snapshot, rev4);

        let older = snap(Status::Running, 2, 600, 1);
        assert_eq!(
            use_case.handle(incoming(id, older)).await?,
            SnapshotDisposition::IgnoredStaleOrFinal
        );
        assert_eq!(writer.get(id).ok_or("missing")?.snapshot, rev4);
        Ok(())
    }

    #[tokio::test]
    async fn ignores_late_snapshots_after_completed_and_interrupted() -> TestResult {
        let completed = op_id(1);
        let interrupted = op_id(2);
        let writer = FakeWriter::default();
        let t0 = Timestamp::UNIX_EPOCH;
        writer.insert(completed, Status::Completed, 3, t0 + Duration::seconds(30));
        writer.insert(
            interrupted,
            Status::Interrupted,
            2,
            t0 + Duration::seconds(40),
        );
        let use_case = ApplySnapshot::new(writer.clone());

        let before_completed = writer.get(completed).ok_or("missing")?.snapshot;
        assert_eq!(
            use_case
                .handle(incoming(completed, snap(Status::Failed, u64::MAX, 999, 10)))
                .await?,
            SnapshotDisposition::IgnoredStaleOrFinal
        );
        assert_eq!(
            writer.get(completed).ok_or("missing")?.snapshot,
            before_completed
        );

        let before_interrupted = writer.get(interrupted).ok_or("missing")?.snapshot;
        assert_eq!(
            use_case
                .handle(incoming(
                    interrupted,
                    snap(Status::Completed, u64::MAX, 999, 10)
                ))
                .await?,
            SnapshotDisposition::IgnoredStaleOrFinal
        );
        assert_eq!(
            writer.get(interrupted).ok_or("missing")?.snapshot,
            before_interrupted
        );
        Ok(())
    }

    #[tokio::test]
    async fn ignores_unknown_operation() -> TestResult {
        let writer = FakeWriter::default();
        let use_case = ApplySnapshot::new(writer);
        assert_eq!(
            use_case
                .handle(incoming(op_id(99), snap(Status::Running, 1, 10, 1)))
                .await?,
            SnapshotDisposition::IgnoredUnknownOperation
        );
        Ok(())
    }

    #[tokio::test]
    async fn preserves_unknown_details_bytes() -> TestResult {
        let id = op_id(1);
        let writer = FakeWriter::default();
        writer.insert(id, Status::Pending, 0, Timestamp::UNIX_EPOCH);
        let use_case = ApplySnapshot::new(writer.clone());

        let mut snapshot = snap(Status::Running, 1, 15, u64::MAX);
        snapshot.total = None;
        snapshot.details = Some(Details {
            type_url: "type.googleapis.com/future.v1.UnknownSummary".into(),
            value: vec![0x00, 0x08, 0x2a, 0xff],
        });
        assert_eq!(
            use_case.handle(incoming(id, snapshot.clone())).await?,
            SnapshotDisposition::Applied
        );
        assert_eq!(writer.get(id).ok_or("missing")?.snapshot, snapshot);
        Ok(())
    }

    #[tokio::test]
    async fn rejects_invalid_snapshots_without_calling_writer() -> TestResult {
        let id = op_id(1);
        let writer = FakeWriter::default();
        writer.insert(id, Status::Pending, 0, Timestamp::UNIX_EPOCH);
        let use_case = ApplySnapshot::new(writer.clone());

        let mut cases = Vec::new();
        cases.push(incoming(id, snap(Status::Running, 0, 10, 1)));
        cases.push(incoming(id, snap(Status::Pending, 1, 10, 1)));
        cases.push(incoming(id, snap(Status::Interrupted, 0, 10, 1)));

        let mut interrupted_without_finish = snap(Status::Interrupted, 1, 10, 1);
        interrupted_without_finish.finished_at = None;
        cases.push(incoming(id, interrupted_without_finish));

        let mut running_with_finish = snap(Status::Running, 1, 10, 1);
        running_with_finish.finished_at = Some(running_with_finish.observed_at);
        cases.push(incoming(id, running_with_finish));

        let mut completed_without_finish = snap(Status::Completed, 1, 10, 1);
        completed_without_finish.finished_at = None;
        cases.push(incoming(id, completed_without_finish));

        let mut bad_executor = incoming(id, snap(Status::Running, 1, 10, 1));
        bad_executor.executor = "other".into();
        cases.push(bad_executor);

        let mut bad_type = incoming(id, snap(Status::Running, 1, 10, 1));
        bad_type.operation_type = "sync".into();
        cases.push(bad_type);

        let mut empty_type_url = snap(Status::Running, 1, 10, 1);
        empty_type_url.details = Some(Details {
            type_url: String::new(),
            value: vec![1],
        });
        cases.push(incoming(id, empty_type_url));

        let mut nul_type_url = snap(Status::Running, 1, 10, 1);
        nul_type_url.details = Some(Details {
            type_url: "bad\0url".into(),
            value: vec![1],
        });
        cases.push(incoming(id, nul_type_url));

        let mut nul_error_msg = snap(Status::Running, 1, 10, 1);
        nul_error_msg.error = Some(Failure {
            code: 4,
            message: "bad\0msg".into(),
        });
        cases.push(incoming(id, nul_error_msg));

        for invalid in cases {
            assert_eq!(
                use_case.handle(invalid).await?,
                SnapshotDisposition::RejectedInvalid
            );
        }
        assert_eq!(writer.apply_calls(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn maps_storage_errors() -> TestResult {
        let id = op_id(1);
        let writer = FakeWriter::default();
        writer.insert(id, Status::Pending, 0, Timestamp::UNIX_EPOCH);
        let use_case = ApplySnapshot::new(writer.clone());

        writer.set_error(StorageError::Unavailable);
        assert_eq!(
            use_case
                .handle(incoming(id, snap(Status::Running, 1, 10, 1)))
                .await,
            Err(ApplySnapshotError::StorageUnavailable)
        );

        writer.set_error(StorageError::InvalidData);
        assert_eq!(
            use_case
                .handle(incoming(id, snap(Status::Running, 1, 10, 1)))
                .await?,
            SnapshotDisposition::RejectedInvalid
        );
        Ok(())
    }

    #[tokio::test]
    async fn applies_executor_interrupted_from_running_and_blocks_rollback_and_resume() -> TestResult
    {
        let id = op_id(10);
        let writer = FakeWriter::default();
        writer.insert(id, Status::Pending, 0, Timestamp::UNIX_EPOCH);
        let use_case = ApplySnapshot::new(writer.clone());

        let running = snap(Status::Running, 2, 10, 3);
        assert_eq!(
            use_case.handle(incoming(id, running.clone())).await?,
            SnapshotDisposition::Applied
        );

        // Stale or duplicate revision INTERRUPTED must be ignored.
        assert_eq!(
            use_case
                .handle(incoming(id, snap(Status::Interrupted, 2, 20, 3)))
                .await?,
            SnapshotDisposition::IgnoredStaleOrFinal
        );
        assert_eq!(
            use_case
                .handle(incoming(id, snap(Status::Interrupted, 1, 20, 3)))
                .await?,
            SnapshotDisposition::IgnoredStaleOrFinal
        );
        assert_eq!(writer.get(id).ok_or("missing")?.snapshot, running);

        // Fresh final INTERRUPTED with finished_at is applied.
        let interrupted = snap(Status::Interrupted, 3, 30, 3);
        assert_eq!(
            use_case.handle(incoming(id, interrupted.clone())).await?,
            SnapshotDisposition::Applied
        );
        assert_eq!(writer.get(id).ok_or("missing")?.snapshot, interrupted);

        // Terminal INTERRUPTED cannot resume or transition to any other status.
        for (rev, next) in [
            (4, Status::Running),
            (5, Status::Completed),
            (6, Status::PartiallyCompleted),
            (7, Status::Failed),
            (u64::MAX, Status::Interrupted),
        ] {
            assert_eq!(
                use_case
                    .handle(incoming(id, snap(next, rev, 60, 10)))
                    .await?,
                SnapshotDisposition::IgnoredStaleOrFinal
            );
        }
        assert!(
            !writer
                .interrupt(
                    id,
                    Prevented(id),
                    Timestamp::UNIX_EPOCH + Duration::seconds(90)
                )
                .await?
        );
        assert_eq!(writer.get(id).ok_or("missing")?.snapshot, interrupted);

        // Unknown operation INTERRUPTED is ignored.
        assert_eq!(
            use_case
                .handle(incoming(op_id(999), snap(Status::Interrupted, 1, 10, 0)))
                .await?,
            SnapshotDisposition::IgnoredUnknownOperation
        );
        Ok(())
    }

    #[tokio::test]
    async fn manual_interrupt_requires_matching_prevented_and_blocks_later_snapshots() -> TestResult
    {
        let id = op_id(11);
        let other = op_id(12);
        let writer = FakeWriter::default();
        writer.insert(id, Status::Running, 1, Timestamp::UNIX_EPOCH);
        let t_int = Timestamp::UNIX_EPOCH + Duration::minutes(3);

        assert_eq!(
            writer.interrupt(id, Prevented(other), t_int).await,
            Err(StorageError::InvalidData)
        );
        assert!(writer.interrupt(id, Prevented(id), t_int).await?);

        let before = writer.get(id).ok_or("missing")?.snapshot;
        let use_case = ApplySnapshot::new(writer.clone());
        for next in [Status::Running, Status::Completed, Status::Interrupted] {
            assert_eq!(
                use_case.handle(incoming(id, snap(next, 2, 200, 1))).await?,
                SnapshotDisposition::IgnoredStaleOrFinal
            );
        }
        assert_eq!(writer.get(id).ok_or("missing")?.snapshot, before);
        Ok(())
    }
}
