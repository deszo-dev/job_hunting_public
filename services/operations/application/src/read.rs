//! Сценарии чтения статуса, активной операции и истории запусков.
use crate::{Clock, ReadOperations, StorageError};
use chrono::DateTime;
use operations_domain::{Cursor, Operation, OperationId};
use std::fmt;
use uuid::Uuid;

pub const DEFAULT_PAGE_SIZE: u32 = 20;
pub const MAX_PAGE_SIZE: u32 = 100;
const MAX_PAGE_TOKEN_BYTES: usize = 128;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OperationView {
    pub operation: Operation,
    pub is_stale: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OperationsPage {
    pub operations: Vec<OperationView>,
    pub next_page_token: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadError {
    InvalidOperationId,
    InvalidPageToken,
    NotFound,
    Unavailable,
    Internal,
}

impl fmt::Display for ReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let message = match self {
            Self::InvalidOperationId => "invalid operation_id",
            Self::InvalidPageToken => "invalid page_token",
            Self::NotFound => "operation not found",
            Self::Unavailable => "operations storage unavailable",
            Self::Internal => "internal operations error",
        };
        f.write_str(message)
    }
}

impl std::error::Error for ReadError {}

fn map_storage_error(err: StorageError) -> ReadError {
    match err {
        StorageError::NotFound => ReadError::NotFound,
        StorageError::Unavailable => ReadError::Unavailable,
        StorageError::InvalidData => ReadError::Internal,
    }
}

pub fn effective_page_size(requested: u32) -> u32 {
    if requested == 0 {
        DEFAULT_PAGE_SIZE
    } else {
        requested.min(MAX_PAGE_SIZE)
    }
}

pub fn encode_page_token(cursor: Cursor) -> String {
    let (at, id) = cursor;
    format!(
        "v1.{}.{:09}.{}",
        at.timestamp(),
        at.timestamp_subsec_nanos(),
        id.0
    )
}

pub fn decode_page_token(raw: &str) -> Result<Option<Cursor>, ReadError> {
    if raw.is_empty() {
        return Ok(None);
    }
    if raw.len() > MAX_PAGE_TOKEN_BYTES {
        return Err(ReadError::InvalidPageToken);
    }
    let mut parts = raw.split('.');
    let version = parts.next().ok_or(ReadError::InvalidPageToken)?;
    let secs_raw = parts.next().ok_or(ReadError::InvalidPageToken)?;
    let nanos_raw = parts.next().ok_or(ReadError::InvalidPageToken)?;
    let id_raw = parts.next().ok_or(ReadError::InvalidPageToken)?;
    if parts.next().is_some() || version != "v1" {
        return Err(ReadError::InvalidPageToken);
    }
    let secs: i64 = secs_raw.parse().map_err(|_| ReadError::InvalidPageToken)?;
    let nanos: u32 = nanos_raw.parse().map_err(|_| ReadError::InvalidPageToken)?;
    if nanos >= 1_000_000_000 {
        return Err(ReadError::InvalidPageToken);
    }
    let uuid = Uuid::parse_str(id_raw).map_err(|_| ReadError::InvalidPageToken)?;
    let at = DateTime::from_timestamp(secs, nanos).ok_or(ReadError::InvalidPageToken)?;
    let cursor = (at, OperationId(uuid));
    if encode_page_token(cursor) != raw {
        return Err(ReadError::InvalidPageToken);
    }
    Ok(Some(cursor))
}

pub struct OperationQueries<R, C> {
    store: R,
    clock: C,
}

impl<R, C> OperationQueries<R, C>
where
    R: ReadOperations,
    C: Clock,
{
    pub fn new(store: R, clock: C) -> Self {
        Self { store, clock }
    }

    pub async fn get(&self, id: OperationId) -> Result<OperationView, ReadError> {
        let operation = self
            .store
            .get(id)
            .await
            .map_err(map_storage_error)?
            .ok_or(ReadError::NotFound)?;
        let is_stale = operation.is_stale(self.clock.now());
        Ok(OperationView {
            operation,
            is_stale,
        })
    }

    pub async fn get_active(&self) -> Result<Option<OperationView>, ReadError> {
        let Some(operation) = self.store.active().await.map_err(map_storage_error)? else {
            return Ok(None);
        };
        let is_stale = operation.is_stale(self.clock.now());
        Ok(Some(OperationView {
            operation,
            is_stale,
        }))
    }

    pub async fn list(
        &self,
        page_size: u32,
        page_token: &str,
    ) -> Result<OperationsPage, ReadError> {
        let before = decode_page_token(page_token)?;
        let limit = effective_page_size(page_size);
        let mut rows = self
            .store
            .history(before, limit + 1)
            .await
            .map_err(map_storage_error)?;
        let has_more = rows.len() > limit as usize;
        rows.truncate(limit as usize);
        let next_page_token = has_more
            .then(|| rows.last().map(|op| encode_page_token(op.cursor())))
            .flatten();
        let now = self.clock.now();
        let operations = rows
            .into_iter()
            .map(|operation| OperationView {
                is_stale: operation.is_stale(now),
                operation,
            })
            .collect();
        Ok(OperationsPage {
            operations,
            next_page_token,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Stored;
    use chrono::Duration;
    use operations_domain::Timestamp;
    use operations_domain::{
        Details, Failure, Launch, RegistryVersion, RequestId, STALE_AFTER, Snapshot, Status,
    };
    use std::{
        future::Future,
        sync::{Arc, Mutex},
    };

    #[derive(Clone, Default)]
    struct FakeStore {
        items: Arc<Mutex<Vec<Operation>>>,
        error: Arc<Mutex<Option<StorageError>>>,
    }

    impl FakeStore {
        fn with_items(items: Vec<Operation>) -> Self {
            Self {
                items: Arc::new(Mutex::new(items)),
                error: Arc::new(Mutex::new(None)),
            }
        }

        fn with_error(err: StorageError) -> Self {
            Self {
                items: Arc::new(Mutex::new(Vec::new())),
                error: Arc::new(Mutex::new(Some(err))),
            }
        }

        fn replace(&self, op: Operation) -> Stored<()> {
            let mut items = self.items.lock().map_err(|_| StorageError::Unavailable)?;
            if let Some(existing) = items.iter_mut().find(|item| item.launch.id == op.launch.id) {
                *existing = op;
            } else {
                items.push(op);
            }
            Ok(())
        }

        fn check_err(&self) -> Stored<()> {
            if let Some(err) = *self.error.lock().map_err(|_| StorageError::Unavailable)? {
                return Err(err);
            }
            Ok(())
        }
    }

    impl ReadOperations for FakeStore {
        fn get(&self, id: OperationId) -> impl Future<Output = Stored<Option<Operation>>> + Send {
            let result = self.check_err().and_then(|()| {
                let items = self.items.lock().map_err(|_| StorageError::Unavailable)?;
                Ok(items.iter().find(|op| op.launch.id == id).cloned())
            });
            async move { result }
        }

        fn by_request(
            &self,
            request: &RequestId,
        ) -> impl Future<Output = Stored<Option<Operation>>> + Send {
            let key = request.clone();
            let result = self.check_err().and_then(|()| {
                let items = self.items.lock().map_err(|_| StorageError::Unavailable)?;
                Ok(items.iter().find(|op| op.launch.request == key).cloned())
            });
            async move { result }
        }

        fn active(&self) -> impl Future<Output = Stored<Option<Operation>>> + Send {
            let result = self.check_err().and_then(|()| {
                let items = self.items.lock().map_err(|_| StorageError::Unavailable)?;
                Ok(items
                    .iter()
                    .find(|op| !op.snapshot.status.is_final())
                    .cloned())
            });
            async move { result }
        }

        fn history(
            &self,
            before: Option<Cursor>,
            limit: u32,
        ) -> impl Future<Output = Stored<Vec<Operation>>> + Send {
            let result = self.check_err().and_then(|()| {
                let mut items = self
                    .items
                    .lock()
                    .map_err(|_| StorageError::Unavailable)?
                    .clone();
                items.sort_by(|a, b| {
                    b.launch
                        .created_at
                        .cmp(&a.launch.created_at)
                        .then_with(|| b.launch.id.0.cmp(&a.launch.id.0))
                });
                let filtered: Vec<Operation> = items
                    .into_iter()
                    .filter(|op| match before {
                        Some((at, id)) => {
                            op.launch.created_at < at
                                || (op.launch.created_at == at && op.launch.id.0 < id.0)
                        }
                        None => true,
                    })
                    .take(limit as usize)
                    .collect();
                Ok(filtered)
            });
            async move { result }
        }
    }

    #[derive(Clone)]
    struct FakeClock(Arc<Mutex<Timestamp>>);

    impl FakeClock {
        fn new(at: Timestamp) -> Self {
            Self(Arc::new(Mutex::new(at)))
        }

        fn set(&self, at: Timestamp) {
            if let Ok(mut guard) = self.0.lock() {
                *guard = at;
            }
        }
    }

    impl Clock for FakeClock {
        fn now(&self) -> Timestamp {
            self.0.lock().map(|g| *g).unwrap_or(Timestamp::UNIX_EPOCH)
        }
    }

    fn op_fixture(
        n: u128,
        created_at: Timestamp,
        status: Status,
        observed_at: Timestamp,
    ) -> Operation {
        Operation {
            launch: Launch {
                id: OperationId(Uuid::from_u128(0x1472e7f0_fae0_438f_a660_000000000000 + n)),
                request: RequestId(format!("req-{n}")),
                registry: RegistryVersion(format!("v{n}")),
                message_id: Uuid::from_u128(0x2472e7f0_fae0_438f_a660_000000000000 + n),
                created_at,
            },
            expires_at: created_at + Duration::hours(24),
            command_published_at: None,
            snapshot: Snapshot {
                status,
                revision: u64::MAX,
                observed_at,
                started_at: (status != Status::Pending).then_some(observed_at),
                finished_at: status.is_final().then_some(observed_at),
                processed: 9_007_199_254_740_993,
                total: None,
                details: Some(Details {
                    type_url: "type.googleapis.com/future.v2.Summary".into(),
                    value: vec![8, 42],
                }),
                error: (status == Status::Failed).then(|| Failure {
                    code: 5,
                    message: "upstream unavailable".into(),
                }),
            },
        }
    }

    fn block_on<F: Future>(future: F) -> F::Output {
        use std::task::{Context, Poll, Waker};
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        let mut pinned = std::pin::pin!(future);
        loop {
            if let Poll::Ready(value) = pinned.as_mut().poll(&mut cx) {
                return value;
            }
        }
    }

    #[test]
    fn get_returns_views_not_found_and_storage_errors() -> Result<(), Box<dyn std::error::Error>> {
        let base = Timestamp::UNIX_EPOCH + Duration::seconds(1_800_000_000);
        let pending = op_fixture(1, base, Status::Pending, base);
        let running = op_fixture(2, base + Duration::seconds(1), Status::Running, base);
        let completed = op_fixture(3, base + Duration::seconds(2), Status::Completed, base);
        let partial = op_fixture(
            4,
            base + Duration::seconds(3),
            Status::PartiallyCompleted,
            base,
        );
        let failed = op_fixture(5, base + Duration::seconds(4), Status::Failed, base);
        let interrupted = op_fixture(6, base + Duration::seconds(5), Status::Interrupted, base);
        let store = FakeStore::with_items(vec![
            pending.clone(),
            running.clone(),
            completed.clone(),
            partial.clone(),
            failed.clone(),
            interrupted.clone(),
        ]);
        let clock = FakeClock::new(base + Duration::days(1));
        let queries = OperationQueries::new(store, clock);

        for op in [&pending, &completed, &partial, &failed, &interrupted] {
            let view = block_on(queries.get(op.launch.id))?;
            assert_eq!(view.operation, *op);
            assert!(!view.is_stale);
        }
        let running_view = block_on(queries.get(running.launch.id))?;
        assert_eq!(running_view.operation, running);
        assert!(running_view.is_stale);
        assert_eq!(
            block_on(queries.get(OperationId(Uuid::nil()))),
            Err(ReadError::NotFound)
        );

        let unavailable = OperationQueries::new(
            FakeStore::with_error(StorageError::Unavailable),
            FakeClock::new(base),
        );
        assert_eq!(
            block_on(unavailable.get(running.launch.id)),
            Err(ReadError::Unavailable)
        );
        let internal = OperationQueries::new(
            FakeStore::with_error(StorageError::InvalidData),
            FakeClock::new(base),
        );
        assert_eq!(
            block_on(internal.get(running.launch.id)),
            Err(ReadError::Internal)
        );
        Ok(())
    }

    #[test]
    fn active_staleness_threshold_and_recovery() -> Result<(), Box<dyn std::error::Error>> {
        let base = Timestamp::UNIX_EPOCH + Duration::seconds(1_800_000_000);
        let empty = OperationQueries::new(FakeStore::default(), FakeClock::new(base));
        assert_eq!(block_on(empty.get_active())?, None);

        let pending = op_fixture(1, base, Status::Pending, base);
        let store = FakeStore::with_items(vec![pending]);
        let clock = FakeClock::new(base + Duration::days(1));
        let queries = OperationQueries::new(store.clone(), clock.clone());
        let view = block_on(queries.get_active())?.ok_or("missing active pending")?;
        assert_eq!(view.operation.snapshot.status, Status::Pending);
        assert!(!view.is_stale);

        let mut running = op_fixture(1, base, Status::Running, base);
        store.replace(running.clone())?;
        clock.set(base + Duration::seconds(119));
        let view = block_on(queries.get_active())?.ok_or("missing active running")?;
        assert_eq!(view.operation.snapshot.status, Status::Running);
        assert!(!view.is_stale);

        clock.set(base + STALE_AFTER);
        let view = block_on(queries.get_active())?.ok_or("missing stale running")?;
        assert_eq!(view.operation.snapshot.status, Status::Running);
        assert!(view.is_stale);

        running.snapshot.observed_at = base + STALE_AFTER;
        store.replace(running)?;
        clock.set(base + STALE_AFTER + Duration::seconds(10));
        let view = block_on(queries.get_active())?.ok_or("missing recovered running")?;
        assert_eq!(view.operation.snapshot.status, Status::Running);
        assert!(!view.is_stale);
        Ok(())
    }

    #[test]
    fn list_ordering_limits_and_pagination() -> Result<(), Box<dyn std::error::Error>> {
        let base = Timestamp::UNIX_EPOCH + Duration::seconds(1_800_000_000);
        let empty = OperationQueries::new(FakeStore::default(), FakeClock::new(base));
        let page = block_on(empty.list(0, ""))?;
        assert!(page.operations.is_empty());
        assert_eq!(page.next_page_token, None);

        // 105 элементов; элементы 101..=105 делят один created_at для проверки tie-breaker по ID.
        let mut items = Vec::new();
        for n in 1..=100_u128 {
            items.push(op_fixture(
                n,
                base + Duration::seconds(n as i64),
                Status::Completed,
                base,
            ));
        }
        let tied_at = base + Duration::seconds(200);
        for n in 101..=105_u128 {
            items.push(op_fixture(n, tied_at, Status::Completed, base));
        }
        let queries = OperationQueries::new(FakeStore::with_items(items), FakeClock::new(base));

        let default_page = block_on(queries.list(0, ""))?;
        assert_eq!(default_page.operations.len(), DEFAULT_PAGE_SIZE as usize);
        assert!(default_page.next_page_token.is_some());
        let first_five_ids: Vec<Uuid> = default_page.operations[..5]
            .iter()
            .map(|v| v.operation.launch.id.0)
            .collect();
        let expected_five: Vec<Uuid> = (101..=105_u128)
            .rev()
            .map(|n| Uuid::from_u128(0x1472e7f0_fae0_438f_a660_000000000000 + n))
            .collect();
        assert_eq!(first_five_ids, expected_five);

        let capped = block_on(queries.list(500, ""))?;
        assert_eq!(capped.operations.len(), MAX_PAGE_SIZE as usize);
        let tail_token = capped.next_page_token.ok_or("missing tail token")?;
        let tail = block_on(queries.list(5, &tail_token))?;
        assert_eq!(tail.operations.len(), 5);
        assert_eq!(tail.next_page_token, None);

        // Проходим все 105 записей страницами по 35 (точное деление без пустой финальной страницы).
        let mut seen = Vec::new();
        let mut token = String::new();
        for page_index in 0..3 {
            let page = block_on(queries.list(35, &token))?;
            assert_eq!(page.operations.len(), 35);
            seen.extend(page.operations.iter().map(|v| v.operation.launch.id.0));
            if page_index < 2 {
                token = page.next_page_token.ok_or("missing next page token")?;
            } else {
                assert_eq!(page.next_page_token, None);
            }
        }
        assert_eq!(seen.len(), 105);
        Ok(())
    }

    #[test]
    fn page_token_validation() -> Result<(), Box<dyn std::error::Error>> {
        let at = Timestamp::UNIX_EPOCH
            + Duration::seconds(1_800_000_000)
            + Duration::nanoseconds(123_000);
        let id = OperationId(Uuid::from_u128(0x1472e7f0_fae0_438f_a660_000000000001));
        let token = encode_page_token((at, id));
        assert_eq!(decode_page_token(&token)?, Some((at, id)));
        assert_eq!(decode_page_token("")?, None);

        let too_long = format!("v1.1.000000000.{}", "a".repeat(MAX_PAGE_TOKEN_BYTES));
        for invalid in [
            "garbage".to_owned(),
            "v2.1.000000000.1472e7f0-fae0-438f-a660-000000000001".to_owned(),
            "v1.+1.000000000.1472e7f0-fae0-438f-a660-000000000001".to_owned(),
            "v1.01.000000000.1472e7f0-fae0-438f-a660-000000000001".to_owned(),
            "v1.1.123.1472e7f0-fae0-438f-a660-000000000001".to_owned(),
            "v1.1.1000000000.1472e7f0-fae0-438f-a660-000000000001".to_owned(),
            "v1.1.-1.1472e7f0-fae0-438f-a660-000000000001".to_owned(),
            "v1.1.000000000.1472E7F0-FAE0-438F-A660-000000000001".to_owned(),
            "v1.1.000000000.1472e7f0fae0438fa660000000000001".to_owned(),
            "v1.1.000000000.1472e7f0-fae0-438f-a660-000000000001.extra".to_owned(),
            "v1.1.000000000.".to_owned(),
            too_long,
        ] {
            assert_eq!(
                decode_page_token(&invalid),
                Err(ReadError::InvalidPageToken),
                "expected invalid token: {invalid}"
            );
        }
        assert_eq!(effective_page_size(0), DEFAULT_PAGE_SIZE);
        assert_eq!(effective_page_size(1), 1);
        assert_eq!(effective_page_size(MAX_PAGE_SIZE), MAX_PAGE_SIZE);
        assert_eq!(effective_page_size(MAX_PAGE_SIZE + 50), MAX_PAGE_SIZE);
        Ok(())
    }
}
