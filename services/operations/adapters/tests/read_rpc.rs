use chrono::Duration;
use contracts::{
    common::v1::{ErrorCode, OperationId as PbOperationId},
    operations::v1::{
        GetActiveOperationRequest, GetActiveOperationResponse, GetOperationRequest,
        GetOperationResponse, ListOperationsRequest, ListOperationsResponse, OperationStatus,
    },
    telegram::v1::LoadSummary,
};
use operations_adapters::inbound::read::{
    ReadHandlers, SUBJECT_GET, SUBJECT_GET_ACTIVE, SUBJECT_LIST, handle_get_active_payload,
    handle_get_payload, handle_list_payload,
};
use operations_application::{
    Clock, DEFAULT_PAGE_SIZE, MAX_PAGE_SIZE, OperationQueries, ReadOperations, StorageError,
    Stored, SystemClock,
};
use operations_domain::{
    Cursor, Details, EXECUTOR, Failure, Launch, OPERATION_TYPE, Operation, OperationId,
    RegistryVersion, RequestId, STALE_AFTER, Snapshot, Status, Timestamp,
};
use prost::Message;
use std::{
    future::Future,
    path::Path,
    sync::{Arc, Mutex},
};
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error + Send + Sync>>;

const SECRET_MARKER: &str = "secret-token-40";
const SIGNED_URL_MARKER: &str = "https://s3.invalid/file?X-Amz-Signature=secret-sig";
const MESSAGE_BODY_MARKER: &str = "private-telegram-message-body";

#[derive(Clone, Default)]
struct MemStore {
    items: Arc<Mutex<Vec<Operation>>>,
    error: Arc<Mutex<Option<StorageError>>>,
}

impl MemStore {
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

impl ReadOperations for MemStore {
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
struct FixedClock(Arc<Mutex<Timestamp>>);

impl FixedClock {
    fn new(at: Timestamp) -> Self {
        Self(Arc::new(Mutex::new(at)))
    }

    fn set(&self, at: Timestamp) {
        if let Ok(mut guard) = self.0.lock() {
            *guard = at;
        }
    }
}

impl Clock for FixedClock {
    fn now(&self) -> Timestamp {
        self.0.lock().map(|g| *g).unwrap_or(Timestamp::UNIX_EPOCH)
    }
}

fn fixture_fields() -> Result<(Uuid, u64, String, String), Box<dyn std::error::Error + Send + Sync>>
{
    let mut lines = include_str!("../../../../tests/contracts/operation.txt").lines();
    let id = Uuid::parse_str(lines.next().ok_or("missing id")?)?;
    let count: u64 = lines.next().ok_or("missing count")?.parse()?;
    let version = lines.next().ok_or("missing registry version")?.to_owned();
    let type_url = lines.next().ok_or("missing type url")?.to_owned();
    Ok((id, count, version, type_url))
}

fn make_launch(
    n: u128,
    id: Uuid,
    request_key: &str,
    registry: &str,
    created_at: Timestamp,
) -> Launch {
    Launch {
        id: OperationId(id),
        request: RequestId(request_key.into()),
        registry: RegistryVersion(registry.into()),
        message_id: Uuid::from_u128(0x2472e7f0_fae0_438f_a660_000000000000 + n),
        created_at,
    }
}

fn make_load_summary(count: u64) -> LoadSummary {
    LoadSummary {
        channels_with_data: 10,
        channels_empty: 2,
        channels_partial: 3,
        channels_failed: 1,
        messages_received: count,
        messages_created: 100,
        messages_updated: 20,
        messages_unchanged: 30,
        messages_failed: 4,
        attachments_saved: 5,
        attachments_failed: 6,
        attachments_bytes: count,
        messages_outcome_unknown: 7,
    }
}

fn assert_no_markers(bytes: &[u8]) {
    for marker in [SECRET_MARKER, SIGNED_URL_MARKER, MESSAGE_BODY_MARKER] {
        assert!(
            !bytes.windows(marker.len()).any(|w| w == marker.as_bytes()),
            "unexpected marker leaked into payload: {marker}"
        );
    }
}

#[tokio::test]
async fn contract_fixture_unknown_any_and_max_revision() -> TestResult {
    let (id, count, version, type_url) = fixture_fields()?;
    let observed = Timestamp::UNIX_EPOCH + Duration::seconds(1_800_000_000);
    let op = Operation {
        launch: make_launch(1, id, SECRET_MARKER, &version, observed),
        expires_at: observed + Duration::hours(24),
        command_published_at: Some(observed + Duration::seconds(1)),
        snapshot: Snapshot {
            status: Status::Running,
            revision: u64::MAX,
            observed_at: observed,
            started_at: Some(observed),
            finished_at: None,
            processed: count,
            total: None,
            details: Some(Details {
                type_url: type_url.clone(),
                value: vec![8, 42],
            }),
            error: None,
        },
    };
    let queries = OperationQueries::new(
        MemStore::with_items(vec![op]),
        FixedClock::new(observed + STALE_AFTER),
    );
    let req = GetOperationRequest {
        operation_id: Some(PbOperationId {
            value: id.to_string(),
        }),
    };
    let got = handle_get_payload(&queries, &req.encode_to_vec()).await;
    assert_no_markers(&got.encode_to_vec());
    assert!(got.error.is_none());
    assert_eq!(got.processed_sources, count);
    assert_eq!(
        got.operation_id.as_ref().map(|v| v.value.as_str()),
        Some(id.to_string().as_str())
    );
    let pb_op = got.operation.ok_or("missing operation")?;
    assert!(pb_op.is_stale);
    assert_eq!(
        pb_op.registry_version.as_ref().map(|v| v.value.as_str()),
        Some(version.as_str())
    );
    let snap = pb_op.snapshot.ok_or("missing snapshot")?;
    assert_eq!(snap.operation_id, got.operation_id);
    assert_eq!(snap.processed, got.processed_sources);
    assert_eq!(snap.executor, EXECUTOR);
    assert_eq!(snap.operation_type, OPERATION_TYPE);
    assert_eq!(snap.revision, u64::MAX);
    assert_eq!(snap.total, None);
    assert_eq!(snap.status, OperationStatus::Running as i32);
    assert_eq!(
        snap.details
            .as_ref()
            .map(|d| (d.type_url.as_str(), d.value.as_slice())),
        Some((type_url.as_str(), &[8, 42][..]))
    );

    let active =
        handle_get_active_payload(&queries, &GetActiveOperationRequest {}.encode_to_vec()).await;
    assert!(active.error.is_none());
    let active_op = active.operation.ok_or("missing active operation")?;
    assert!(active_op.is_stale);
    assert_eq!(
        active_op
            .registry_version
            .as_ref()
            .map(|v| v.value.as_str()),
        Some(version.as_str())
    );
    assert_eq!(active_op.snapshot.as_ref(), Some(&snap));

    let listed = handle_list_payload(
        &queries,
        &ListOperationsRequest {
            page_size: 10,
            page_token: String::new(),
        }
        .encode_to_vec(),
    )
    .await;
    assert!(listed.error.is_none());
    assert_eq!(listed.operations.len(), 1);
    assert_eq!(listed.next_page_token, "");
    assert_eq!(listed.operations[0].snapshot.as_ref(), Some(&snap));
    assert!(listed.operations[0].is_stale);
    Ok(())
}

#[tokio::test]
async fn known_load_summary_any_decodes_all_fields() -> TestResult {
    let id = Uuid::from_u128(0x1472e7f0_fae0_438f_a660_000000000099);
    let count = 9_007_199_254_740_993_u64;
    let summary = make_load_summary(count);
    let at = Timestamp::UNIX_EPOCH + Duration::seconds(1_800_000_000);
    let op = Operation {
        launch: make_launch(99, id, "summary-req", "reg-99", at),
        expires_at: at + Duration::hours(24),
        command_published_at: Some(at),
        snapshot: Snapshot {
            status: Status::Completed,
            revision: 42,
            observed_at: at + Duration::seconds(30),
            started_at: Some(at + Duration::seconds(1)),
            finished_at: Some(at + Duration::seconds(30)),
            processed: 16,
            total: Some(16),
            details: Some(Details {
                type_url: "type.googleapis.com/telegram.v1.LoadSummary".into(),
                value: summary.encode_to_vec(),
            }),
            error: None,
        },
    };
    let queries = OperationQueries::new(
        MemStore::with_items(vec![op]),
        FixedClock::new(at + Duration::days(2)),
    );
    let resp = handle_get_payload(
        &queries,
        &GetOperationRequest {
            operation_id: Some(PbOperationId {
                value: id.to_string(),
            }),
        }
        .encode_to_vec(),
    )
    .await;
    assert!(resp.error.is_none());
    let pb_op = resp.operation.ok_or("missing operation")?;
    assert!(!pb_op.is_stale);
    let details = pb_op
        .snapshot
        .ok_or("missing snapshot")?
        .details
        .ok_or("missing details")?;
    assert_eq!(
        details.type_url,
        "type.googleapis.com/telegram.v1.LoadSummary"
    );
    let decoded = LoadSummary::decode(details.value.as_slice())?;
    assert_eq!(decoded, summary);
    Ok(())
}

#[tokio::test]
async fn empty_history_active_and_error_responses() -> TestResult {
    let at = Timestamp::UNIX_EPOCH + Duration::seconds(1_800_000_000);
    let empty = OperationQueries::new(MemStore::default(), FixedClock::new(at));

    let list_resp = handle_list_payload(
        &empty,
        &ListOperationsRequest {
            page_size: 0,
            page_token: String::new(),
        }
        .encode_to_vec(),
    )
    .await;
    assert!(list_resp.error.is_none());
    assert!(list_resp.operations.is_empty());
    assert_eq!(list_resp.next_page_token, "");

    let active_resp =
        handle_get_active_payload(&empty, &GetActiveOperationRequest {}.encode_to_vec()).await;
    assert!(active_resp.error.is_none());
    assert!(active_resp.operation.is_none());

    let missing = handle_get_payload(
        &empty,
        &GetOperationRequest {
            operation_id: Some(PbOperationId {
                value: Uuid::nil().to_string(),
            }),
        }
        .encode_to_vec(),
    )
    .await;
    assert!(missing.operation.is_none());
    assert!(missing.operation_id.is_none());
    assert_eq!(missing.processed_sources, 0);
    assert_eq!(
        missing.error.as_ref().map(|e| e.code),
        Some(ErrorCode::NotFound as i32)
    );

    for bad in [
        GetOperationRequest { operation_id: None }.encode_to_vec(),
        GetOperationRequest {
            operation_id: Some(PbOperationId {
                value: SECRET_MARKER.into(),
            }),
        }
        .encode_to_vec(),
        vec![0xff],
    ] {
        let resp = handle_get_payload(&empty, &bad).await;
        assert!(resp.operation.is_none());
        assert_eq!(
            resp.error.as_ref().map(|e| e.code),
            Some(ErrorCode::InvalidArgument as i32)
        );
        assert_no_markers(&resp.encode_to_vec());
    }

    let bad_active = handle_get_active_payload(&empty, &[0xff]).await;
    assert!(bad_active.operation.is_none());
    assert_eq!(
        bad_active.error.as_ref().map(|e| e.code),
        Some(ErrorCode::InvalidArgument as i32)
    );

    let bad_list = handle_list_payload(&empty, &[0xff]).await;
    assert!(bad_list.operations.is_empty());
    assert_eq!(
        bad_list.error.as_ref().map(|e| e.code),
        Some(ErrorCode::InvalidArgument as i32)
    );

    let bad_token = handle_list_payload(
        &empty,
        &ListOperationsRequest {
            page_size: 10,
            page_token: SIGNED_URL_MARKER.into(),
        }
        .encode_to_vec(),
    )
    .await;
    assert!(bad_token.operations.is_empty());
    assert_eq!(
        bad_token.error.as_ref().map(|e| e.code),
        Some(ErrorCode::InvalidArgument as i32)
    );
    assert_no_markers(&bad_token.encode_to_vec());

    let unavailable = OperationQueries::new(
        MemStore::with_error(StorageError::Unavailable),
        FixedClock::new(at),
    );
    assert_eq!(
        handle_get_active_payload(&unavailable, &[])
            .await
            .error
            .map(|e| e.code),
        Some(ErrorCode::Unavailable as i32)
    );
    let internal = OperationQueries::new(
        MemStore::with_error(StorageError::InvalidData),
        FixedClock::new(at),
    );
    assert_eq!(
        handle_list_payload(&internal, &[])
            .await
            .error
            .map(|e| e.code),
        Some(ErrorCode::Internal as i32)
    );
    Ok(())
}

#[tokio::test]
async fn final_statuses_and_staleness_threshold_120s() -> TestResult {
    let base = Timestamp::UNIX_EPOCH + Duration::seconds(1_800_000_000);
    let id = Uuid::from_u128(0x1472e7f0_fae0_438f_a660_000000000010);
    let mut op = Operation {
        launch: make_launch(10, id, "stale-req", "v1", base),
        expires_at: base + Duration::hours(24),
        command_published_at: None,
        snapshot: Snapshot {
            status: Status::Pending,
            revision: 0,
            observed_at: base,
            started_at: None,
            finished_at: None,
            processed: 0,
            total: None,
            details: None,
            error: None,
        },
    };
    let store = MemStore::with_items(vec![op.clone()]);
    let clock = FixedClock::new(base + Duration::minutes(10));
    let queries = OperationQueries::new(store.clone(), clock.clone());

    let pending_resp = handle_get_active_payload(&queries, &[]).await;
    let pending_op = pending_resp.operation.ok_or("missing pending active")?;
    assert!(!pending_op.is_stale);
    let pending_snap = pending_op.snapshot.ok_or("missing snapshot")?;
    assert_eq!(pending_snap.status, OperationStatus::Pending as i32);
    assert!(pending_snap.started_at.is_none());
    assert!(pending_snap.finished_at.is_none());

    op.snapshot.status = Status::Running;
    op.snapshot.revision = 1;
    op.snapshot.started_at = Some(base);
    op.snapshot.observed_at = base;
    store.replace(op.clone())?;

    clock.set(base + Duration::seconds(119));
    let fresh = handle_get_active_payload(&queries, &[])
        .await
        .operation
        .ok_or("missing fresh running")?;
    assert!(!fresh.is_stale);
    assert_eq!(
        fresh.snapshot.as_ref().map(|s| s.status),
        Some(OperationStatus::Running as i32)
    );

    clock.set(base + STALE_AFTER);
    let stale = handle_get_active_payload(&queries, &[])
        .await
        .operation
        .ok_or("missing stale running")?;
    assert!(stale.is_stale);
    assert_eq!(
        stale.snapshot.as_ref().map(|s| s.status),
        Some(OperationStatus::Running as i32)
    );

    op.snapshot.revision = 2;
    op.snapshot.observed_at = base + STALE_AFTER;
    store.replace(op.clone())?;
    clock.set(base + STALE_AFTER + Duration::seconds(10));
    let recovered = handle_get_active_payload(&queries, &[])
        .await
        .operation
        .ok_or("missing recovered running")?;
    assert!(!recovered.is_stale);
    assert_eq!(
        recovered.snapshot.as_ref().map(|s| s.status),
        Some(OperationStatus::Running as i32)
    );

    for (status, expected_pb, err) in [
        (Status::Completed, OperationStatus::Completed, None),
        (
            Status::PartiallyCompleted,
            OperationStatus::PartiallyCompleted,
            None,
        ),
        (
            Status::Failed,
            OperationStatus::Failed,
            Some(Failure {
                code: ErrorCode::Unavailable as i32,
                message: "executor failed".into(),
            }),
        ),
        (Status::Interrupted, OperationStatus::Interrupted, None),
    ] {
        op.snapshot.status = status;
        op.snapshot.revision += 1;
        op.snapshot.finished_at = Some(base + Duration::minutes(5));
        op.snapshot.error = err;
        store.replace(op.clone())?;
        clock.set(base + Duration::days(1));
        assert!(
            handle_get_active_payload(&queries, &[])
                .await
                .operation
                .is_none()
        );
        let got = handle_get_payload(
            &queries,
            &GetOperationRequest {
                operation_id: Some(PbOperationId {
                    value: id.to_string(),
                }),
            }
            .encode_to_vec(),
        )
        .await
        .operation
        .ok_or("missing final op")?;
        assert!(!got.is_stale);
        let snap = got.snapshot.ok_or("missing final snapshot")?;
        assert_eq!(snap.status, expected_pb as i32);
        assert!(snap.finished_at.is_some());
    }
    Ok(())
}

#[tokio::test]
async fn list_order_limits_and_no_leaks() -> TestResult {
    let base = Timestamp::UNIX_EPOCH + Duration::seconds(1_800_000_000);
    let mut items = Vec::new();
    for n in 1..=104_u128 {
        let created_at = if n >= 101 {
            base + Duration::seconds(500)
        } else {
            base + Duration::seconds(n as i64)
        };
        let req_key = if n == 1 {
            format!("{SECRET_MARKER} {SIGNED_URL_MARKER} {MESSAGE_BODY_MARKER}")
        } else {
            format!("req-{n}")
        };
        items.push(Operation {
            launch: make_launch(
                n,
                Uuid::from_u128(0x1472e7f0_fae0_438f_a660_000000000000 + n),
                &req_key,
                "v1",
                created_at,
            ),
            expires_at: created_at + Duration::hours(24),
            command_published_at: None,
            snapshot: Snapshot {
                status: Status::Completed,
                revision: 1,
                observed_at: created_at,
                started_at: Some(created_at),
                finished_at: Some(created_at),
                processed: 1,
                total: Some(1),
                details: None,
                error: None,
            },
        });
    }
    let queries = OperationQueries::new(MemStore::with_items(items), FixedClock::new(base));

    let default_resp = handle_list_payload(
        &queries,
        &ListOperationsRequest {
            page_size: 0,
            page_token: String::new(),
        }
        .encode_to_vec(),
    )
    .await;
    assert_eq!(default_resp.operations.len(), DEFAULT_PAGE_SIZE as usize);
    assert!(!default_resp.next_page_token.is_empty());

    let capped = handle_list_payload(
        &queries,
        &ListOperationsRequest {
            page_size: 500,
            page_token: String::new(),
        }
        .encode_to_vec(),
    )
    .await;
    assert_eq!(capped.operations.len(), MAX_PAGE_SIZE as usize);
    assert!(!capped.next_page_token.is_empty());
    assert_no_markers(&capped.encode_to_vec());

    let last = handle_list_payload(
        &queries,
        &ListOperationsRequest {
            page_size: 4,
            page_token: capped.next_page_token,
        }
        .encode_to_vec(),
    )
    .await;
    assert_eq!(last.operations.len(), 4);
    assert_eq!(last.next_page_token, "");
    assert_no_markers(&last.encode_to_vec());

    let top4: Vec<String> = default_resp.operations[..4]
        .iter()
        .filter_map(|o| {
            o.snapshot
                .as_ref()?
                .operation_id
                .as_ref()
                .map(|i| i.value.clone())
        })
        .collect();
    let expected4: Vec<String> = (101..=104_u128)
        .rev()
        .map(|n| Uuid::from_u128(0x1472e7f0_fae0_438f_a660_000000000000 + n).to_string())
        .collect();
    assert_eq!(top4, expected4);
    Ok(())
}

#[tokio::test]
async fn sanitizes_stored_error_and_details_without_leaking_secrets() -> TestResult {
    let base = Timestamp::UNIX_EPOCH + Duration::seconds(1_800_000_000);
    let markers = format!("{SECRET_MARKER} {SIGNED_URL_MARKER} {MESSAGE_BODY_MARKER}");
    let (_, count, _, _) = fixture_fields()?;
    let summary = make_load_summary(count);

    let mut summary_with_unknown = summary.encode_to_vec();
    prost::encoding::string::encode(99, &markers, &mut summary_with_unknown);

    let mut corrupt_summary = vec![0xff, 0xff];
    corrupt_summary.extend_from_slice(SECRET_MARKER.as_bytes());

    let id_err_unavail = Uuid::from_u128(0x1472e7f0_fae0_438f_a660_000000000201);
    let id_err_unknown = Uuid::from_u128(0x1472e7f0_fae0_438f_a660_000000000202);
    let id_summary_extra = Uuid::from_u128(0x1472e7f0_fae0_438f_a660_000000000203);
    let id_corrupt_summary = Uuid::from_u128(0x1472e7f0_fae0_438f_a660_000000000204);
    let id_bad_type_url = Uuid::from_u128(0x1472e7f0_fae0_438f_a660_000000000205);
    let id_future_any = Uuid::from_u128(0x1472e7f0_fae0_438f_a660_000000000206);

    let op = |n, id, status, details, error| Operation {
        launch: make_launch(n, id, "req-clean", "v1", base + Duration::seconds(n as i64)),
        expires_at: base + Duration::hours(24),
        command_published_at: None,
        snapshot: Snapshot {
            status,
            revision: 3,
            observed_at: base,
            started_at: Some(base),
            finished_at: status.is_final().then_some(base),
            processed: 7,
            total: Some(10),
            details,
            error,
        },
    };

    let items = vec![
        op(
            1,
            id_err_unavail,
            Status::Running,
            None,
            Some(Failure {
                code: ErrorCode::Unavailable as i32,
                message: markers.clone(),
            }),
        ),
        op(
            2,
            id_err_unknown,
            Status::Failed,
            None,
            Some(Failure {
                code: 999,
                message: markers.clone(),
            }),
        ),
        op(
            3,
            id_summary_extra,
            Status::Completed,
            Some(Details {
                type_url: "type.googleapis.com/telegram.v1.LoadSummary".into(),
                value: summary_with_unknown,
            }),
            None,
        ),
        op(
            4,
            id_corrupt_summary,
            Status::Completed,
            Some(Details {
                type_url: "type.googleapis.com/telegram.v1.LoadSummary".into(),
                value: corrupt_summary,
            }),
            None,
        ),
        op(
            5,
            id_bad_type_url,
            Status::Completed,
            Some(Details {
                type_url: SIGNED_URL_MARKER.into(),
                value: vec![1, 2, 3],
            }),
            None,
        ),
        op(
            6,
            id_future_any,
            Status::Completed,
            Some(Details {
                type_url: "type.googleapis.com/future.v2.Summary".into(),
                value: vec![8, 42],
            }),
            None,
        ),
    ];

    let queries = OperationQueries::new(MemStore::with_items(items), FixedClock::new(base));

    let active = handle_get_active_payload(&queries, &[]).await;
    assert_no_markers(&active.encode_to_vec());
    let active_err = active
        .operation
        .ok_or("missing active")?
        .snapshot
        .ok_or("missing active snap")?
        .error
        .ok_or("missing active error")?;
    assert_eq!(active_err.code, ErrorCode::Unavailable as i32);
    assert_eq!(active_err.message, "operation failed: upstream unavailable");

    let list = handle_list_payload(&queries, &[]).await;
    assert_no_markers(&list.encode_to_vec());
    assert_eq!(list.operations.len(), 6);

    let get_one = |id: Uuid| {
        let queries = &queries;
        async move {
            let resp = handle_get_payload(
                queries,
                &GetOperationRequest {
                    operation_id: Some(PbOperationId {
                        value: id.to_string(),
                    }),
                }
                .encode_to_vec(),
            )
            .await;
            assert_no_markers(&resp.encode_to_vec());
            Result::<_, Box<dyn std::error::Error + Send + Sync>>::Ok(
                resp.operation
                    .ok_or("missing op")?
                    .snapshot
                    .ok_or("missing snap")?,
            )
        }
    };

    let s1 = get_one(id_err_unavail).await?;
    assert_eq!(
        s1.error.as_ref().map(|e| (e.code, e.message.as_str())),
        Some((
            ErrorCode::Unavailable as i32,
            "operation failed: upstream unavailable"
        ))
    );

    let s2 = get_one(id_err_unknown).await?;
    assert_eq!(
        s2.error.as_ref().map(|e| (e.code, e.message.as_str())),
        Some((
            ErrorCode::Internal as i32,
            "operation failed: internal error"
        ))
    );

    let s3 = get_one(id_summary_extra).await?;
    let s3_details = s3.details.ok_or("missing sanitized LoadSummary")?;
    assert_eq!(
        s3_details.type_url,
        "type.googleapis.com/telegram.v1.LoadSummary"
    );
    assert_eq!(LoadSummary::decode(s3_details.value.as_slice())?, summary);

    let s4 = get_one(id_corrupt_summary).await?;
    assert!(s4.details.is_none());
    assert_eq!(s4.processed, 7);

    let s5 = get_one(id_bad_type_url).await?;
    assert!(s5.details.is_none());
    assert_eq!(s5.processed, 7);

    let s6 = get_one(id_future_any).await?;
    assert_eq!(
        s6.details
            .as_ref()
            .map(|d| (d.type_url.as_str(), d.value.as_slice())),
        Some(("type.googleapis.com/future.v2.Summary", &[8, 42][..]))
    );
    Ok(())
}

async fn rpc_call<T: Message + Default>(
    client: &async_nats::Client,
    subject: &str,
    body: &impl Message,
) -> Result<T, Box<dyn std::error::Error + Send + Sync>> {
    let req = async_nats::Request::new()
        .headers(messaging::MessageId::generate().headers())
        .payload(body.encode_to_vec().into())
        .timeout(Some(std::time::Duration::from_secs(5)));
    let msg = client.send_request(subject.to_owned(), req).await?;
    let _ = messaging::MessageId::from_headers(msg.headers.as_ref())?;
    Ok(T::decode(msg.payload)?)
}

fn maybe_write(dir: Option<&Path>, name: &str, body: &impl Message) -> TestResult {
    let encoded = body.encode_to_vec();
    assert_no_markers(&encoded);
    if let Some(dir) = dir {
        std::fs::write(dir.join(name), encoded)?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "Требуются чистая БД OPERATIONS_TEST_URL и NATS_URL"]
async fn live_read_rpc() -> TestResult {
    use diesel::{Connection, PgConnection};
    use diesel_migrations::{MigrationHarness, embed_migrations};
    use operations_adapters::outbound::postgres::Store;
    use operations_application::{Prevented, WriteOperations};

    let db_url = std::env::var("OPERATIONS_TEST_URL")?;
    let nats_url = std::env::var("NATS_URL")?;
    let out_dir = std::env::var_os("BFF_CONTRACT_OUT_DIR").map(std::path::PathBuf::from);
    if let Some(ref dir) = out_dir {
        std::fs::create_dir_all(dir)?;
    }

    let unmigrated_store = Store::new(&db_url)?;
    assert_eq!(
        unmigrated_store.check_ready().await,
        Err(StorageError::Unavailable)
    );
    let unreachable_store = Store::new("postgres://operations:secret@127.0.0.1:1/operations")?;
    assert_eq!(
        unreachable_store.check_ready().await,
        Err(StorageError::Unavailable)
    );

    let mut db = PgConnection::establish(&db_url)?;
    const MIGRATIONS: diesel_migrations::EmbeddedMigrations = embed_migrations!("migrations");
    db.run_pending_migrations(MIGRATIONS)?;

    let store = Store::new(&db_url)?;
    store.check_ready().await?;
    let connection = messaging::connect(&nats_url).await?;
    let server_client = connection.client();
    let handlers = ReadHandlers::subscribe(&server_client).await?;
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let service = Arc::new(OperationQueries::new(store.clone(), SystemClock));
    let serve_task = tokio::spawn(handlers.serve(server_client.clone(), service, stop_rx));

    let client = connection.client();
    let out = out_dir.as_deref();

    // 1. Пустая история и отсутствие активной операции.
    let list_empty: ListOperationsResponse = rpc_call(
        &client,
        SUBJECT_LIST,
        &ListOperationsRequest {
            page_size: 10,
            page_token: String::new(),
        },
    )
    .await?;
    assert!(list_empty.error.is_none());
    assert!(list_empty.operations.is_empty());
    assert_eq!(list_empty.next_page_token, "");
    maybe_write(out, "list-empty.bin", &list_empty)?;

    let active_empty: GetActiveOperationResponse =
        rpc_call(&client, SUBJECT_GET_ACTIVE, &GetActiveOperationRequest {}).await?;
    assert!(active_empty.error.is_none());
    assert!(active_empty.operation.is_none());
    maybe_write(out, "active-empty.bin", &active_empty)?;

    // 2. Неизвестный и невалидный ID.
    let not_found: GetOperationResponse = rpc_call(
        &client,
        SUBJECT_GET,
        &GetOperationRequest {
            operation_id: Some(PbOperationId {
                value: Uuid::nil().to_string(),
            }),
        },
    )
    .await?;
    assert_eq!(
        not_found.error.as_ref().map(|e| e.code),
        Some(ErrorCode::NotFound as i32)
    );
    maybe_write(out, "get-not-found.bin", &not_found)?;

    let invalid_arg: GetOperationResponse = rpc_call(
        &client,
        SUBJECT_GET,
        &GetOperationRequest {
            operation_id: Some(PbOperationId {
                value: format!("bad-{SECRET_MARKER}"),
            }),
        },
    )
    .await?;
    assert_eq!(
        invalid_arg.error.as_ref().map(|e| e.code),
        Some(ErrorCode::InvalidArgument as i32)
    );
    maybe_write(out, "get-invalid-arg.bin", &invalid_arg)?;

    // 3. Три завершённых операции: Failed, Interrupted, Completed с LoadSummary.
    // Первые две имеют одинаковый created_at для проверки tie-breaker по ID.
    let now = chrono::Utc::now();
    let t_old = now - Duration::seconds(600);
    let t_tied = now - Duration::seconds(300);
    let id1 = Uuid::from_u128(0x1472e7f0_fae0_438f_a660_000000000001);
    let id2 = Uuid::from_u128(0x1472e7f0_fae0_438f_a660_000000000002);
    let id3 = Uuid::from_u128(0x1472e7f0_fae0_438f_a660_000000000003);
    let (fixture_id, fixture_count, fixture_version, fixture_type_url) = fixture_fields()?;

    let secret_req = format!("{SECRET_MARKER} {SIGNED_URL_MARKER} {MESSAGE_BODY_MARKER}");
    store
        .create(make_launch(1, id1, &secret_req, "reg-1", t_old))
        .await?;
    let summary = make_load_summary(fixture_count);
    let mut summary_with_unknown = summary.encode_to_vec();
    prost::encoding::string::encode(99, &secret_req, &mut summary_with_unknown);
    store
        .apply(
            OperationId(id1),
            Snapshot {
                status: Status::Completed,
                revision: u64::MAX,
                observed_at: t_old + Duration::seconds(20),
                started_at: Some(t_old + Duration::seconds(1)),
                finished_at: Some(t_old + Duration::seconds(20)),
                processed: 16,
                total: Some(16),
                details: Some(Details {
                    type_url: "type.googleapis.com/telegram.v1.LoadSummary".into(),
                    value: summary_with_unknown,
                }),
                error: None,
            },
        )
        .await?;

    store
        .create(make_launch(2, id2, "req-failed", "reg-2", t_tied))
        .await?;
    store
        .apply(
            OperationId(id2),
            Snapshot {
                status: Status::Failed,
                revision: 2,
                observed_at: t_tied + Duration::seconds(5),
                started_at: Some(t_tied + Duration::seconds(1)),
                finished_at: Some(t_tied + Duration::seconds(5)),
                processed: 3,
                total: Some(10),
                details: None,
                error: Some(Failure {
                    code: ErrorCode::Unavailable as i32,
                    message: format!("failed: {secret_req}"),
                }),
            },
        )
        .await?;

    store
        .create(make_launch(3, id3, "req-interrupted", "reg-3", t_tied))
        .await?;
    store
        .interrupt(
            OperationId(id3),
            Prevented(OperationId(id3)),
            t_tied + Duration::seconds(10),
        )
        .await?;

    let get_summary: GetOperationResponse = rpc_call(
        &client,
        SUBJECT_GET,
        &GetOperationRequest {
            operation_id: Some(PbOperationId {
                value: id1.to_string(),
            }),
        },
    )
    .await?;
    assert!(get_summary.error.is_none());
    assert_eq!(get_summary.processed_sources, 16);
    let summary_op = get_summary.operation.as_ref().ok_or("missing op")?;
    assert!(!summary_op.is_stale);
    let summary_bytes = summary_op
        .snapshot
        .as_ref()
        .and_then(|s| s.details.as_ref())
        .ok_or("missing summary details")?
        .value
        .as_slice();
    assert_eq!(LoadSummary::decode(summary_bytes)?, summary);
    maybe_write(out, "get-load-summary.bin", &get_summary)?;

    // 4. Активная операция: сначала PENDING (не устаревает), затем устаревший RUNNING.
    let stale_observed = now - Duration::seconds(125);
    store
        .create(make_launch(
            4,
            fixture_id,
            "req-fixture-stale",
            &fixture_version,
            now - Duration::seconds(130),
        ))
        .await?;
    let active_pending: GetActiveOperationResponse =
        rpc_call(&client, SUBJECT_GET_ACTIVE, &GetActiveOperationRequest {}).await?;
    assert!(active_pending.error.is_none());
    let pending_op = active_pending
        .operation
        .as_ref()
        .ok_or("missing pending active")?;
    assert!(!pending_op.is_stale);
    let pending_snap = pending_op.snapshot.as_ref().ok_or("missing pending snap")?;
    assert_eq!(pending_snap.status, OperationStatus::Pending as i32);
    assert!(pending_snap.started_at.is_none());
    assert!(pending_snap.finished_at.is_none());

    store
        .apply(
            OperationId(fixture_id),
            Snapshot {
                status: Status::Running,
                revision: u64::MAX - 2,
                observed_at: stale_observed,
                started_at: Some(stale_observed),
                finished_at: None,
                processed: fixture_count,
                total: None,
                details: Some(Details {
                    type_url: fixture_type_url.clone(),
                    value: vec![8, 42],
                }),
                error: None,
            },
        )
        .await?;

    let active_stale: GetActiveOperationResponse =
        rpc_call(&client, SUBJECT_GET_ACTIVE, &GetActiveOperationRequest {}).await?;
    assert!(active_stale.error.is_none());
    let stale_op = active_stale
        .operation
        .as_ref()
        .ok_or("missing stale active")?;
    assert!(stale_op.is_stale);
    assert_eq!(
        stale_op.snapshot.as_ref().map(|s| s.status),
        Some(OperationStatus::Running as i32)
    );
    maybe_write(out, "active-stale.bin", &active_stale)?;

    let get_unknown: GetOperationResponse = rpc_call(
        &client,
        SUBJECT_GET,
        &GetOperationRequest {
            operation_id: Some(PbOperationId {
                value: fixture_id.to_string(),
            }),
        },
    )
    .await?;
    assert!(get_unknown.error.is_none());
    assert_eq!(get_unknown.processed_sources, fixture_count);
    assert!(get_unknown.operation.as_ref().ok_or("missing op")?.is_stale);
    maybe_write(out, "get-unknown-any.bin", &get_unknown)?;

    // Точный порог 119 с / 120 с на реальной строке PostgreSQL через управляемый Clock.
    let stored_stale = store
        .get(OperationId(fixture_id))
        .await?
        .ok_or("missing fixture row")?;
    assert_eq!(stored_stale.snapshot.status, Status::Running);
    let exact_clock = FixedClock::new(stored_stale.snapshot.observed_at + Duration::seconds(119));
    let exact_queries = OperationQueries::new(store.clone(), exact_clock.clone());
    assert!(!exact_queries.get(OperationId(fixture_id)).await?.is_stale);
    exact_clock.set(stored_stale.snapshot.observed_at + STALE_AFTER);
    let view_120 = exact_queries.get(OperationId(fixture_id)).await?;
    assert!(view_120.is_stale);
    assert_eq!(view_120.operation.snapshot.status, Status::Running);

    // 5. Пагинация по 2 записи на 4 операциях (fixture_id, id3, id2, id1).
    let page1: ListOperationsResponse = rpc_call(
        &client,
        SUBJECT_LIST,
        &ListOperationsRequest {
            page_size: 2,
            page_token: String::new(),
        },
    )
    .await?;
    assert!(page1.error.is_none());
    assert_eq!(page1.operations.len(), 2);
    assert!(!page1.next_page_token.is_empty());
    assert_eq!(
        page1.operations[0]
            .snapshot
            .as_ref()
            .and_then(|s| s.operation_id.as_ref())
            .map(|i| i.value.as_str()),
        Some(fixture_id.to_string().as_str())
    );
    assert_eq!(
        page1.operations[1]
            .snapshot
            .as_ref()
            .and_then(|s| s.operation_id.as_ref())
            .map(|i| i.value.as_str()),
        Some(id3.to_string().as_str())
    );
    maybe_write(out, "list-page1.bin", &page1)?;

    let page2: ListOperationsResponse = rpc_call(
        &client,
        SUBJECT_LIST,
        &ListOperationsRequest {
            page_size: 2,
            page_token: page1.next_page_token.clone(),
        },
    )
    .await?;
    assert!(page2.error.is_none());
    assert_eq!(page2.operations.len(), 2);
    assert_eq!(page2.next_page_token, "");
    assert_eq!(
        page2.operations[0]
            .snapshot
            .as_ref()
            .and_then(|s| s.operation_id.as_ref())
            .map(|i| i.value.as_str()),
        Some(id2.to_string().as_str())
    );
    assert_eq!(
        page2.operations[0]
            .snapshot
            .as_ref()
            .and_then(|s| s.error.as_ref())
            .map(|e| (e.code, e.message.as_str())),
        Some((
            ErrorCode::Unavailable as i32,
            "operation failed: upstream unavailable"
        ))
    );
    assert_eq!(
        page2.operations[1]
            .snapshot
            .as_ref()
            .and_then(|s| s.operation_id.as_ref())
            .map(|i| i.value.as_str()),
        Some(id1.to_string().as_str())
    );
    maybe_write(out, "list-page2.bin", &page2)?;

    let capped: ListOperationsResponse = rpc_call(
        &client,
        SUBJECT_LIST,
        &ListOperationsRequest {
            page_size: 500,
            page_token: String::new(),
        },
    )
    .await?;
    assert_eq!(capped.operations.len(), 4);
    assert_eq!(capped.next_page_token, "");

    // 6. Свежий снимок снимает is_stale, затем финал закрывает активную операцию.
    let fresh_now = chrono::Utc::now();
    store
        .apply(
            OperationId(fixture_id),
            Snapshot {
                status: Status::Running,
                revision: u64::MAX - 1,
                observed_at: fresh_now,
                started_at: Some(stale_observed),
                finished_at: None,
                processed: fixture_count,
                total: None,
                details: Some(Details {
                    type_url: fixture_type_url.clone(),
                    value: vec![8, 42],
                }),
                error: None,
            },
        )
        .await?;
    let active_recovered: GetActiveOperationResponse =
        rpc_call(&client, SUBJECT_GET_ACTIVE, &GetActiveOperationRequest {}).await?;
    let recovered_op = active_recovered
        .operation
        .ok_or("missing recovered active")?;
    assert!(!recovered_op.is_stale);
    assert_eq!(
        recovered_op.snapshot.as_ref().map(|s| s.status),
        Some(OperationStatus::Running as i32)
    );
    assert_eq!(
        recovered_op.snapshot.as_ref().map(|s| s.revision),
        Some(u64::MAX - 1)
    );

    let finished_now = chrono::Utc::now();
    store
        .apply(
            OperationId(fixture_id),
            Snapshot {
                status: Status::Completed,
                revision: u64::MAX,
                observed_at: finished_now,
                started_at: Some(stale_observed),
                finished_at: Some(finished_now),
                processed: fixture_count,
                total: Some(fixture_count),
                details: Some(Details {
                    type_url: fixture_type_url,
                    value: vec![8, 42],
                }),
                error: None,
            },
        )
        .await?;
    let active_after_done: GetActiveOperationResponse =
        rpc_call(&client, SUBJECT_GET_ACTIVE, &GetActiveOperationRequest {}).await?;
    assert!(active_after_done.error.is_none());
    assert!(active_after_done.operation.is_none());

    let get_done: GetOperationResponse = rpc_call(
        &client,
        SUBJECT_GET,
        &GetOperationRequest {
            operation_id: Some(PbOperationId {
                value: fixture_id.to_string(),
            }),
        },
    )
    .await?;
    assert!(get_done.error.is_none());
    let done_op = get_done.operation.ok_or("missing finished op")?;
    assert!(!done_op.is_stale);
    assert_eq!(
        done_op.snapshot.as_ref().map(|s| s.status),
        Some(OperationStatus::Completed as i32)
    );
    assert_eq!(
        done_op.snapshot.as_ref().map(|s| s.revision),
        Some(u64::MAX)
    );
    assert!(
        done_op
            .snapshot
            .as_ref()
            .and_then(|s| s.finished_at.as_ref())
            .is_some()
    );

    let _ = stop_tx.send(true);
    serve_task.await?;
    messaging::shutdown(connection).await?;
    Ok(())
}
