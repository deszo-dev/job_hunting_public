use async_nats::jetstream;
use chrono::{Duration, SubsecRound, Utc};
use contracts::{
    common::v1::{
        ErrorCode, OperationId as PbOperationId, RegistryVersion as PbRegistry,
        RequestId as PbRequest,
    },
    operations::v1::{
        CreateOperationRequest, CreateOperationResponse, InterruptOperationRequest,
        InterruptOperationResponse, OperationStatus, StatusChanged,
        interrupt_operation_response::Result as InterruptResult,
    },
    sources::v1::GetRegistryVersionResponse,
    telegram::v1::{
        ExecutionActive, ExecutionPrevented, LoadCommand, PreventExecutionRequest,
        PreventExecutionResponse, prevent_execution_response::Result as PreventResult,
    },
};
use diesel::{Connection, PgConnection};
use diesel_migrations::{MigrationHarness, embed_migrations};
use futures_util::StreamExt;
use messaging::MessageId;
use operations_adapters::{
    inbound::rpc::{
        CREATE_OPERATION_SUBJECT, INTERRUPT_OPERATION_SUBJECT, serve_create, serve_interrupt,
        subscribe_create, subscribe_interrupt,
    },
    outbound::{
        nats::{
            GET_REGISTRY_VERSION_SUBJECT, JetStreamCommandPublisher, NatsExecutorControl,
            NatsRegistryClient, PREVENT_EXECUTION_SUBJECT,
        },
        postgres::Store,
    },
    proto::{operation_id_to_proto, timestamp_to_proto},
};
use operations_application::{
    Clock, CommandPublisher, OperationsService, PortError, ReadOperations, RecoveryOutcome,
    WriteOperations,
};
use operations_domain::*;
use std::{
    sync::{Arc, Mutex},
    time::Duration as StdDuration,
};
use tokio::sync::watch;
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error + Send + Sync>>;

#[derive(Clone)]
struct TestClock(Arc<Mutex<Timestamp>>);

impl TestClock {
    fn new(at: Timestamp) -> Self {
        Self(Arc::new(Mutex::new(at.trunc_subsecs(6))))
    }
    fn set(&self, at: Timestamp) -> TestResult {
        *self.0.lock().map_err(|_| "clock lock")? = at.trunc_subsecs(6);
        Ok(())
    }
}

impl Clock for TestClock {
    fn now(&self) -> Timestamp {
        self.0.lock().map(|g| *g).unwrap_or(Timestamp::UNIX_EPOCH)
    }
}

#[derive(Clone)]
struct FailingPublisher;

impl CommandPublisher for FailingPublisher {
    async fn publish_load(
        &self,
        _command: &operations_application::LoadCommand,
    ) -> Result<(), PortError> {
        Err(PortError::Unavailable)
    }
}

fn spawn_registry_mock(
    client: async_nats::Client,
    version: Arc<Mutex<Option<String>>>,
    mut stop: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let Ok(mut sub) = client.subscribe(GET_REGISTRY_VERSION_SUBJECT).await else {
            return;
        };
        let _ = client.flush().await;
        loop {
            let msg = tokio::select! {
                _ = stop.changed() => break,
                next = sub.next() => match next {
                    Some(msg) => msg,
                    None => break,
                },
            };
            let current = version.lock().ok().and_then(|g| g.clone());
            if let (Some(reply), Some(ver)) = (msg.reply, current) {
                let resp = GetRegistryVersionResponse {
                    registry_version: Some(PbRegistry { value: ver }),
                    error: None,
                };
                let _ = messaging::reply(&client, reply, &resp).await;
            }
        }
        let _ = sub.unsubscribe().await;
    })
}

enum MockExecMode {
    Silent,
    Active,
    EmptyResult,
    WrongId,
    Prevented,
    Finished(Box<StatusChanged>),
}

fn spawn_executor_mock(
    client: async_nats::Client,
    mode: Arc<Mutex<MockExecMode>>,
    mut stop: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let Ok(mut sub) = client.subscribe(PREVENT_EXECUTION_SUBJECT).await else {
            return;
        };
        let _ = client.flush().await;
        loop {
            let msg = tokio::select! {
                _ = stop.changed() => break,
                next = sub.next() => match next {
                    Some(msg) => msg,
                    None => break,
                },
            };
            let Ok(req): Result<PreventExecutionRequest, _> = messaging::decode(&msg.payload)
            else {
                continue;
            };
            let Some(reply) = msg.reply else {
                continue;
            };
            let response = match mode.lock().ok().as_deref() {
                Some(MockExecMode::Silent) | None => continue,
                Some(MockExecMode::Active) => PreventExecutionResponse {
                    operation_id: req.operation_id,
                    result: Some(PreventResult::Active(ExecutionActive {})),
                },
                Some(MockExecMode::EmptyResult) => PreventExecutionResponse {
                    operation_id: req.operation_id,
                    result: None,
                },
                Some(MockExecMode::WrongId) => PreventExecutionResponse {
                    operation_id: Some(PbOperationId {
                        value: Uuid::new_v4().to_string(),
                    }),
                    result: Some(PreventResult::Prevented(ExecutionPrevented {})),
                },
                Some(MockExecMode::Prevented) => PreventExecutionResponse {
                    operation_id: req.operation_id,
                    result: Some(PreventResult::Prevented(ExecutionPrevented {})),
                },
                Some(MockExecMode::Finished(snapshot)) => PreventExecutionResponse {
                    operation_id: req.operation_id,
                    result: Some(PreventResult::Finished(snapshot.clone())),
                },
            };
            let _ = messaging::reply(&client, reply, &response).await;
        }
        let _ = sub.unsubscribe().await;
    })
}

async fn read_command_message(
    stream: &jetstream::stream::Stream,
    seq: u64,
) -> Result<(MessageId, LoadCommand), Box<dyn std::error::Error + Send + Sync>> {
    let raw = stream.get_raw_message(seq).await?;
    let id = MessageId::from_headers(Some(&raw.headers))?;
    let cmd: LoadCommand = messaging::decode(&raw.payload)?;
    Ok((id, cmd))
}

#[tokio::test]
#[ignore = "Требуются PostgreSQL и NATS JetStream (OPERATIONS_TEST_URL и NATS_URL)"]
async fn create_publish_recovery_and_interrupt() -> TestResult {
    let db_url = std::env::var("OPERATIONS_TEST_URL")?;
    let nats_url = std::env::var("NATS_URL")?;

    let mut db = PgConnection::establish(&db_url)?;
    const MIGRATIONS: diesel_migrations::EmbeddedMigrations = embed_migrations!("migrations");
    db.run_pending_migrations(MIGRATIONS)?;

    let store = Store::new(&db_url)?;
    let connection = messaging::connect(&nats_url).await?;
    let client = connection.client();
    let js = jetstream::new(client.clone());
    let mut stream = js.get_stream("COMMANDS").await?;
    let base_messages = stream.info().await?.state.messages;
    let base_seq = stream.info().await?.state.last_sequence;

    let clock = TestClock::new(Utc::now());
    let registry_version = Arc::new(Mutex::new(Some("reg-v1".to_owned())));
    let exec_mode = Arc::new(Mutex::new(MockExecMode::Silent));

    let (stop_tx, stop_rx) = watch::channel(false);
    let reg_task = spawn_registry_mock(
        client.clone(),
        Arc::clone(&registry_version),
        stop_rx.clone(),
    );
    let exec_task = spawn_executor_mock(client.clone(), Arc::clone(&exec_mode), stop_rx.clone());

    let short = Some(StdDuration::from_millis(250));
    let service = Arc::new(OperationsService::new(
        store.clone(),
        NatsRegistryClient::new(client.clone(), short),
        JetStreamCommandPublisher::new(js.clone()),
        NatsExecutorControl::new(client.clone(), short),
        clock.clone(),
    ));

    let create_sub = subscribe_create(&client).await?;
    let interrupt_sub = subscribe_interrupt(&client).await?;
    client.flush().await?;
    let create_task = tokio::spawn(serve_create(
        client.clone(),
        create_sub,
        Arc::clone(&service),
        stop_rx.clone(),
    ));
    let interrupt_task = tokio::spawn(serve_interrupt(
        client.clone(),
        interrupt_sub,
        Arc::clone(&service),
        stop_rx.clone(),
    ));

    // 8. Недоступность Source Service при новом запуске не создаёт операцию.
    *registry_version.lock().map_err(|_| "reg lock")? = None;
    let fail_resp: CreateOperationResponse = messaging::request(
        &client,
        CREATE_OPERATION_SUBJECT,
        &CreateOperationRequest {
            request_id: Some(PbRequest {
                value: format!("req-no-reg-{}", Uuid::new_v4()),
            }),
            executor: EXECUTOR.into(),
            operation_type: OPERATION_TYPE.into(),
        },
        Some(StdDuration::from_secs(2)),
    )
    .await?;
    assert!(fail_resp.operation_id.is_none());
    assert_eq!(
        fail_resp.error.as_ref().map(|e| e.code),
        Some(ErrorCode::DeadlineExceeded as i32)
    );
    assert_eq!(store.active().await?, None);

    // 1. Успешное создание операции, публикация команды и фиксация command_published_at.
    *registry_version.lock().map_err(|_| "reg lock")? = Some("reg-v1".into());
    let req1 = format!("req-1-{}", Uuid::new_v4());
    let created: CreateOperationResponse = messaging::request(
        &client,
        CREATE_OPERATION_SUBJECT,
        &CreateOperationRequest {
            request_id: Some(PbRequest {
                value: req1.clone(),
            }),
            executor: EXECUTOR.into(),
            operation_type: OPERATION_TYPE.into(),
        },
        Some(StdDuration::from_secs(2)),
    )
    .await?;
    assert!(created.error.is_none());
    let op1_id = OperationId(Uuid::parse_str(
        &created.operation_id.ok_or("missing op1 id")?.value,
    )?);
    let op1 = store.get(op1_id).await?.ok_or("missing op1")?;
    assert_eq!(op1.launch.registry, RegistryVersion("reg-v1".into()));
    assert!(op1.command_published_at.is_some());
    assert_eq!(op1.expires_at, op1.launch.created_at + Duration::hours(24));

    let (msg1_id, cmd1) = read_command_message(&stream, base_seq + 1).await?;
    assert_eq!(msg1_id.to_string(), op1.launch.message_id.to_string());
    assert_eq!(
        cmd1.operation_id.as_ref().map(|id| id.value.as_str()),
        Some(op1_id.0.to_string().as_str())
    );
    assert_eq!(
        cmd1.registry_version.as_ref().map(|v| v.value.as_str()),
        Some("reg-v1")
    );
    assert_eq!(
        cmd1.created_at,
        Some(timestamp_to_proto(op1.launch.created_at))
    );
    assert_eq!(cmd1.expires_at, Some(timestamp_to_proto(op1.expires_at)));

    // 2. Повтор того же request_id после смены реестра на v2 сохраняет v1 и не шлёт вторую команду.
    *registry_version.lock().map_err(|_| "reg lock")? = Some("reg-v2".into());
    let replayed: CreateOperationResponse = messaging::request(
        &client,
        CREATE_OPERATION_SUBJECT,
        &CreateOperationRequest {
            request_id: Some(PbRequest {
                value: req1.clone(),
            }),
            executor: EXECUTOR.into(),
            operation_type: OPERATION_TYPE.into(),
        },
        Some(StdDuration::from_secs(2)),
    )
    .await?;
    assert_eq!(
        replayed.operation_id.as_ref().map(|id| id.value.as_str()),
        Some(op1_id.0.to_string().as_str())
    );
    assert_eq!(stream.info().await?.state.messages, base_messages + 1);
    assert_eq!(
        store
            .get(op1_id)
            .await?
            .ok_or("missing op1")?
            .launch
            .registry,
        RegistryVersion("reg-v1".into())
    );

    // 3. Другой request_id при активной операции получает ALREADY_EXISTS с active_operation_id.
    let conflict: CreateOperationResponse = messaging::request(
        &client,
        CREATE_OPERATION_SUBJECT,
        &CreateOperationRequest {
            request_id: Some(PbRequest {
                value: format!("req-2-{}", Uuid::new_v4()),
            }),
            executor: EXECUTOR.into(),
            operation_type: OPERATION_TYPE.into(),
        },
        Some(StdDuration::from_secs(2)),
    )
    .await?;
    assert!(conflict.operation_id.is_none());
    assert_eq!(
        conflict.error.as_ref().map(|e| e.code),
        Some(ErrorCode::AlreadyExists as i32)
    );
    assert_eq!(
        conflict
            .active_operation_id
            .as_ref()
            .map(|id| id.value.as_str()),
        Some(op1_id.0.to_string().as_str())
    );
    assert_eq!(stream.info().await?.state.messages, base_messages + 1);

    // 7. Защита ручного завершения: недоступный исполнитель, пустой ответ, чужой ID, active, prevented.
    for mode in [
        MockExecMode::Silent,
        MockExecMode::EmptyResult,
        MockExecMode::WrongId,
        MockExecMode::Active,
    ] {
        *exec_mode.lock().map_err(|_| "exec lock")? = mode;
        let resp: InterruptOperationResponse = messaging::request(
            &client,
            INTERRUPT_OPERATION_SUBJECT,
            &InterruptOperationRequest {
                operation_id: Some(operation_id_to_proto(op1_id)),
            },
            Some(StdDuration::from_secs(2)),
        )
        .await?;
        assert!(matches!(resp.result, Some(InterruptResult::Error(_))));
        assert_eq!(
            store
                .get(op1_id)
                .await?
                .ok_or("missing op1")?
                .snapshot
                .status,
            Status::Pending
        );
    }

    *exec_mode.lock().map_err(|_| "exec lock")? = MockExecMode::Prevented;
    let interrupted: InterruptOperationResponse = messaging::request(
        &client,
        INTERRUPT_OPERATION_SUBJECT,
        &InterruptOperationRequest {
            operation_id: Some(operation_id_to_proto(op1_id)),
        },
        Some(StdDuration::from_secs(2)),
    )
    .await?;
    match interrupted.result {
        Some(InterruptResult::Operation(op)) => {
            assert_eq!(
                op.snapshot.map(|s| s.status),
                Some(OperationStatus::Interrupted as i32)
            );
        }
        _ => return Err("ожидался статус INTERRUPTED".into()),
    }
    // Повтор create после завершения возвращает исходный ID.
    let after_interrupt: CreateOperationResponse = messaging::request(
        &client,
        CREATE_OPERATION_SUBJECT,
        &CreateOperationRequest {
            request_id: Some(PbRequest { value: req1 }),
            executor: EXECUTOR.into(),
            operation_type: OPERATION_TYPE.into(),
        },
        Some(StdDuration::from_secs(2)),
    )
    .await?;
    assert_eq!(
        after_interrupt
            .operation_id
            .as_ref()
            .map(|id| id.value.as_str()),
        Some(op1_id.0.to_string().as_str())
    );

    // 4. Обрыв между COMMIT и публикацией + перезапуск сервиса.
    let failing_service = OperationsService::new(
        store.clone(),
        NatsRegistryClient::new(client.clone(), short),
        FailingPublisher,
        NatsExecutorControl::new(client.clone(), short),
        clock.clone(),
    );
    let op2_id = failing_service
        .create_operation(
            RequestId(format!("req-crash-{}", Uuid::new_v4())),
            EXECUTOR,
            OPERATION_TYPE,
        )
        .await?;
    let op2_before = store.get(op2_id).await?.ok_or("missing op2")?;
    assert_eq!(op2_before.command_published_at, None);
    let restarted = OperationsService::new(
        store.clone(),
        NatsRegistryClient::new(client.clone(), short),
        JetStreamCommandPublisher::new(js.clone()),
        NatsExecutorControl::new(client.clone(), short),
        clock.clone(),
    );
    assert_eq!(
        restarted.recover_unpublished().await?,
        RecoveryOutcome::Published(op2_id)
    );
    let op2_after = store.get(op2_id).await?.ok_or("missing op2")?;
    assert!(op2_after.command_published_at.is_some());
    assert_eq!(stream.info().await?.state.messages, base_messages + 2);
    let (msg2_id, cmd2) = read_command_message(&stream, base_seq + 2).await?;
    assert_eq!(
        msg2_id.to_string(),
        op2_before.launch.message_id.to_string()
    );
    assert_eq!(
        cmd2.created_at,
        Some(timestamp_to_proto(op2_before.launch.created_at))
    );
    assert_eq!(
        cmd2.expires_at,
        Some(timestamp_to_proto(op2_before.expires_at))
    );

    // Завершим op2 веткой Finished.
    let fin_at = (clock.now() + Duration::seconds(5)).trunc_subsecs(6);
    *exec_mode.lock().map_err(|_| "exec lock")? = MockExecMode::Finished(Box::new(StatusChanged {
        operation_id: Some(operation_id_to_proto(op2_id)),
        executor: EXECUTOR.into(),
        operation_type: OPERATION_TYPE.into(),
        revision: 4,
        observed_at: Some(timestamp_to_proto(fin_at)),
        started_at: Some(timestamp_to_proto(fin_at)),
        finished_at: Some(timestamp_to_proto(fin_at)),
        status: OperationStatus::Completed as i32,
        processed: 10,
        total: Some(10),
        details: None,
        error: None,
        created_at: Some(timestamp_to_proto(op2_before.launch.created_at)),
    }));
    let fin_resp = restarted.interrupt_operation(op2_id).await?;
    assert_eq!(fin_resp.snapshot.status, Status::Completed);
    assert_eq!(fin_resp.snapshot.revision, 4);

    // 5. Потеря PubAck: команда уже в JetStream, command_published_at = NULL.
    let op3_launch = Launch {
        id: OperationId(Uuid::new_v4()),
        request: RequestId(format!("req-lost-ack-{}", Uuid::new_v4())),
        registry: RegistryVersion("reg-v2".into()),
        message_id: Uuid::new_v4(),
        created_at: clock.now(),
    };
    let op3_id = store.create(op3_launch).await?.id();
    let op3 = store.get(op3_id).await?.ok_or("missing op3")?;
    let publisher = JetStreamCommandPublisher::new(js.clone());
    publisher
        .publish_load(&operations_application::LoadCommand::from(&op3))
        .await?;
    assert_eq!(stream.info().await?.state.messages, base_messages + 3);
    assert_eq!(op3.command_published_at, None);
    // Восстановление публикует с тем же Nats-Msg-Id: JetStream дедуплицирует сообщение.
    assert_eq!(
        restarted.recover_unpublished().await?,
        RecoveryOutcome::Published(op3_id)
    );
    assert_eq!(stream.info().await?.state.messages, base_messages + 3);
    assert!(
        store
            .get(op3_id)
            .await?
            .ok_or("missing op3")?
            .command_published_at
            .is_some()
    );
    *exec_mode.lock().map_err(|_| "exec lock")? = MockExecMode::Prevented;
    let _ = restarted.interrupt_operation(op3_id).await?;

    // 6. Истечение срока 24 часа: не публикуем и не продлеваем expires_at.
    let op4_id = failing_service
        .create_operation(
            RequestId(format!("req-expired-{}", Uuid::new_v4())),
            EXECUTOR,
            OPERATION_TYPE,
        )
        .await?;
    let op4_before = store.get(op4_id).await?.ok_or("missing op4")?;
    clock.set(op4_before.expires_at)?;
    assert_eq!(
        restarted.recover_unpublished().await?,
        RecoveryOutcome::Expired(op4_id)
    );
    assert_eq!(stream.info().await?.state.messages, base_messages + 3);
    let op4_after = store.get(op4_id).await?.ok_or("missing op4")?;
    assert_eq!(op4_after.expires_at, op4_before.expires_at);
    assert_eq!(op4_after.command_published_at, None);

    let _ = stop_tx.send(true);
    let _ = create_task.await;
    let _ = interrupt_task.await;
    let _ = reg_task.await;
    let _ = exec_task.await;
    messaging::shutdown(connection).await?;
    Ok(())
}
