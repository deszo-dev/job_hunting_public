use async_nats::jetstream;
use chrono::Duration;
use contracts::{
    common::v1::{Error as ProtoError, ErrorCode, OperationId as ProtoOperationId},
    operations::v1::{OperationStatus, StatusChanged},
    telegram::v1::LoadSummary,
};
use messaging::{MessageId, connect, publish, shutdown};
use operations_adapters::{
    inbound::snapshots::{EVENTS_STREAM, STATUS_CHANGED_SUBJECT},
    outbound::postgres::Store,
};
use operations_application::{
    Creation, LOAD_OPERATION_TYPE, ReadOperations, TELEGRAM_EXECUTOR, WriteOperations,
};
use operations_domain::{
    Failure, Launch, OperationId, RegistryVersion, RequestId, Status, Timestamp,
};
use prost::Message;
use std::{
    env,
    io::{BufRead, BufReader},
    net::{TcpListener, TcpStream},
    process::{Child, Command, Stdio},
    thread::sleep,
    time::{Duration as StdDuration, Instant},
};
use tokio::time::{Instant as AsyncInstant, sleep as async_sleep};
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error + Send + Sync>>;

struct RunningService(Child);

impl Drop for RunningService {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test]
#[ignore = "Требуются мигрированная БД OPERATIONS_TEST_URL и NATS_URL с потоком EVENTS"]
async fn app_consumes_snapshot_and_shuts_down() -> TestResult {
    let db_url = env::var("OPERATIONS_TEST_URL")?;
    let nats_url = env::var("NATS_URL")?;
    let store = Store::new(&db_url)?;
    let connection = connect(&nats_url).await?;
    let js = jetstream::new(connection.client());

    let unique = Uuid::new_v4();
    let op_id = OperationId(unique);
    let created_at = Timestamp::UNIX_EPOCH + Duration::seconds(100);
    let observed_at = created_at + Duration::seconds(15);
    let launch = Launch {
        id: op_id,
        request: RequestId(format!("o4-app-{unique}")),
        registry: RegistryVersion("registry-app".into()),
        message_id: Uuid::new_v4(),
        created_at,
    };
    assert_eq!(store.create(launch).await?, Creation::Created(op_id));

    let consumer_name = format!("operations-app-test-{}", unique.simple());
    let readiness_addr = TcpListener::bind("127.0.0.1:0")?.local_addr()?;

    let mut cmd = Command::new(env!("CARGO_BIN_EXE_operations-app"));
    cmd.env_remove("OPERATIONS_CONFIG")
        .env("OPERATIONS_READINESS_ADDR", readiness_addr.to_string())
        .env("OPERATIONS_LOG_LEVEL", "info")
        .env("OPERATIONS_LOG_FORMAT", "json")
        .env("OPERATIONS_DATABASE_URL", &db_url)
        .env("OPERATIONS_NATS_URL", &nats_url)
        .env("OPERATIONS_EVENTS_STREAM", EVENTS_STREAM)
        .env("OPERATIONS_EVENTS_CONSUMER", &consumer_name)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    let mut service = RunningService(cmd.spawn()?);
    let deadline = Instant::now() + StdDuration::from_secs(10);
    let socket = loop {
        if let Ok(stream) = TcpStream::connect(readiness_addr) {
            break stream;
        }
        if let Some(status) = service.0.try_wait()? {
            return Err(format!("operations-app exited early: {status}").into());
        }
        if Instant::now() >= deadline {
            return Err("operations-app readiness timed out".into());
        }
        sleep(StdDuration::from_millis(25));
    };
    socket.set_read_timeout(Some(StdDuration::from_secs(2)))?;
    let mut line = String::new();
    BufReader::new(socket).read_line(&mut line)?;
    assert_eq!(line, "ready\n");

    let summary = LoadSummary {
        channels_with_data: 1,
        channels_empty: 0,
        channels_partial: 0,
        channels_failed: 0,
        messages_received: 5,
        messages_created: 5,
        messages_updated: 0,
        messages_unchanged: 0,
        messages_failed: 0,
        attachments_saved: 0,
        attachments_failed: 0,
        attachments_bytes: 0,
        messages_outcome_unknown: 0,
    };
    let mut dirty_summary = summary.encode_to_vec();
    let wire_secret = "secret-app-wire-99".to_owned();
    prost::encoding::string::encode(99, &wire_secret, &mut dirty_summary);
    let msg = StatusChanged {
        operation_id: Some(ProtoOperationId {
            value: op_id.0.to_string(),
        }),
        executor: TELEGRAM_EXECUTOR.into(),
        operation_type: LOAD_OPERATION_TYPE.into(),
        revision: 1,
        observed_at: Some(prost_types::Timestamp {
            seconds: observed_at.timestamp(),
            nanos: 0,
        }),
        started_at: Some(prost_types::Timestamp {
            seconds: created_at.timestamp(),
            nanos: 0,
        }),
        finished_at: Some(prost_types::Timestamp {
            seconds: observed_at.timestamp(),
            nanos: 0,
        }),
        status: OperationStatus::Completed.into(),
        processed: 1,
        total: Some(1),
        details: Some(prost_types::Any {
            type_url: "type.googleapis.com/telegram.v1.LoadSummary".into(),
            value: dirty_summary,
        }),
        error: None,
        created_at: Some(prost_types::Timestamp {
            seconds: created_at.timestamp(),
            nanos: 0,
        }),
    };
    let pub_ack = publish(&js, STATUS_CHANGED_SUBJECT, MessageId::generate(), &msg).await?;

    let mut consumer = js
        .get_stream(EVENTS_STREAM)
        .await?
        .get_consumer::<async_nats::jetstream::consumer::pull::Config>(&consumer_name)
        .await?;
    let wait_until = AsyncInstant::now() + StdDuration::from_secs(10);
    loop {
        let info = consumer.info().await?;
        let row = store.get(op_id).await?;
        if row
            .as_ref()
            .is_some_and(|op| op.snapshot.status == Status::Completed && op.snapshot.revision == 1)
            && info.ack_floor.stream_sequence >= pub_ack.sequence
            && info.num_ack_pending == 0
        {
            let saved = row.ok_or("op missing")?;
            let details = saved.snapshot.details.ok_or("missing details")?;
            assert_eq!(
                details.type_url,
                "type.googleapis.com/telegram.v1.LoadSummary"
            );
            assert!(
                !details
                    .value
                    .windows(wire_secret.len())
                    .any(|w| w == wire_secret.as_bytes())
            );
            assert_eq!(LoadSummary::decode(details.value.as_slice())?, summary);
            break;
        }
        if AsyncInstant::now() >= wait_until {
            return Err(format!(
                "app did not persist and ack snapshot: ack_pending={}, row_present={}",
                info.num_ack_pending,
                row.is_some()
            )
            .into());
        }
        async_sleep(StdDuration::from_millis(50)).await;
    }

    // Вторая операция: executor-confirmed INTERRUPTED с невалидным details и raw secret в error.message.
    let int_unique = Uuid::new_v4();
    let op_int = OperationId(int_unique);
    let int_created = created_at + Duration::seconds(30);
    let int_observed = int_created + Duration::seconds(10);
    assert_eq!(
        store
            .create(Launch {
                id: op_int,
                request: RequestId(format!("o4-app-int-{int_unique}")),
                registry: RegistryVersion("registry-app".into()),
                message_id: Uuid::new_v4(),
                created_at: int_created,
            })
            .await?,
        Creation::Created(op_int)
    );
    let err_secret = "secret-app-err-msg";
    let type_secret = "secret-app-typeurl";
    let int_msg = StatusChanged {
        operation_id: Some(ProtoOperationId {
            value: op_int.0.to_string(),
        }),
        executor: TELEGRAM_EXECUTOR.into(),
        operation_type: LOAD_OPERATION_TYPE.into(),
        revision: 1,
        observed_at: Some(prost_types::Timestamp {
            seconds: int_observed.timestamp(),
            nanos: 0,
        }),
        started_at: Some(prost_types::Timestamp {
            seconds: int_created.timestamp(),
            nanos: 0,
        }),
        finished_at: Some(prost_types::Timestamp {
            seconds: int_observed.timestamp(),
            nanos: 0,
        }),
        status: OperationStatus::Interrupted.into(),
        processed: 2,
        total: Some(5),
        details: Some(prost_types::Any {
            type_url: format!("https://s3.invalid/file?sig={type_secret}"),
            value: vec![1, 2, 3],
        }),
        error: Some(ProtoError {
            code: ErrorCode::Unavailable as i32,
            message: format!("upstream token={err_secret}"),
        }),
        created_at: Some(prost_types::Timestamp {
            seconds: int_created.timestamp(),
            nanos: 0,
        }),
    };
    let pub_int_ack = publish(&js, STATUS_CHANGED_SUBJECT, MessageId::generate(), &int_msg).await?;
    let wait_until = AsyncInstant::now() + StdDuration::from_secs(10);
    loop {
        let info = consumer.info().await?;
        let row = store.get(op_int).await?;
        if row.as_ref().is_some_and(|op| {
            op.snapshot.status == Status::Interrupted && op.snapshot.revision == 1
        }) && info.ack_floor.stream_sequence >= pub_int_ack.sequence
            && info.num_ack_pending == 0
        {
            let saved = row.ok_or("op_int missing")?;
            assert_eq!(saved.snapshot.processed, 2);
            assert_eq!(saved.snapshot.total, Some(5));
            assert_eq!(saved.snapshot.details, None);
            assert_eq!(
                saved.snapshot.error,
                Some(Failure {
                    code: ErrorCode::Unavailable as i32,
                    message: "operation failed: upstream unavailable".into(),
                })
            );
            break;
        }
        if AsyncInstant::now() >= wait_until {
            return Err("app did not persist and ack interrupted snapshot".into());
        }
        async_sleep(StdDuration::from_millis(50)).await;
    }

    #[cfg(unix)]
    {
        use std::io::Read;
        assert!(
            Command::new("kill")
                .args(["-TERM", &service.0.id().to_string()])
                .status()?
                .success()
        );
        let stop_deadline = Instant::now() + StdDuration::from_secs(10);
        while service.0.try_wait()?.is_none() {
            if Instant::now() >= stop_deadline {
                return Err("operations-app did not stop on SIGTERM".into());
            }
            sleep(StdDuration::from_millis(25));
        }
        assert!(service.0.wait()?.success());
        let mut stdout = String::new();
        let mut stderr = String::new();
        if let Some(mut out) = service.0.stdout.take() {
            out.read_to_string(&mut stdout)?;
        }
        if let Some(mut err) = service.0.stderr.take() {
            err.read_to_string(&mut stderr)?;
        }
        for secret in [wire_secret.as_str(), err_secret, type_secret] {
            assert!(!stdout.contains(secret));
            assert!(!stderr.contains(secret));
        }
        let mut events = Vec::new();
        let mut saw_dropped_reason = false;
        for line in stdout.lines() {
            let value: serde_json::Value = serde_json::from_str(line)?;
            if let Some(name) = value.get("event").and_then(serde_json::Value::as_str) {
                if name == "snapshot_details_dropped"
                    && value.get("error_code").and_then(serde_json::Value::as_str)
                        == Some("INVALID_DETAILS_TYPE_URL")
                {
                    saw_dropped_reason = true;
                }
                events.push(name.to_owned());
            }
        }
        assert_eq!(events.first().map(String::as_str), Some("ready"));
        assert_eq!(events.last().map(String::as_str), Some("stopped"));
        assert!(events.iter().any(|e| e == "snapshot_applied"));
        assert!(saw_dropped_reason);
    }
    #[cfg(not(unix))]
    {
        let _ = service.0.kill();
        let _ = service.0.wait();
    }
    let _ = js
        .get_stream(EVENTS_STREAM)
        .await?
        .delete_consumer(&consumer_name)
        .await;
    shutdown(connection).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "Требуются доступный PostgreSQL OPERATIONS_TEST_URL и NATS_URL"]
async fn app_rejects_missing_operations_schema_without_ready_or_secrets() -> TestResult {
    let db_url = env::var("OPERATIONS_TEST_URL")?;
    let nats_url = env::var("NATS_URL")?;
    let schema_name = format!("missing_operations_schema_{}", Uuid::new_v4().simple());
    let separator = if db_url.contains('?') { '&' } else { '?' };
    let secret = "secret-schema-check-39";
    let empty_schema_url = format!(
        "{db_url}{separator}application_name={secret}&options=-c%20search_path%3D{schema_name}"
    );
    let readiness_addr = TcpListener::bind("127.0.0.1:0")?.local_addr()?;

    let output = Command::new(env!("CARGO_BIN_EXE_operations-app"))
        .env_remove("OPERATIONS_CONFIG")
        .env("OPERATIONS_READINESS_ADDR", readiness_addr.to_string())
        .env("OPERATIONS_LOG_LEVEL", "info")
        .env("OPERATIONS_LOG_FORMAT", "json")
        .env("OPERATIONS_DATABASE_URL", &empty_schema_url)
        .env("OPERATIONS_NATS_URL", &nats_url)
        .output()?;

    assert!(!output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!stdout.contains("\"ready\""));
    assert!(!stderr.contains("\"ready\""));
    assert!(!stdout.contains(secret));
    assert!(!stderr.contains(secret));
    assert!(!stdout.contains(&schema_name));
    assert!(!stderr.contains(&schema_name));
    assert!(stderr.contains("PostgreSQL"));
    Ok(())
}
