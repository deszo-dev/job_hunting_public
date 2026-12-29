use async_nats::jetstream;
use chrono::{Duration, SubsecRound, Utc};
use contracts::{
    common::v1::{
        ErrorCode, OperationId as PbOperationId, RegistryVersion as PbRegistryVersion,
        RequestId as PbRequestId,
    },
    operations::v1::{
        CreateOperationRequest, CreateOperationResponse, GetActiveOperationRequest,
        GetActiveOperationResponse, GetOperationRequest, GetOperationResponse, OperationStatus,
        StatusChanged,
    },
    sources::v1::{
        GetRegistryRequest, GetRegistryResponse, GetRegistryVersionRequest,
        GetRegistryVersionResponse, RegistryEntry,
    },
    telegram::v1::LoadCommand,
};
use messaging::MessageId;
use sources_adapters::{
    inbound::rpc::{MAX_REGISTRY_RESPONSE_BYTES, build_get_registry_response},
    outbound::postgres::Store,
};
use sources_application::Registry;
use sources_domain::{Entry, Platform, SourceId, Version};
use std::{
    env, fs,
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    path::PathBuf,
    process::{Child, Command, Stdio},
    thread::sleep,
    time::{Duration as StdDuration, Instant},
};
use tokio::time::{Instant as AsyncInstant, sleep as async_sleep};
use uuid::Uuid;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

const GET_REGISTRY_VERSION_SUBJECT: &str = "rpc.sources.v1.get_registry_version";
const GET_REGISTRY_SUBJECT: &str = "rpc.sources.v1.get_registry";
const CREATE_OPERATION_SUBJECT: &str = "rpc.operations.v1.create";
const GET_OPERATION_SUBJECT: &str = "rpc.operations.v1.get";
const GET_ACTIVE_OPERATION_SUBJECT: &str = "rpc.operations.v1.get_active";
const STATUS_CHANGED_SUBJECT: &str = "event.operations.v1.status_changed";
const COMMANDS_STREAM: &str = "COMMANDS";
const EVENTS_STREAM: &str = "EVENTS";
const EXECUTOR: &str = "telegram";
const OPERATION_TYPE: &str = "load";

struct RunningService {
    child: Child,
    name: &'static str,
}

impl Drop for RunningService {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl RunningService {
    fn stop_and_assert_clean(&mut self) -> TestResult {
        #[cfg(unix)]
        {
            assert!(
                Command::new("kill")
                    .args(["-TERM", &self.child.id().to_string()])
                    .status()?
                    .success()
            );
            let deadline = Instant::now() + StdDuration::from_secs(10);
            while self.child.try_wait()?.is_none() {
                if Instant::now() >= deadline {
                    return Err(format!("{} did not stop on SIGTERM", self.name).into());
                }
                sleep(StdDuration::from_millis(25));
            }
            let status = self.child.wait()?;
            let mut stdout = String::new();
            let mut stderr = String::new();
            if let Some(mut out) = self.child.stdout.take() {
                out.read_to_string(&mut stdout)?;
            }
            if let Some(mut err) = self.child.stderr.take() {
                err.read_to_string(&mut stderr)?;
            }
            assert!(!stdout.contains("postgres://"));
            assert!(!stderr.contains("postgres://"));
            assert!(
                status.success(),
                "{} exited with non-zero status ({status}): {stderr}",
                self.name
            );
            let mut events = Vec::new();
            for line in stdout.lines() {
                if let Ok(value) = serde_json::from_str::<serde_json::Value>(line)
                    && let Some(event) = value.get("event").and_then(serde_json::Value::as_str)
                {
                    events.push(event.to_owned());
                }
            }
            assert_eq!(events.first().map(String::as_str), Some("ready"));
            assert_eq!(events.last().map(String::as_str), Some("stopped"));
        }
        #[cfg(not(unix))]
        {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
        Ok(())
    }
}

fn free_addr() -> TestResult<String> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    Ok(listener.local_addr()?.to_string())
}

fn wait_ready(service: &mut RunningService, addr: &str) -> TestResult {
    let deadline = Instant::now() + StdDuration::from_secs(15);
    let socket = loop {
        if let Ok(stream) = TcpStream::connect(addr) {
            break stream;
        }
        if let Some(status) = service.child.try_wait()? {
            let mut stderr = String::new();
            if let Some(mut err) = service.child.stderr.take() {
                let _ = err.read_to_string(&mut stderr);
            }
            return Err(format!("{} exited early ({status}): {stderr}", service.name).into());
        }
        if Instant::now() >= deadline {
            return Err(format!("{} readiness timed out on {addr}", service.name).into());
        }
        sleep(StdDuration::from_millis(25));
    };
    socket.set_read_timeout(Some(StdDuration::from_secs(2)))?;
    let mut line = String::new();
    BufReader::new(socket).read_line(&mut line)?;
    assert_eq!(line, "ready\n");
    Ok(())
}

fn operations_bin() -> TestResult<PathBuf> {
    if let Ok(path) = env::var("OPERATIONS_BIN") {
        return Ok(PathBuf::from(path));
    }
    let sources = PathBuf::from(env!("CARGO_BIN_EXE_sources-app"));
    let exe_name = if cfg!(windows) {
        "operations-app.exe"
    } else {
        "operations-app"
    };
    let sibling = sources
        .parent()
        .ok_or("sources-app has no parent directory")?
        .join(exe_name);
    if sibling.is_file() {
        return Ok(sibling);
    }
    Err("operations-app binary not found; build it with `cargo build --locked -p operations-app` or set OPERATIONS_BIN".into())
}

fn run_import_file(db_url: &str, path: &PathBuf) -> TestResult<(std::process::ExitStatus, String)> {
    let output = Command::new(env!("CARGO_BIN_EXE_sources-app"))
        .arg("import")
        .arg(path)
        .env_remove("SOURCES_CONFIG")
        .env_remove("SOURCES_NATS_URL")
        .env("SOURCES_DATABASE_URL", db_url)
        .env("SOURCES_LOG_FORMAT", "json")
        .output()?;
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    assert!(!stdout.contains("postgres://"));
    assert!(!stderr.contains("postgres://"));
    Ok((output.status, stderr))
}

fn build_entry_for_response_len(version: &str, target_len: usize) -> (String, String) {
    use prost::Message;

    let len_for = |addr_len: usize, src_len: usize| {
        build_get_registry_response(
            version.into(),
            vec![Entry {
                platform: Platform("telegram".into()),
                address: "z".repeat(addr_len),
                source: Some(SourceId("1".repeat(src_len))),
            }],
        )
        .encoded_len()
    };
    let mut lo = 0usize;
    let mut hi = target_len;
    while lo < hi {
        let mid = lo + (hi - lo).div_ceil(2);
        if len_for(mid, 1) <= target_len {
            lo = mid;
        } else {
            hi = mid - 1;
        }
    }
    let addr_len = lo;
    let mut src_len = 1usize;
    while len_for(addr_len, src_len) < target_len {
        src_len += 1;
    }
    assert_eq!(len_for(addr_len, src_len), target_len);
    ("z".repeat(addr_len), "1".repeat(src_len))
}

fn run_import_stdin(db_url: &str, body: &str) -> TestResult<std::process::ExitStatus> {
    let mut child = Command::new(env!("CARGO_BIN_EXE_sources-app"))
        .args(["import", "-"])
        .env_remove("SOURCES_CONFIG")
        .env_remove("SOURCES_NATS_URL")
        .env("SOURCES_DATABASE_URL", db_url)
        .env("SOURCES_LOG_FORMAT", "json")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    if let Some(mut stdin) = child.stdin.take() {
        stdin.write_all(body.as_bytes())?;
    }
    let output = child.wait_with_output()?;
    assert!(!String::from_utf8_lossy(&output.stdout).contains("postgres://"));
    assert!(!String::from_utf8_lossy(&output.stderr).contains("postgres://"));
    Ok(output.status)
}

fn to_proto_ts(ts: chrono::DateTime<Utc>) -> prost_types::Timestamp {
    prost_types::Timestamp {
        seconds: ts.timestamp(),
        nanos: ts.timestamp_subsec_nanos() as i32,
    }
}

#[tokio::test]
#[ignore = "Требуются чистые SOURCES_TEST_URL, OPERATIONS_TEST_URL, NATS_URL и собранный operations-app"]
async fn sources_rpc_import_and_operations_integration() -> TestResult {
    let sources_db = env::var("SOURCES_TEST_URL")?;
    let operations_db = env::var("OPERATIONS_TEST_URL")?;
    let nats_url = env::var("NATS_URL")?;
    let ops_bin = operations_bin()?;

    let connection = messaging::connect(&nats_url).await?;
    let client = connection.client();
    let js = jetstream::new(client.clone());
    let mut commands = js.get_stream(COMMANDS_STREAM).await?;
    let _events = js.get_stream(EVENTS_STREAM).await?;
    let base_messages = commands.info().await?.state.messages;
    let base_seq = commands.info().await?.state.last_sequence;

    let sources_addr = free_addr()?;
    let ops_addr = free_addr()?;
    let consumer_name = format!("operations-52-{}", Uuid::new_v4().simple());

    let mut sources_svc = RunningService {
        name: "sources-app",
        child: Command::new(env!("CARGO_BIN_EXE_sources-app"))
            .arg("serve")
            .env_remove("SOURCES_CONFIG")
            .env("SOURCES_READINESS_ADDR", &sources_addr)
            .env("SOURCES_LOG_LEVEL", "info")
            .env("SOURCES_LOG_FORMAT", "json")
            .env("SOURCES_DATABASE_URL", &sources_db)
            .env("SOURCES_NATS_URL", &nats_url)
            .env("SOURCES_RPC_PLATFORM", "telegram")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?,
    };
    let mut ops_svc = RunningService {
        name: "operations-app",
        child: Command::new(ops_bin)
            .env_remove("OPERATIONS_CONFIG")
            .env("OPERATIONS_READINESS_ADDR", &ops_addr)
            .env("OPERATIONS_LOG_LEVEL", "info")
            .env("OPERATIONS_LOG_FORMAT", "json")
            .env("OPERATIONS_DATABASE_URL", &operations_db)
            .env("OPERATIONS_NATS_URL", &nats_url)
            .env("OPERATIONS_EVENTS_STREAM", EVENTS_STREAM)
            .env("OPERATIONS_EVENTS_CONSUMER", &consumer_name)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?,
    };
    wait_ready(&mut sources_svc, &sources_addr)?;
    wait_ready(&mut ops_svc, &ops_addr)?;

    let timeout = Some(StdDuration::from_secs(3));
    let temp_dir = env::temp_dir().join(format!("jh52-manifests-{}", Uuid::new_v4().simple()));
    fs::create_dir_all(&temp_dir)?;

    // 1. Пустой каталог: NOT_FOUND на оба RPC и отказ CreateOperation без создания операции.
    let empty_ver: GetRegistryVersionResponse = messaging::request(
        &client,
        GET_REGISTRY_VERSION_SUBJECT,
        &GetRegistryVersionRequest {},
        timeout,
    )
    .await?;
    assert!(empty_ver.registry_version.is_none());
    assert_eq!(
        empty_ver.error.as_ref().map(|e| e.code),
        Some(ErrorCode::NotFound as i32)
    );

    let missing_reg: GetRegistryResponse = messaging::request(
        &client,
        GET_REGISTRY_SUBJECT,
        &GetRegistryRequest {
            registry_version: Some(PbRegistryVersion {
                value: "missing-v0".into(),
            }),
        },
        timeout,
    )
    .await?;
    assert!(missing_reg.registry_version.is_none());
    #[allow(deprecated)]
    {
        assert!(missing_reg.addresses.is_empty());
    }
    assert!(missing_reg.entries.is_empty());
    assert_eq!(
        missing_reg.error.as_ref().map(|e| e.code),
        Some(ErrorCode::NotFound as i32)
    );

    let create_empty: CreateOperationResponse = messaging::request(
        &client,
        CREATE_OPERATION_SUBJECT,
        &CreateOperationRequest {
            request_id: Some(PbRequestId {
                value: format!("req-empty-{}", Uuid::new_v4()),
            }),
            executor: EXECUTOR.into(),
            operation_type: OPERATION_TYPE.into(),
        },
        timeout,
    )
    .await?;
    assert!(create_empty.operation_id.is_none());
    assert_eq!(
        create_empty.error.as_ref().map(|e| e.code),
        Some(ErrorCode::NotFound as i32)
    );
    let active_empty: GetActiveOperationResponse = messaging::request(
        &client,
        GET_ACTIVE_OPERATION_SUBJECT,
        &GetActiveOperationRequest {},
        timeout,
    )
    .await?;
    assert!(active_empty.operation.is_none());
    assert!(active_empty.error.is_none());

    // 2. Воспроизводимый импорт A (с алиасами, неразрешённым адресом и чужой площадкой other).
    let manifest_a = r#"{
        "schema_version": 1,
        "version": "tg-synth-A",
        "entries": [
            { "platform": "other", "address": "https://other.example/jobs/1", "source": "ext-1" },
            { "platform": "telegram", "address": "@AlphaChannel", "source": "1001" },
            { "platform": "telegram", "address": "https://t.me/alpha_alias", "source": "1001" },
            { "platform": "telegram", "address": "alpha_raw_name", "source": "1001" },
            { "platform": "telegram", "address": "@UnresolvedChannel", "source": null }
        ]
    }"#;
    let file_a = temp_dir.join("a.json");
    fs::write(&file_a, manifest_a)?;
    assert!(run_import_file(&sources_db, &file_a)?.0.success());
    // Повторный импорт той же версии идемпотентен.
    assert!(run_import_file(&sources_db, &file_a)?.0.success());
    // Импорт с тем же ключом версии, но другим составом завершается с ошибкой.
    let file_a_conflict = temp_dir.join("a-conflict.json");
    fs::write(
        &file_a_conflict,
        r#"{"schema_version":1,"version":"tg-synth-A","entries":[{"platform":"telegram","address":"@Other","source":"1002"}]}"#,
    )?;
    assert!(!run_import_file(&sources_db, &file_a_conflict)?.0.success());

    // 3. Проверка GetRegistryVersion, GetRegistry(A), NOT_FOUND и INVALID_ARGUMENT.
    let ver_a: GetRegistryVersionResponse = messaging::request(
        &client,
        GET_REGISTRY_VERSION_SUBJECT,
        &GetRegistryVersionRequest {},
        timeout,
    )
    .await?;
    assert!(ver_a.error.is_none());
    assert_eq!(
        ver_a.registry_version.as_ref().map(|v| v.value.as_str()),
        Some("tg-synth-A")
    );

    let reg_a: GetRegistryResponse = messaging::request(
        &client,
        GET_REGISTRY_SUBJECT,
        &GetRegistryRequest {
            registry_version: Some(PbRegistryVersion {
                value: "tg-synth-A".into(),
            }),
        },
        timeout,
    )
    .await?;
    assert!(reg_a.error.is_none());
    assert_eq!(
        reg_a.registry_version.as_ref().map(|v| v.value.as_str()),
        Some("tg-synth-A")
    );
    #[allow(deprecated)]
    {
        assert_eq!(
            reg_a.addresses,
            vec![
                "@AlphaChannel",
                "https://t.me/alpha_alias",
                "alpha_raw_name",
                "@UnresolvedChannel",
            ]
        );
    }
    assert_eq!(
        reg_a.entries,
        vec![
            RegistryEntry {
                address: "@AlphaChannel".into(),
                source_id: Some("1001".into()),
            },
            RegistryEntry {
                address: "https://t.me/alpha_alias".into(),
                source_id: Some("1001".into()),
            },
            RegistryEntry {
                address: "alpha_raw_name".into(),
                source_id: Some("1001".into()),
            },
            RegistryEntry {
                address: "@UnresolvedChannel".into(),
                source_id: None,
            },
        ]
    );

    let invalid_reg: GetRegistryResponse = messaging::request(
        &client,
        GET_REGISTRY_SUBJECT,
        &GetRegistryRequest {
            registry_version: Some(PbRegistryVersion { value: " ".into() }),
        },
        timeout,
    )
    .await?;
    assert_eq!(
        invalid_reg.error.as_ref().map(|e| e.code),
        Some(ErrorCode::InvalidArgument as i32)
    );
    assert!(invalid_reg.registry_version.is_none());
    #[allow(deprecated)]
    {
        assert!(invalid_reg.addresses.is_empty());
    }
    assert!(invalid_reg.entries.is_empty());

    // 4. Импорт версии только для чужой площадки other через stdin.
    let manifest_other = r#"{
        "schema_version": 1,
        "version": "other-only-X",
        "entries": [
            { "platform": "other", "address": "https://other.example/jobs/2", "source": "ext-2" }
        ]
    }"#;
    assert!(run_import_stdin(&sources_db, manifest_other)?.success());
    let still_a: GetRegistryVersionResponse = messaging::request(
        &client,
        GET_REGISTRY_VERSION_SUBJECT,
        &GetRegistryVersionRequest {},
        timeout,
    )
    .await?;
    assert_eq!(
        still_a.registry_version.as_ref().map(|v| v.value.as_str()),
        Some("tg-synth-A")
    );
    let other_reg: GetRegistryResponse = messaging::request(
        &client,
        GET_REGISTRY_SUBJECT,
        &GetRegistryRequest {
            registry_version: Some(PbRegistryVersion {
                value: "other-only-X".into(),
            }),
        },
        timeout,
    )
    .await?;
    assert_eq!(
        other_reg.error.as_ref().map(|e| e.code),
        Some(ErrorCode::NotFound as i32)
    );
    #[allow(deprecated)]
    {
        assert!(other_reg.addresses.is_empty());
    }
    assert!(other_reg.entries.is_empty());

    // 5. Создание операции 1 фиксирует версию A в команде JetStream.
    let req_a = format!("req-a-{}", Uuid::new_v4());
    let created_a: CreateOperationResponse = messaging::request(
        &client,
        CREATE_OPERATION_SUBJECT,
        &CreateOperationRequest {
            request_id: Some(PbRequestId {
                value: req_a.clone(),
            }),
            executor: EXECUTOR.into(),
            operation_type: OPERATION_TYPE.into(),
        },
        timeout,
    )
    .await?;
    assert!(created_a.error.is_none());
    let op1_id = created_a.operation_id.ok_or("missing op1 id")?.value;
    let raw_cmd1 = commands.get_raw_message(base_seq + 1).await?;
    let cmd1: LoadCommand = messaging::decode(&raw_cmd1.payload)?;
    assert_eq!(
        cmd1.operation_id.as_ref().map(|id| id.value.as_str()),
        Some(op1_id.as_str())
    );
    assert_eq!(
        cmd1.registry_version.as_ref().map(|v| v.value.as_str()),
        Some("tg-synth-A")
    );

    // 6. Публикация версии B через файл.
    let manifest_b = r#"{
        "schema_version": 1,
        "version": "tg-synth-B",
        "entries": [
            { "platform": "telegram", "address": "@BetaChannel", "source": "2001" },
            { "platform": "telegram", "address": "https://t.me/beta_alias", "source": "2001" },
            { "platform": "other", "address": "https://other.example/jobs/3", "source": "ext-3" },
            { "platform": "telegram", "address": "@BetaUnresolved", "source": null }
        ]
    }"#;
    let file_b = temp_dir.join("b.json");
    fs::write(&file_b, manifest_b)?;
    assert!(run_import_file(&sources_db, &file_b)?.0.success());

    let ver_b: GetRegistryVersionResponse = messaging::request(
        &client,
        GET_REGISTRY_VERSION_SUBJECT,
        &GetRegistryVersionRequest {},
        timeout,
    )
    .await?;
    assert_eq!(
        ver_b.registry_version.as_ref().map(|v| v.value.as_str()),
        Some("tg-synth-B")
    );
    let reg_a_after_b: GetRegistryResponse = messaging::request(
        &client,
        GET_REGISTRY_SUBJECT,
        &GetRegistryRequest {
            registry_version: Some(PbRegistryVersion {
                value: "tg-synth-A".into(),
            }),
        },
        timeout,
    )
    .await?;
    #[allow(deprecated)]
    {
        assert_eq!(reg_a_after_b.addresses, reg_a.addresses);
    }
    assert_eq!(reg_a_after_b.entries, reg_a.entries);

    // 7. Повтор req_a после публикации B сохраняет исходную операцию и версию A.
    let replay_a: CreateOperationResponse = messaging::request(
        &client,
        CREATE_OPERATION_SUBJECT,
        &CreateOperationRequest {
            request_id: Some(PbRequestId {
                value: req_a.clone(),
            }),
            executor: EXECUTOR.into(),
            operation_type: OPERATION_TYPE.into(),
        },
        timeout,
    )
    .await?;
    assert!(replay_a.error.is_none());
    assert_eq!(
        replay_a.operation_id.as_ref().map(|id| id.value.as_str()),
        Some(op1_id.as_str())
    );
    assert_eq!(commands.info().await?.state.messages, base_messages + 1);

    // 8. Завершаем op1 через реальный снимок JetStream EVENTS и снова повторяем req_a.
    let now = Utc::now().trunc_subsecs(6);
    let finished = StatusChanged {
        operation_id: Some(PbOperationId {
            value: op1_id.clone(),
        }),
        executor: EXECUTOR.into(),
        operation_type: OPERATION_TYPE.into(),
        revision: 1,
        observed_at: Some(to_proto_ts(now + Duration::seconds(5))),
        started_at: Some(to_proto_ts(now)),
        finished_at: Some(to_proto_ts(now + Duration::seconds(5))),
        status: OperationStatus::Completed as i32,
        processed: 4,
        total: Some(4),
        details: None,
        error: None,
        created_at: cmd1.created_at,
    };
    messaging::publish(
        &js,
        STATUS_CHANGED_SUBJECT,
        MessageId::generate(),
        &finished,
    )
    .await?;
    let wait_until = AsyncInstant::now() + StdDuration::from_secs(10);
    loop {
        let got: GetOperationResponse = messaging::request(
            &client,
            GET_OPERATION_SUBJECT,
            &GetOperationRequest {
                operation_id: Some(PbOperationId {
                    value: op1_id.clone(),
                }),
            },
            timeout,
        )
        .await?;
        let status = got
            .operation
            .and_then(|op| op.snapshot)
            .map(|snap| snap.status);
        if status == Some(OperationStatus::Completed as i32) {
            break;
        }
        if AsyncInstant::now() >= wait_until {
            return Err("operations-app did not apply COMPLETED snapshot for op1".into());
        }
        async_sleep(StdDuration::from_millis(50)).await;
    }

    let replay_after_done: CreateOperationResponse = messaging::request(
        &client,
        CREATE_OPERATION_SUBJECT,
        &CreateOperationRequest {
            request_id: Some(PbRequestId { value: req_a }),
            executor: EXECUTOR.into(),
            operation_type: OPERATION_TYPE.into(),
        },
        timeout,
    )
    .await?;
    assert_eq!(
        replay_after_done
            .operation_id
            .as_ref()
            .map(|id| id.value.as_str()),
        Some(op1_id.as_str())
    );
    assert_eq!(commands.info().await?.state.messages, base_messages + 1);

    // 9. Следующий самостоятельный запуск использует версию B и читает состав B.
    let created_b: CreateOperationResponse = messaging::request(
        &client,
        CREATE_OPERATION_SUBJECT,
        &CreateOperationRequest {
            request_id: Some(PbRequestId {
                value: format!("req-b-{}", Uuid::new_v4()),
            }),
            executor: EXECUTOR.into(),
            operation_type: OPERATION_TYPE.into(),
        },
        timeout,
    )
    .await?;
    assert!(created_b.error.is_none());
    let op2_id = created_b.operation_id.ok_or("missing op2 id")?.value;
    assert_ne!(op2_id, op1_id);
    assert_eq!(commands.info().await?.state.messages, base_messages + 2);

    let raw_cmd2 = commands.get_raw_message(base_seq + 2).await?;
    let cmd2: LoadCommand = messaging::decode(&raw_cmd2.payload)?;
    assert_eq!(
        cmd2.operation_id.as_ref().map(|id| id.value.as_str()),
        Some(op2_id.as_str())
    );
    let cmd2_version = cmd2
        .registry_version
        .ok_or("missing cmd2 registry_version")?;
    assert_eq!(cmd2_version.value, "tg-synth-B");

    let reg_b: GetRegistryResponse = messaging::request(
        &client,
        GET_REGISTRY_SUBJECT,
        &GetRegistryRequest {
            registry_version: Some(cmd2_version),
        },
        timeout,
    )
    .await?;
    assert!(reg_b.error.is_none());
    assert_eq!(
        reg_b.registry_version.as_ref().map(|v| v.value.as_str()),
        Some("tg-synth-B")
    );
    #[allow(deprecated)]
    {
        assert_eq!(
            reg_b.addresses,
            vec!["@BetaChannel", "https://t.me/beta_alias", "@BetaUnresolved",]
        );
    }
    assert_eq!(
        reg_b.entries,
        vec![
            RegistryEntry {
                address: "@BetaChannel".into(),
                source_id: Some("2001".into()),
            },
            RegistryEntry {
                address: "https://t.me/beta_alias".into(),
                source_id: Some("2001".into()),
            },
            RegistryEntry {
                address: "@BetaUnresolved".into(),
                source_id: None,
            },
        ]
    );

    // 10. Переразмерный манифест (JSON < 4 МиБ, но ответ > MAX_REGISTRY_RESPONSE_BYTES) отклоняется до публикации.
    let (over_addr, over_src) =
        build_entry_for_response_len("tg-oversized", MAX_REGISTRY_RESPONSE_BYTES + 1);
    let file_over = temp_dir.join("oversized.json");
    fs::write(
        &file_over,
        format!(
            r#"{{"schema_version":1,"version":"tg-oversized","entries":[{{"platform":"telegram","address":"{over_addr}","source":"{over_src}"}}]}}"#
        ),
    )?;
    let (over_status, over_stderr) = run_import_file(&sources_db, &file_over)?;
    assert!(!over_status.success());
    assert!(over_stderr.contains("NATS"));
    assert!(!over_stderr.contains("zzzz"));

    let still_b: GetRegistryVersionResponse = messaging::request(
        &client,
        GET_REGISTRY_VERSION_SUBJECT,
        &GetRegistryVersionRequest {},
        timeout,
    )
    .await?;
    assert_eq!(
        still_b.registry_version.as_ref().map(|v| v.value.as_str()),
        Some("tg-synth-B")
    );
    let not_published: GetRegistryResponse = messaging::request(
        &client,
        GET_REGISTRY_SUBJECT,
        &GetRegistryRequest {
            registry_version: Some(PbRegistryVersion {
                value: "tg-oversized".into(),
            }),
        },
        timeout,
    )
    .await?;
    assert_eq!(
        not_published.error.as_ref().map(|e| e.code),
        Some(ErrorCode::NotFound as i32)
    );

    // 11. Манифест ровно на границе MAX_REGISTRY_RESPONSE_BYTES проходит импорт и чтение по реальному NATS (max_payload = 1 МиБ).
    let (near_addr, near_src) =
        build_entry_for_response_len("tg-near-limit", MAX_REGISTRY_RESPONSE_BYTES);
    let file_near = temp_dir.join("near-limit.json");
    fs::write(
        &file_near,
        format!(
            r#"{{"schema_version":1,"version":"tg-near-limit","entries":[{{"platform":"telegram","address":"{near_addr}","source":"{near_src}"}}]}}"#
        ),
    )?;
    assert!(run_import_file(&sources_db, &file_near)?.0.success());
    let near_ver: GetRegistryVersionResponse = messaging::request(
        &client,
        GET_REGISTRY_VERSION_SUBJECT,
        &GetRegistryVersionRequest {},
        timeout,
    )
    .await?;
    assert_eq!(
        near_ver.registry_version.as_ref().map(|v| v.value.as_str()),
        Some("tg-near-limit")
    );
    let near_reg: GetRegistryResponse = messaging::request(
        &client,
        GET_REGISTRY_SUBJECT,
        &GetRegistryRequest {
            registry_version: Some(PbRegistryVersion {
                value: "tg-near-limit".into(),
            }),
        },
        timeout,
    )
    .await?;
    assert!(near_reg.error.is_none());
    assert_eq!(near_reg.entries.len(), 1);
    assert_eq!(near_reg.entries[0].address.len(), near_addr.len());
    assert_eq!(
        near_reg.entries[0].source_id.as_deref(),
        Some(near_src.as_str())
    );
    #[allow(deprecated)]
    {
        assert_eq!(near_reg.addresses.len(), 1);
        assert_eq!(near_reg.addresses[0].len(), near_addr.len());
    }

    // 12. Даже если переразмерная legacy-запись (~600 КиБ) попала в БД в обход CLI, RPC возвращает типизированный INTERNAL вместо таймаута.
    let direct_registry = Registry::new(Store::new(&sources_db)?);
    let db_over_addr = "z".repeat(600_000);
    direct_registry
        .publish(
            &Version("tg-db-oversized".into()),
            &[Entry {
                platform: Platform("telegram".into()),
                address: db_over_addr,
                source: Some(SourceId("3003".into())),
            }],
        )
        .await?;
    let db_over_resp: GetRegistryResponse = messaging::request(
        &client,
        GET_REGISTRY_SUBJECT,
        &GetRegistryRequest {
            registry_version: Some(PbRegistryVersion {
                value: "tg-db-oversized".into(),
            }),
        },
        timeout,
    )
    .await?;
    assert!(db_over_resp.registry_version.is_none());
    #[allow(deprecated)]
    {
        assert!(db_over_resp.addresses.is_empty());
    }
    assert!(db_over_resp.entries.is_empty());
    assert_eq!(
        db_over_resp.error.as_ref().map(|e| e.code),
        Some(ErrorCode::Internal as i32)
    );
    assert!(
        db_over_resp
            .error
            .as_ref()
            .map(|e| !e.message.contains("zzzz"))
            .unwrap_or(false)
    );

    let _ = fs::remove_dir_all(&temp_dir);
    // Сначала останавливаем сервисы, и только потом удаляем JetStream consumer Operations.
    sources_svc.stop_and_assert_clean()?;
    ops_svc.stop_and_assert_clean()?;
    let _ = js
        .get_stream(EVENTS_STREAM)
        .await?
        .delete_consumer(&consumer_name)
        .await;
    messaging::shutdown(connection).await?;
    Ok(())
}
