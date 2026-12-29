use async_nats::jetstream;
use chrono::{Duration, SubsecRound, Utc};
use contracts::{
    common::v1::{
        ErrorCode, OperationId as PbOperationId, RegistryVersion as PbRegistryVersion,
        RequestId as PbRequestId,
    },
    operations::v1::{
        CreateOperationRequest, CreateOperationResponse, GetOperationRequest, GetOperationResponse,
        OperationStatus, StatusChanged,
    },
    sources::v1::{
        GetRegistryRequest, GetRegistryResponse, GetRegistryVersionRequest,
        GetRegistryVersionResponse, RegistryEntry,
    },
    telegram::v1::LoadCommand,
};
use messaging::MessageId;
use std::{
    collections::BTreeMap,
    env, fs,
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    thread::sleep,
    time::{Duration as StdDuration, Instant},
};
use telegram_adapters::inbound::registry_io::{
    format_resolution_report, format_source_manifest, read_registry_input,
};
use telegram_application::{
    Error as TgError,
    registry::{ChannelResolver, LookupResult, export_unresolved_manifest, resolve_registry},
};
use telegram_domain::registry::{
    ChannelId, EntryOutcome, RegistryInputEntry, ResolvedChannel, ResolvedVia, UnresolvedReason,
    Username,
};
use tokio::time::{Instant as AsyncInstant, sleep as async_sleep};
use uuid::Uuid;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

const GET_REGISTRY_VERSION_SUBJECT: &str = "rpc.sources.v1.get_registry_version";
const GET_REGISTRY_SUBJECT: &str = "rpc.sources.v1.get_registry";
const CREATE_OPERATION_SUBJECT: &str = "rpc.operations.v1.create";
const GET_OPERATION_SUBJECT: &str = "rpc.operations.v1.get";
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

fn sibling_bin(env_override: &str, name: &str) -> TestResult<PathBuf> {
    if let Ok(path) = env::var(env_override) {
        return Ok(PathBuf::from(path));
    }
    let current = PathBuf::from(env!("CARGO_BIN_EXE_telegram-app"));
    let exe_name = if cfg!(windows) {
        format!("{name}.exe")
    } else {
        name.to_owned()
    };
    let sibling = current
        .parent()
        .ok_or("telegram-app binary has no parent directory")?
        .join(exe_name);
    if sibling.is_file() {
        return Ok(sibling);
    }
    Err(format!(
        "{name} binary not found; build it with `cargo build --locked -p {name}` or set {env_override}"
    )
    .into())
}

fn run_sources_import_file(sources_bin: &Path, db_url: &str, path: &Path) -> TestResult<bool> {
    let output = Command::new(sources_bin)
        .arg("import")
        .arg(path)
        .env_remove("SOURCES_CONFIG")
        .env_remove("SOURCES_NATS_URL")
        .env("SOURCES_DATABASE_URL", db_url)
        .env("SOURCES_LOG_FORMAT", "json")
        .output()?;
    assert!(!String::from_utf8_lossy(&output.stdout).contains("postgres://"));
    assert!(!String::from_utf8_lossy(&output.stderr).contains("postgres://"));
    Ok(output.status.success())
}

fn run_sources_import_stdin(sources_bin: &Path, db_url: &str, body: &str) -> TestResult<bool> {
    let mut child = Command::new(sources_bin)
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
    Ok(output.status.success())
}

fn to_proto_ts(ts: chrono::DateTime<Utc>) -> prost_types::Timestamp {
    prost_types::Timestamp {
        seconds: ts.timestamp(),
        nanos: ts.timestamp_subsec_nanos() as i32,
    }
}

fn cid(raw: i64) -> ChannelId {
    match ChannelId::new(raw) {
        Some(id) => id,
        None => panic!("invalid channel id {raw}"),
    }
}

fn uname(raw: &str) -> Username {
    match Username::parse(raw) {
        Some(u) => u,
        None => panic!("invalid username {raw}"),
    }
}

fn inputs_from_rpc_entries(entries: &[RegistryEntry]) -> TestResult<Vec<RegistryInputEntry>> {
    entries
        .iter()
        .map(|entry| {
            let expected_channel_id = match entry.source_id.as_deref() {
                Some(raw) => {
                    let parsed = raw
                        .parse::<i64>()
                        .map_err(|_| format!("invalid source_id in RPC entry: {raw}"))?;
                    Some(
                        ChannelId::new(parsed)
                            .ok_or_else(|| format!("non-positive source_id in RPC entry: {raw}"))?,
                    )
                }
                None => None,
            };
            Ok(RegistryInputEntry {
                original_address: entry.address.clone(),
                expected_channel_id,
            })
        })
        .collect()
}

fn ch(id: i64, main_name: Option<&str>, aliases: &[&str]) -> ResolvedChannel {
    ResolvedChannel {
        channel_id: cid(id),
        title: Some(format!("Synthetic {id}")),
        canonical_username: main_name.map(uname),
        active_usernames: aliases.iter().copied().map(uname).collect(),
    }
}

#[derive(Default)]
struct SyntheticResolver {
    by_username: BTreeMap<String, LookupResult>,
    by_id: BTreeMap<ChannelId, LookupResult>,
}

impl ChannelResolver for SyntheticResolver {
    async fn resolve_username(&self, username: &Username) -> Result<LookupResult, TgError> {
        Ok(self
            .by_username
            .get(username.as_str())
            .cloned()
            .unwrap_or(LookupResult::NotFound))
    }

    async fn resolve_channel_id(&self, channel_id: ChannelId) -> Result<LookupResult, TgError> {
        Ok(self
            .by_id
            .get(&channel_id)
            .cloned()
            .unwrap_or(LookupResult::AccessHashUnavailable))
    }
}

#[tokio::test]
#[ignore = "Требуются чистые SOURCES_TEST_URL, OPERATIONS_TEST_URL, NATS_URL и собранные sources-app и operations-app"]
async fn telegram_registry_export_tg01_replay_and_rename() -> TestResult {
    let sources_db = env::var("SOURCES_TEST_URL")?;
    let operations_db = env::var("OPERATIONS_TEST_URL")?;
    let nats_url = env::var("NATS_URL")?;
    let sources_bin = sibling_bin("SOURCES_BIN", "sources-app")?;
    let ops_bin = sibling_bin("OPERATIONS_BIN", "operations-app")?;

    let connection = messaging::connect(&nats_url).await?;
    let client = connection.client();
    let js = jetstream::new(client.clone());
    let mut commands = js.get_stream(COMMANDS_STREAM).await?;
    let _events = js.get_stream(EVENTS_STREAM).await?;
    let base_messages = commands.info().await?.state.messages;
    let base_seq = commands.info().await?.state.last_sequence;

    let sources_addr = free_addr()?;
    let ops_addr = free_addr()?;
    let consumer_name = format!("operations-57-{}", Uuid::new_v4().simple());

    let mut sources_svc = RunningService {
        name: "sources-app",
        child: Command::new(&sources_bin)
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
        child: Command::new(&ops_bin)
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
    let temp_dir = env::temp_dir().join(format!("jh57-manifests-{}", Uuid::new_v4().simple()));
    fs::create_dir_all(&temp_dir)?;
    let registry_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("registry");

    // 1. Версия A: малая синтетическая выборка + @SynthReclaimed (1004) и @SynthLoseAccess (1005) без сети Telegram.
    let sample_file = read_registry_input(&registry_dir.join("synthetic-sample.json"))
        .map_err(|e| format!("failed to read synthetic-sample.json: {e:?}"))?;
    let mut sample_inputs = sample_file
        .to_entries()
        .map_err(|e| format!("invalid synthetic entries: {e:?}"))?;
    assert_eq!(sample_inputs.len(), 10);
    sample_inputs.push(RegistryInputEntry {
        original_address: "@SynthReclaimed".into(),
        expected_channel_id: None,
    });
    sample_inputs.push(RegistryInputEntry {
        original_address: "@SynthLoseAccess".into(),
        expected_channel_id: None,
    });

    let mut resolver_a = SyntheticResolver::default();
    let alpha = ch(
        1001,
        Some("SynthAlpha"),
        &["synth_alpha_alias", "synth_alpha_raw"],
    );
    resolver_a
        .by_username
        .insert("synthalpha".into(), LookupResult::Channel(alpha.clone()));
    resolver_a.by_username.insert(
        "synth_alpha_alias".into(),
        LookupResult::Channel(alpha.clone()),
    );
    resolver_a
        .by_username
        .insert("synth_alpha_raw".into(), LookupResult::Channel(alpha));
    resolver_a.by_id.insert(
        cid(1002),
        LookupResult::Channel(ch(1002, Some("SynthTwo"), &[])),
    );
    resolver_a.by_id.insert(
        cid(1003),
        LookupResult::Channel(ch(1003, Some("SynthRenameMe"), &[])),
    );
    resolver_a.by_username.insert(
        "synthreclaimed".into(),
        LookupResult::Channel(ch(1004, Some("SynthReclaimed"), &[])),
    );
    resolver_a.by_username.insert(
        "synthloseaccess".into(),
        LookupResult::Channel(ch(1005, Some("SynthLoseAccess"), &[])),
    );
    resolver_a
        .by_username
        .insert("synthprivate".into(), LookupResult::AccessDenied);
    resolver_a
        .by_username
        .insert("synthmissing".into(), LookupResult::NotFound);
    resolver_a
        .by_username
        .insert("synthgroup".into(), LookupResult::NotBroadcastChannel);

    let resolved_a = resolve_registry(&resolver_a, "tg-t3-synth-A", &sample_inputs)
        .await
        .map_err(|e| format!("resolve A failed: {e:?}"))?;
    assert_eq!(resolved_a.summary.total_inputs, 12);
    assert_eq!(resolved_a.summary.resolved_inputs, 7);
    assert_eq!(resolved_a.summary.unique_channels, 5);
    assert_eq!(resolved_a.summary.alias_inputs, 2);
    assert_eq!(resolved_a.summary.unresolved_inputs, 5);
    assert_eq!(resolved_a.channels[0].original_addresses.len(), 3);
    assert_eq!(
        resolved_a
            .unresolved
            .iter()
            .map(|u| u.reason)
            .collect::<Vec<_>>(),
        vec![
            UnresolvedReason::AccessDenied,
            UnresolvedReason::NotFound,
            UnresolvedReason::NotBroadcastChannel,
            UnresolvedReason::MessageLink,
            UnresolvedReason::InviteNotAllowed,
        ]
    );
    let report_a =
        format_resolution_report(&resolved_a).map_err(|e| format!("report A failed: {e:?}"))?;
    assert!(!report_a.contains("access_hash"));

    let manifest_a_json = format_source_manifest(&resolved_a.to_source_manifest())
        .map_err(|e| format!("manifest A failed: {e:?}"))?;
    let manifest_a_path = temp_dir.join("manifest-a.json");
    fs::write(&manifest_a_path, &manifest_a_json)?;

    // 2. Экспорт через CLI sources-app import (файл, повтор файла, повтор stdin, конфликт).
    assert!(run_sources_import_file(
        &sources_bin,
        &sources_db,
        &manifest_a_path
    )?);
    assert!(run_sources_import_file(
        &sources_bin,
        &sources_db,
        &manifest_a_path
    )?);
    assert!(run_sources_import_stdin(
        &sources_bin,
        &sources_db,
        &manifest_a_json
    )?);

    let conflict_json = r#"{"schema_version":1,"version":"tg-t3-synth-A","entries":[{"platform":"telegram","address":"@Other","source":"9999"}]}"#;
    assert!(!run_sources_import_stdin(
        &sources_bin,
        &sources_db,
        conflict_json
    )?);

    // 3. Обратное чтение версии A по NATS RPC (entries с source_id и устаревший addresses без дублей).
    let expected_addresses_a: Vec<String> = sample_inputs
        .iter()
        .map(|entry| entry.original_address.clone())
        .collect();
    let expected_entries_a = vec![
        RegistryEntry {
            address: "@SynthAlpha".into(),
            source_id: Some("1001".into()),
        },
        RegistryEntry {
            address: "https://t.me/synth_alpha_alias".into(),
            source_id: Some("1001".into()),
        },
        RegistryEntry {
            address: "synth_alpha_raw".into(),
            source_id: Some("1001".into()),
        },
        RegistryEntry {
            address: "channel:1002".into(),
            source_id: Some("1002".into()),
        },
        RegistryEntry {
            address: "@SynthRenameMe".into(),
            source_id: Some("1003".into()),
        },
        RegistryEntry {
            address: "@SynthPrivate".into(),
            source_id: None,
        },
        RegistryEntry {
            address: "@SynthMissing".into(),
            source_id: None,
        },
        RegistryEntry {
            address: "@SynthGroup".into(),
            source_id: None,
        },
        RegistryEntry {
            address: "https://t.me/synth_alpha/42".into(),
            source_id: None,
        },
        RegistryEntry {
            address: "https://t.me/+synthInvite".into(),
            source_id: None,
        },
        RegistryEntry {
            address: "@SynthReclaimed".into(),
            source_id: Some("1004".into()),
        },
        RegistryEntry {
            address: "@SynthLoseAccess".into(),
            source_id: Some("1005".into()),
        },
    ];
    let ver_a: GetRegistryVersionResponse = messaging::request(
        &client,
        GET_REGISTRY_VERSION_SUBJECT,
        &GetRegistryVersionRequest {},
        timeout,
    )
    .await?;
    assert_eq!(
        ver_a.registry_version.as_ref().map(|v| v.value.as_str()),
        Some("tg-t3-synth-A")
    );
    let reg_a: GetRegistryResponse = messaging::request(
        &client,
        GET_REGISTRY_SUBJECT,
        &GetRegistryRequest {
            registry_version: Some(PbRegistryVersion {
                value: "tg-t3-synth-A".into(),
            }),
        },
        timeout,
    )
    .await?;
    assert!(reg_a.error.is_none());
    #[allow(deprecated)]
    {
        assert_eq!(reg_a.addresses, expected_addresses_a);
    }
    assert_eq!(reg_a.entries, expected_entries_a);

    // Неизвестная версия -> NOT_FOUND.
    let missing_resp: GetRegistryResponse = messaging::request(
        &client,
        GET_REGISTRY_SUBJECT,
        &GetRegistryRequest {
            registry_version: Some(PbRegistryVersion {
                value: "tg-missing".into(),
            }),
        },
        timeout,
    )
    .await?;
    assert_eq!(
        missing_resp.error.as_ref().map(|e| e.code),
        Some(ErrorCode::NotFound as i32)
    );

    // 4. TG-01: создаём операцию op1, фиксируется версия A.
    let req_a = format!("req-57-a-{}", Uuid::new_v4());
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
        cmd1.registry_version.as_ref().map(|v| v.value.as_str()),
        Some("tg-t3-synth-A")
    );

    // 5. Версия B: строим вход непосредственно из reg_a.entries (полученных по RPC, без хардкода ID),
    //    проверяя свободное переименование 1003, захват @SynthReclaimed каналом 2004 (включая дубликат
    //    без явного expected ID) и потерю доступа к ранее известному каналу 1005.
    let selected_from_a: Vec<RegistryEntry> = [
        "@SynthRenameMe",
        "@SynthReclaimed",
        "@SynthLoseAccess",
        "@SynthAlpha",
        "@SynthPrivate",
    ]
    .into_iter()
    .map(|addr| {
        reg_a
            .entries
            .iter()
            .find(|e| e.address == addr)
            .cloned()
            .ok_or_else(|| format!("missing {addr} in reg_a.entries"))
    })
    .collect::<Result<Vec<_>, _>>()?;
    let mut inputs_b = inputs_from_rpc_entries(&selected_from_a)?;
    inputs_b.push(RegistryInputEntry {
        original_address: "https://t.me/SynthRenamedNow".into(),
        expected_channel_id: None,
    });
    inputs_b.push(RegistryInputEntry {
        original_address: "https://t.me/synthreclaimed".into(),
        expected_channel_id: None,
    });
    inputs_b.push(RegistryInputEntry {
        original_address: "@SynthBrandNew".into(),
        expected_channel_id: None,
    });
    inputs_b.push(RegistryInputEntry {
        original_address: "@SynthStillUnknown".into(),
        expected_channel_id: None,
    });

    let mut resolver_b = SyntheticResolver::default();
    let renamed_1003 = ch(1003, Some("SynthRenamedNow"), &[]);
    let moved_1004 = ch(1004, Some("SynthMoved1004"), &[]);
    let new_owner_2004 = ch(2004, Some("SynthReclaimed"), &[]);
    resolver_b
        .by_username
        .insert("synthrenameme".into(), LookupResult::NotFound);
    resolver_b
        .by_id
        .insert(cid(1003), LookupResult::Channel(renamed_1003.clone()));
    resolver_b.by_username.insert(
        "synthrenamednow".into(),
        LookupResult::Channel(renamed_1003),
    );
    resolver_b
        .by_id
        .insert(cid(1004), LookupResult::Channel(moved_1004));
    resolver_b.by_username.insert(
        "synthreclaimed".into(),
        LookupResult::Channel(new_owner_2004),
    );
    resolver_b
        .by_username
        .insert("synthloseaccess".into(), LookupResult::AccessDenied);
    resolver_b.by_username.insert(
        "synthalpha".into(),
        LookupResult::Channel(ch(1001, Some("SynthAlpha"), &[])),
    );
    resolver_b
        .by_username
        .insert("synthprivate".into(), LookupResult::AccessDenied);
    resolver_b.by_username.insert(
        "synthbrandnew".into(),
        LookupResult::Channel(ch(3001, Some("SynthBrandNew"), &[])),
    );
    resolver_b
        .by_username
        .insert("synthstillunknown".into(), LookupResult::NotFound);

    let resolved_b = resolve_registry(&resolver_b, "tg-t3-synth-B", &inputs_b)
        .await
        .map_err(|e| format!("resolve B failed: {e:?}"))?;
    assert_eq!(
        resolved_b.entries[0].outcome,
        EntryOutcome::Resolved {
            channel_id: cid(1003),
            resolved_via: ResolvedVia::StableId,
            current_username: Some(uname("SynthRenamedNow")),
            renamed_from_input: true,
        }
    );
    assert_eq!(resolved_b.entries[1].bound_channel_id, Some(cid(1004)));
    assert_eq!(
        resolved_b.entries[1].outcome,
        EntryOutcome::Unresolved {
            reason: UnresolvedReason::OwnershipChanged {
                expected: cid(1004),
                actual: cid(2004),
            },
        }
    );
    assert_eq!(resolved_b.entries[2].bound_channel_id, Some(cid(1005)));
    assert_eq!(
        resolved_b.entries[2].outcome,
        EntryOutcome::Unresolved {
            reason: UnresolvedReason::AccessDenied,
        }
    );
    assert_eq!(resolved_b.entries[6].bound_channel_id, Some(cid(1004)));
    assert_eq!(
        resolved_b.entries[6].outcome,
        EntryOutcome::Unresolved {
            reason: UnresolvedReason::OwnershipChanged {
                expected: cid(1004),
                actual: cid(2004),
            },
        }
    );
    assert_eq!(
        resolved_b
            .channels
            .iter()
            .map(|c| c.channel_id)
            .collect::<Vec<_>>(),
        vec![cid(1003), cid(1001), cid(3001)]
    );
    assert_eq!(resolved_b.channels[0].original_addresses.len(), 2);
    assert_eq!(resolved_b.unresolved.len(), 5);

    let manifest_b = resolved_b.to_source_manifest();
    assert_eq!(
        manifest_b
            .entries
            .iter()
            .map(|e| e.source.as_deref())
            .collect::<Vec<_>>(),
        vec![
            Some("1003"),
            Some("1004"),
            Some("1005"),
            Some("1001"),
            None,
            Some("1003"),
            Some("1004"),
            Some("3001"),
            None,
        ]
    );
    let manifest_b_json =
        format_source_manifest(&manifest_b).map_err(|e| format!("manifest B failed: {e:?}"))?;
    assert!(run_sources_import_stdin(
        &sources_bin,
        &sources_db,
        &manifest_b_json
    )?);

    // Версия A остаётся неизменной (и entries, и deprecated addresses) после публикации B.
    let reg_a_after_b: GetRegistryResponse = messaging::request(
        &client,
        GET_REGISTRY_SUBJECT,
        &GetRegistryRequest {
            registry_version: Some(PbRegistryVersion {
                value: "tg-t3-synth-A".into(),
            }),
        },
        timeout,
    )
    .await?;
    #[allow(deprecated)]
    {
        assert_eq!(reg_a_after_b.addresses, expected_addresses_a);
    }
    assert_eq!(reg_a_after_b.entries, expected_entries_a);

    // Повтор req_a возвращает исходный op1 и не публикует новую команду.
    let replay_a: CreateOperationResponse = messaging::request(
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
        replay_a.operation_id.as_ref().map(|id| id.value.as_str()),
        Some(op1_id.as_str())
    );
    assert_eq!(commands.info().await?.state.messages, base_messages + 1);

    // Завершаем op1, создаём op2 — должна зафиксироваться версия B.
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
        processed: 10,
        total: Some(10),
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

    let created_b: CreateOperationResponse = messaging::request(
        &client,
        CREATE_OPERATION_SUBJECT,
        &CreateOperationRequest {
            request_id: Some(PbRequestId {
                value: format!("req-57-b-{}", Uuid::new_v4()),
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
    let raw_cmd2 = commands.get_raw_message(base_seq + 2).await?;
    let cmd2: LoadCommand = messaging::decode(&raw_cmd2.payload)?;
    assert_eq!(
        cmd2.registry_version.as_ref().map(|v| v.value.as_str()),
        Some("tg-t3-synth-B")
    );
    let reg_b: GetRegistryResponse = messaging::request(
        &client,
        GET_REGISTRY_SUBJECT,
        &GetRegistryRequest {
            registry_version: Some(PbRegistryVersion {
                value: "tg-t3-synth-B".into(),
            }),
        },
        timeout,
    )
    .await?;
    #[allow(deprecated)]
    {
        assert_eq!(
            reg_b.addresses,
            vec![
                "@SynthRenameMe",
                "@SynthReclaimed",
                "@SynthLoseAccess",
                "@SynthAlpha",
                "@SynthPrivate",
                "https://t.me/SynthRenamedNow",
                "https://t.me/synthreclaimed",
                "@SynthBrandNew",
                "@SynthStillUnknown",
            ]
        );
    }
    assert_eq!(
        reg_b.entries,
        vec![
            RegistryEntry {
                address: "@SynthRenameMe".into(),
                source_id: Some("1003".into()),
            },
            RegistryEntry {
                address: "@SynthReclaimed".into(),
                source_id: Some("1004".into()),
            },
            RegistryEntry {
                address: "@SynthLoseAccess".into(),
                source_id: Some("1005".into()),
            },
            RegistryEntry {
                address: "@SynthAlpha".into(),
                source_id: Some("1001".into()),
            },
            RegistryEntry {
                address: "@SynthPrivate".into(),
                source_id: None,
            },
            RegistryEntry {
                address: "https://t.me/SynthRenamedNow".into(),
                source_id: Some("1003".into()),
            },
            RegistryEntry {
                address: "https://t.me/synthreclaimed".into(),
                source_id: Some("1004".into()),
            },
            RegistryEntry {
                address: "@SynthBrandNew".into(),
                source_id: Some("3001".into()),
            },
            RegistryEntry {
                address: "@SynthStillUnknown".into(),
                source_id: None,
            },
        ]
    );

    // Повторное разрешение (версия C) напрямую из reg_b.entries не может подменить 1004 на 2004.
    let inputs_c = inputs_from_rpc_entries(&reg_b.entries)?;
    let resolved_c = resolve_registry(&resolver_b, "tg-t3-synth-C-check", &inputs_c)
        .await
        .map_err(|e| format!("resolve C failed: {e:?}"))?;
    assert_eq!(resolved_c.entries[1].bound_channel_id, Some(cid(1004)));
    assert_eq!(
        resolved_c.entries[1].outcome,
        EntryOutcome::Unresolved {
            reason: UnresolvedReason::OwnershipChanged {
                expected: cid(1004),
                actual: cid(2004),
            },
        }
    );
    assert_eq!(resolved_c.entries[2].bound_channel_id, Some(cid(1005)));
    assert_eq!(
        resolved_c.entries[2].outcome,
        EntryOutcome::Unresolved {
            reason: UnresolvedReason::AccessDenied,
        }
    );
    assert_eq!(resolved_c.entries[6].bound_channel_id, Some(cid(1004)));
    assert_eq!(
        resolved_c.entries[6].outcome,
        EntryOutcome::Unresolved {
            reason: UnresolvedReason::OwnershipChanged {
                expected: cid(1004),
                actual: cid(2004),
            },
        }
    );
    assert_eq!(
        resolved_c
            .channels
            .iter()
            .map(|c| c.channel_id)
            .collect::<Vec<_>>(),
        vec![cid(1003), cid(1001), cid(3001)]
    );

    // 6. Офлайн-проверка полного синтетического реестра (324 адреса, source = null) через CLI + RPC.
    let issue7_file = read_registry_input(&registry_dir.join("synthetic-bulk.json"))
        .map_err(|e| format!("failed to read synthetic-bulk.json: {e:?}"))?;
    let issue7_inputs = issue7_file
        .to_entries()
        .map_err(|e| format!("invalid issue7 entries: {e:?}"))?;
    assert_eq!(issue7_inputs.len(), 324);
    let issue7_manifest = export_unresolved_manifest("tg-t3-synthetic-bulk-dryrun", &issue7_inputs)
        .map_err(|e| format!("issue7 export failed: {e:?}"))?;
    let issue7_json = format_source_manifest(&issue7_manifest)
        .map_err(|e| format!("issue7 manifest format failed: {e:?}"))?;
    assert!(run_sources_import_stdin(
        &sources_bin,
        &sources_db,
        &issue7_json
    )?);
    let reg_issue7: GetRegistryResponse = messaging::request(
        &client,
        GET_REGISTRY_SUBJECT,
        &GetRegistryRequest {
            registry_version: Some(PbRegistryVersion {
                value: "tg-t3-synthetic-bulk-dryrun".into(),
            }),
        },
        timeout,
    )
    .await?;
    assert!(reg_issue7.error.is_none());
    let expected_issue7: Vec<String> = issue7_inputs
        .into_iter()
        .map(|entry| entry.original_address)
        .collect();
    #[allow(deprecated)]
    {
        assert_eq!(reg_issue7.addresses, expected_issue7);
    }
    assert_eq!(reg_issue7.entries.len(), expected_issue7.len());
    assert!(
        reg_issue7
            .entries
            .iter()
            .zip(expected_issue7.iter())
            .all(|(entry, addr)| &entry.address == addr && entry.source_id.is_none())
    );

    let _ = fs::remove_dir_all(&temp_dir);
    sources_svc.stop_and_assert_clean()?;
    ops_svc.stop_and_assert_clean()?;
    let _ = js
        .get_stream(EVENTS_STREAM)
        .await?
        .delete_consumer(&consumer_name)
        .await;
    Ok(())
}
