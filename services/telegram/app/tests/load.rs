//! S8/S10 на одноразовом стенде run_t4.py.
use async_nats::{Client, jetstream};
use contracts::{
    common::v1::{ErrorCode, OperationId, RequestId},
    operations::v1::{OperationStatus::*, *},
    telegram::v1::{prevent_execution_response::Result as Decision, *},
};
use futures_util::StreamExt;
use messaging::MessageId;
use prost::Message;
use std::{
    env,
    io::Write,
    path::PathBuf,
    process::{Child, Command, Stdio},
    time::Duration,
};
use tokio::time::{sleep, timeout};
use uuid::Uuid;
type Test<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;
const LOAD: &str = "cmd.telegram.v1.load";
const EVENTS: &str = "event.operations.v1.status_changed";

fn binary(name: &str) -> Command {
    Command::new(
        PathBuf::from(env!("CARGO_BIN_EXE_telegram-app"))
            .with_file_name(format!("{name}-app{}", env::consts::EXE_SUFFIX)),
    )
}

struct Service(Child);
impl Drop for Service {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn service(name: &str, scenario: &str) -> Test<Service> {
    let mut cmd = binary(name);
    if name == "telegram" {
        cmd.arg("serve-synthetic")
            .env("TELEGRAM_SCENARIO", scenario);
    }
    let mut svc = Service(cmd.stdout(Stdio::null()).spawn()?);
    let addr = env::var(format!("{}_READINESS_ADDR", name.to_uppercase()))?;
    for _ in 0..200 {
        if svc.0.try_wait()?.is_some() {
            return Err(format!("{name} exited early").into());
        }
        if std::net::TcpStream::connect(&addr).is_ok() {
            return Ok(svc);
        }
        sleep(Duration::from_millis(50)).await;
    }
    Err(format!("{name} readiness").into())
}

fn import(body: &str) -> Test {
    let mut child = binary("sources")
        .args(["import", "-"])
        .stdin(Stdio::piped())
        .spawn()?;
    child
        .stdin
        .take()
        .ok_or("stdin")?
        .write_all(body.as_bytes())?;
    assert!(child.wait()?.success());
    Ok(())
}

async fn create(c: &Client) -> Test<OperationId> {
    let r: CreateOperationResponse = messaging::request(
        c,
        "rpc.operations.v1.create",
        &CreateOperationRequest {
            request_id: Some(RequestId {
                value: Uuid::new_v4().to_string(),
            }),
            executor: "telegram".into(),
            operation_type: "load".into(),
        },
        None,
    )
    .await?;
    assert_eq!(r.error, None);
    r.operation_id.ok_or("id".into())
}

async fn wait_status(c: &Client, id: &OperationId, status: OperationStatus) -> Test<StatusChanged> {
    // S9 допускает два последовательных таймаута ConfirmAttachment по 5 секунд.
    for _ in 0..400 {
        let r: GetOperationResponse = messaging::request(
            c,
            "rpc.operations.v1.get",
            &GetOperationRequest {
                operation_id: Some(id.clone()),
            },
            None,
        )
        .await?;
        let s = r.operation.and_then(|o| o.snapshot).ok_or("snapshot")?;
        if s.status() == status {
            return Ok(s);
        }
        sleep(Duration::from_millis(50)).await;
    }
    Err(format!("no {status:?}").into())
}

async fn prevent(c: &Client, id: &OperationId) -> Test<Decision> {
    let reply: PreventExecutionResponse = messaging::request(
        c,
        "rpc.telegram.v1.prevent_execution",
        &PreventExecutionRequest {
            operation_id: Some(id.clone()),
        },
        None,
    )
    .await?;
    assert_eq!(reply.operation_id.as_ref(), Some(id));
    reply.result.ok_or("decision".into())
}

async fn next(tap: &mut async_nats::Subscriber) -> Test<async_nats::Message> {
    timeout(Duration::from_secs(40), tap.next())
        .await?
        .ok_or("no event".into())
}

#[tokio::test]
#[ignore = "Только services/telegram/app/tests/run_t4.py"]
async fn synthetic_load() -> Test {
    let connection = messaging::connect(&env::var("NATS_URL")?).await?;
    let c = connection.client();
    let name = env::var("T4_SERVER")?;
    assert!(name.starts_with("telegram-t4-") && c.server_info().server_name == name);
    let js = jetstream::new(c.clone());
    let events = js.get_stream("EVENTS").await?;
    let mut commands = c.subscribe(LOAD).await?;
    let mut tap = c.subscribe(EVENTS).await?;
    c.flush().await?;
    import(
        r#"{"schema_version":1,"version":"a","entries":[{"platform":"telegram","address":"@alpha","source":"41"},{"platform":"telegram","address":"@alias","source":"41"},{"platform":"telegram","address":"@beta","source":"42"}]}"#,
    )?;
    let _sources = service("sources", "").await?;
    let ops = service("operations", "").await?;
    let id = create(&c).await?;
    let cmd = LoadCommand::decode(next(&mut commands).await?.payload)?;
    assert_eq!(cmd.operation_id.as_ref(), Some(&id));
    drop(ops);
    import(
        r#"{"schema_version":1,"version":"b","entries":[{"platform":"telegram","address":"@other","source":"43"}]}"#,
    )?;

    // Брокер сохраняет первую ревизию без PubAck. Повтор не меняет ни байта.
    let normal = events.cached_info().config.clone();
    let mut fault = normal.clone();
    fault.no_ack = true;
    js.update_stream(&fault).await?;
    let worker = service("telegram", "normal").await?;
    let first = next(&mut tap).await?;
    js.update_stream(&normal).await?;
    let retry = next(&mut tap).await?;
    assert_eq!(first.payload, retry.payload);
    assert_eq!(
        MessageId::from_headers(first.headers.as_ref())?,
        MessageId::from_headers(retry.headers.as_ref())?
    );
    let mut last = StatusChanged::decode(first.payload)?;
    assert_eq!(
        (last.revision, last.total, last.status()),
        (1, None, Running)
    );
    loop {
        let msg = next(&mut tap).await?;
        let s = StatusChanged::decode(msg.payload)?;
        assert_eq!(s.revision, last.revision + 1);
        assert!(s.processed >= last.processed);
        last = s;
        if last.status() != Running {
            break;
        }
    }
    assert_eq!(
        (last.status(), last.processed, last.total),
        (Completed, 2, Some(2))
    );
    assert_eq!(
        LoadSummary::decode(last.details.as_ref().ok_or("summary")?.value.as_slice())?
            .channels_empty,
        2
    );
    // Удаляем промежуточный снимок до возвращения Operations.
    assert!(events.delete_message(2).await?);
    let _ops = service("operations", "").await?;
    assert_eq!(wait_status(&c, &id, Completed).await?.processed, 2);
    messaging::publish(&js, LOAD, MessageId::generate(), &cmd).await?;
    assert_eq!(
        prevent(&c, &id).await?,
        Decision::Finished(Box::new(last.clone()))
    );

    // Пока COMMANDS отклоняет запись, Operations может получить устойчивый запрет.
    let original = js
        .get_stream("COMMANDS")
        .await?
        .cached_info()
        .config
        .clone();
    let mut unavailable = original.clone();
    unavailable.max_message_size = 1;
    js.update_stream(&unavailable).await?;
    let mut delayed = c.subscribe(LOAD).await?;
    c.flush().await?;
    let blocked = create(&c).await?;
    let mut late = LoadCommand::decode(next(&mut delayed).await?.payload)?;
    assert_eq!(late.operation_id.as_ref(), Some(&blocked));
    let result: InterruptOperationResponse = messaging::request(
        &c,
        "rpc.operations.v1.interrupt",
        &InterruptOperationRequest {
            operation_id: Some(blocked.clone()),
        },
        None,
    )
    .await?;
    assert!(matches!(
        result.result,
        Some(interrupt_operation_response::Result::Operation(_))
    ));
    wait_status(&c, &blocked, Interrupted).await?;
    js.update_stream(&original).await?;
    assert!(matches!(
        prevent(&c, &blocked).await?,
        Decision::Prevented(_)
    ));
    drop(worker);
    messaging::publish(&js, LOAD, MessageId::generate(), &late).await?;
    let expired = OperationId {
        value: Uuid::new_v4().to_string(),
    };
    late.operation_id = Some(expired.clone());
    late.created_at = Some((std::time::SystemTime::now() - Duration::from_secs(86401)).into());
    late.expires_at = late.created_at.map(|mut ts| {
        ts.seconds += 86400;
        ts
    });
    messaging::publish(&js, LOAD, MessageId::generate(), &late).await?;
    let worker = service("telegram", "flood").await?;
    let mut commands = c.subscribe(LOAD).await?;
    c.flush().await?;
    let second = create(&c).await?;
    let cmd2 = LoadCommand::decode(next(&mut commands).await?.payload)?;
    assert_eq!(cmd2.operation_id.as_ref(), Some(&second));
    let started = StatusChanged::decode(next(&mut tap).await?.payload)?;
    assert_eq!(started.operation_id.as_ref(), Some(&second));
    assert!(matches!(
        prevent(&c, &blocked).await?,
        Decision::Prevented(_)
    ));
    assert!(matches!(
        prevent(&c, &expired).await?,
        Decision::Prevented(_)
    ));
    let interrupt: InterruptOperationResponse = messaging::request(
        &c,
        "rpc.operations.v1.interrupt",
        &InterruptOperationRequest {
            operation_id: Some(second.clone()),
        },
        None,
    )
    .await?;
    assert!(
        matches!(interrupt.result,Some(interrupt_operation_response::Result::Error(e)) if e.code()==ErrorCode::AlreadyExists)
    );
    messaging::publish(&js, LOAD, MessageId::generate(), &cmd2).await?;
    let update = StatusChanged::decode(next(&mut tap).await?.payload)?;
    assert_eq!(
        (update.status(), update.total, update.processed),
        (Running, Some(1), 0)
    );
    js.update_stream(&fault).await?;
    let unconfirmed = next(&mut tap).await?;
    let heartbeat = StatusChanged::decode(unconfirmed.payload.clone())?;
    assert_eq!(heartbeat.revision, update.revision + 1);
    assert_eq!(heartbeat.processed, 0);
    assert!(
        heartbeat.observed_at.ok_or("time")?.seconds - update.observed_at.ok_or("time")?.seconds
            >= 29
    );
    drop(worker);
    js.update_stream(&normal).await?;
    let worker = service("telegram", "normal").await?;
    let recovered = next(&mut tap).await?;
    assert_eq!(unconfirmed.payload, recovered.payload);
    assert_eq!(
        MessageId::from_headers(unconfirmed.headers.as_ref())?,
        MessageId::from_headers(recovered.headers.as_ref())?
    );
    assert_eq!(wait_status(&c, &second, Interrupted).await?.processed, 0);
    messaging::publish(&js, LOAD, MessageId::generate(), &cmd2).await?;
    // Новый ID с тем же аккаунтом наследует остаток FLOOD_WAIT. Старт
    // и актуализации разрешены, обработка канала до срока запрещена.
    let interrupted = StatusChanged::decode(next(&mut tap).await?.payload)?;
    assert_eq!(interrupted.status(), Interrupted);
    assert_eq!(interrupted.operation_id.as_ref(), Some(&second));
    let resumed = create(&c).await?;
    assert_ne!(resumed, second);
    let mut revision = 0;
    let finished = loop {
        let s = StatusChanged::decode(next(&mut tap).await?.payload)?;
        assert_eq!(s.operation_id.as_ref(), Some(&resumed));
        revision += 1;
        assert_eq!(s.revision, revision);
        if s.status() == Completed {
            break s;
        }
        assert_eq!((s.status(), s.processed), (Running, 0));
    };
    let elapsed = std::time::SystemTime::try_from(finished.finished_at.ok_or("finished")?)?
        .duration_since(started.started_at.ok_or("started")?.try_into()?)?;
    println!("S8 FLOOD_WAIT_60 across restart elapsed={elapsed:?}");
    assert!(elapsed >= Duration::from_secs(60));
    assert_eq!(wait_status(&c, &resumed, Completed).await?.processed, 1);
    assert_eq!(wait_status(&c, &second, Interrupted).await?.processed, 0);
    drop(worker);
    let _worker = service("telegram", "revoked").await?;
    let third = create(&c).await?;
    let failed = wait_status(&c, &third, Failed).await?;
    assert!(failed.error.is_some());
    assert_eq!(prevent(&c, &id).await?, Decision::Finished(Box::new(last)));
    let mut durable = messaging::consumer(&js, "COMMANDS", "telegram", LOAD).await?;
    let mut stream = js.get_stream("COMMANDS").await?;
    assert_eq!(
        durable.info().await?.ack_floor.stream_sequence,
        stream.info().await?.state.last_sequence
    );
    Ok(())
}

#[path = "history/mod.rs"]
mod history;
