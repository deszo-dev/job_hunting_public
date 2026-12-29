//! O6. Публичные контракты и реальный процесс Operations. Только run_o6.py.
mod executor;
mod support;

use async_nats::{Client, jetstream};
use contracts::{
    common::v1::{Error, ErrorCode, OperationId, RegistryVersion, RequestId},
    operations::v1::{
        OperationStatus::{Completed, Failed, Interrupted, Pending, Running},
        interrupt_operation_response::Result as Interrupt,
        *,
    },
    telegram::v1::{LoadCommand, LoadSummary},
};
use executor::*;
use futures_util::StreamExt;
use messaging::MessageId;
use prost::Message;
use std::{
    env,
    time::{Duration, SystemTime},
};
use support::*;
use tokio::time::{sleep, timeout};

type Test<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;
const CREATE: &str = "rpc.operations.v1.create";
const LOAD: &str = "cmd.telegram.v1.load";
const RAW_ERROR: &str = "o6-private-marker";

#[tokio::test]
#[ignore = "Только на одноразовом стенде services/operations/app/tests/run_o6.py"]
async fn operations() -> Test {
    let name = env::var("O6_SERVER")?;
    let connection = messaging::connect(&env::var("NATS_URL")?).await?;
    let c = connection.client();
    assert!(name.starts_with("operations-o6-") && c.server_info().server_name == name);
    let js = jetstream::new(c.clone());
    let mut stream = js.get_stream("COMMANDS").await?;
    assert_eq!(stream.info().await?.state.messages, 0);
    let kv = js
        .create_key_value(jetstream::kv::Config {
            bucket: "executor".into(),
            ..Default::default()
        })
        .await?;
    let consumer = stream
        .create_consumer(jetstream::consumer::pull::Config {
            durable_name: Some("executor".into()),
            filter_subject: LOAD.into(),
            ack_policy: jetstream::consumer::AckPolicy::Explicit,
            ack_wait: Duration::from_secs(3),
            ..Default::default()
        })
        .await?;
    let requests = c.subscribe("rpc.sources.v1.get_registry_version").await?;
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let source_task = tokio::spawn(source(c.clone(), requests, stopped));
    c.flush().await?;
    let (app, id) = recovery(&c, &js).await?;
    let completed = finish(&c, &js, &consumer, &kv, &id).await?;
    let failed = conflict(&c, &js, &consumer, &kv).await?;
    let interrupted = prevent(&c, &js, &consumer, &kv).await?;
    let expired = expiry(&c, &consumer, &kv).await?;

    assert_eq!(active(&c).await?, None);
    assert_eq!(
        history(&c).await?,
        [expired, interrupted, failed, completed]
    );
    assert_eq!(stream.info().await?.state.messages, 4);
    stop.send(()).map_err(|_| "Source отключён")?;
    assert_eq!(source_task.await??, 4);
    let events = app.crash()?;
    assert!(events.iter().any(|e| e == "command_recovered"));
    assert!(events.iter().any(|e| e == "snapshot_applied"));
    println!("O6 history=4 commands=4 source_calls=4 active=none log_markers=0");
    messaging::shutdown(connection).await?;
    Ok(())
}

async fn attempt(tap: &mut async_nats::Subscriber) -> Test<async_nats::Message> {
    Ok(timeout(Duration::from_secs(12), tap.next())
        .await?
        .ok_or("Нет публикации")?)
}

async fn recovery(c: &Client, js: &jetstream::Context) -> Test<(App, OperationId)> {
    let mut stream = js.get_stream("COMMANDS").await?;
    let normal = stream.cached_info().config.clone();
    let mut fault = normal.clone();
    fault.max_message_size = 1;
    js.update_stream(&fault).await?;
    let mut tap = c.subscribe(LOAD).await?;
    c.flush().await?;
    let app = App::start().await?;
    assert!(history(c).await?.is_empty());
    assert!(active(c).await?.is_none());

    // Реальный запрос с reply-to без подписчика. Не извлекаем ID из ответа.
    c.publish_with_reply_and_headers(
        CREATE,
        c.new_inbox(),
        MessageId::generate().headers(),
        request("lost").encode_to_vec().into(),
    )
    .await?;
    let first = attempt(&mut tap).await?;
    let id = LoadCommand::decode(first.payload.clone())?
        .operation_id
        .ok_or("Нет ID")?;
    let cmd = decode(&first, &id, "v1")?;
    let pending = get(c, &id).await?;
    check_status(&pending, Pending, 0)?;
    assert_eq!(pending.registry_version, cmd.registry_version);
    assert_eq!(
        pending.snapshot.as_ref().and_then(|s| s.created_at),
        cmd.created_at
    );
    assert_eq!(active(c).await?, Some(pending.clone()));
    assert_eq!(success(create(c, "lost").await?)?, id);
    same_command(&first, &attempt(&mut tap).await?)?;
    app.crash()?;
    assert_eq!(stream.info().await?.state.messages, 0);
    println!("O6 lost_response replay=same_id rejected_publish pending=v1 stored=0");

    // После рестарта брокер сохраняет команду, но не присылает PubAck.
    fault = normal.clone();
    fault.no_ack = true;
    js.update_stream(&fault).await?;
    let mut unconfirmed = c.subscribe(LOAD).await?;
    c.flush().await?;
    let app = App::start().await?;
    same_command(&first, &attempt(&mut unconfirmed).await?)?;
    // Дожидаемся повтора после таймаута PubAck до второго падения.
    same_command(&first, &attempt(&mut unconfirmed).await?)?;
    assert_eq!(stream.info().await?.state.messages, 1);
    app.crash()?;
    js.update_stream(&normal).await?;
    let mut confirmed = c.subscribe(LOAD).await?;
    c.flush().await?;
    let app = App::start().await?;
    same_command(&first, &attempt(&mut confirmed).await?)?;
    assert_eq!(stream.info().await?.state.messages, 1);
    assert_eq!(get(c, &id).await?, pending);
    println!("O6 restart=2 lost_puback retry=same_uuid_and_body stored=1 ttl=86400");
    Ok((app, id))
}

async fn finish(
    c: &Client,
    js: &jetstream::Context,
    consumer: &jetstream::consumer::PullConsumer,
    kv: &jetstream::kv::Store,
    id: &OperationId,
) -> Test<Operation> {
    let msg = command(consumer).await?;
    let cmd = decode(&msg, id, "v1")?;
    assert_eq!(
        accept(kv, &cmd, SystemTime::now().into()).await?,
        Delivery::Start
    );
    // Принятие зафиксировано. Первую доставку не подтверждаем.
    let retry = command(consumer).await?;
    assert!(retry.info()?.delivered >= 2);
    same_command(&msg, &retry)?;
    assert_eq!(
        accept(kv, &cmd, SystemTime::now().into()).await?,
        Delivery::Duplicate
    );
    messaging::ack(&retry).await?;
    assert_eq!(
        accept(kv, &cmd, cmd.expires_at.ok_or("Нет срока")?).await?,
        Delivery::Duplicate
    );
    println!("O6 lost_ack redelivery=true starts=1");

    let running = snapshot(&cmd, 1, Running);
    emit(js, &running).await?;
    let fresh = get(c, id).await?;
    check_status(&fresh, Running, 1)?;
    assert!(!fresh.is_stale);
    assert_eq!(active(c).await?, Some(fresh.clone()));
    println!("O6 RUNNING waiting_for_stale=121s");
    sleep(Duration::from_secs(121)).await;
    let mut stale = fresh;
    stale.is_stale = true;
    assert_eq!(get(c, id).await?, stale);
    assert_eq!(active(c).await?, Some(stale.clone()));
    assert!(
        matches!(interrupt(c, id).await?, Interrupt::Error(e) if e.code() == ErrorCode::Unavailable)
    );
    assert!(
        matches!(controlled_interrupt(c, kv, id, false).await?, Interrupt::Error(e) if e.code() == ErrorCode::AlreadyExists)
    );
    assert_eq!(get(c, id).await?, stale);
    let delayed = snapshot(&cmd, 2, Running);
    emit(js, &snapshot(&cmd, 3, Running)).await?;
    emit(js, &delayed).await?;
    let resumed = get(c, id).await?;
    check_status(&resumed, Running, 3)?;
    assert!(!resumed.is_stale);
    println!("O6 stale=true unavailable=UNAVAILABLE active=ALREADY_EXISTS fresh_revision=3");

    emit(js, &snapshot(&cmd, 4, Completed)).await?;
    let done = get(c, id).await?;
    check_status(&done, Completed, 4)?;
    check_summary(&done, 2, 0)?;
    emit(js, &snapshot(&cmd, 5, Failed)).await?;
    assert_eq!(get(c, id).await?, done);
    assert_eq!(success(create(c, "lost").await?)?, *id);
    assert!(active(c).await?.is_none());
    println!("O6 COMPLETED processed=2/2 late_failure=ignored replay=same_id");
    Ok(done)
}

fn check_summary(op: &Operation, with_data: u64, failed: u64) -> Test {
    let result = op.snapshot.as_ref().ok_or("Нет итога")?;
    assert_eq!((result.processed, result.total), (2, Some(2)));
    let details = result.details.as_ref().ok_or("Нет сводки")?;
    assert_eq!(
        details.type_url,
        "type.googleapis.com/telegram.v1.LoadSummary"
    );
    let summary = LoadSummary::decode(details.value.as_slice())?;
    assert_eq!(summary.channels_with_data, with_data);
    assert_eq!(summary.channels_failed, failed);
    Ok(())
}

#[test]
fn missing_failure_summary_is_rejected() -> Test {
    let mut failed = Operation {
        snapshot: Some(snapshot(&LoadCommand::default(), 2, Failed)),
        ..Default::default()
    };
    check_summary(&failed, 0, 2)?;
    failed.snapshot.as_mut().ok_or("Нет снимка")?.details = None;
    assert!(check_summary(&failed, 0, 2).is_err());
    Ok(())
}

async fn conflict(
    c: &Client,
    js: &jetstream::Context,
    consumer: &jetstream::consumer::PullConsumer,
    kv: &jetstream::kv::Store,
) -> Test<Operation> {
    let (a, b) = tokio::try_join!(create(c, "a"), create(c, "b"))?;
    let (winner, loser) = if a.error.is_none() { (a, b) } else { (b, a) };
    let id = success(winner)?;
    assert_eq!(loser.active_operation_id.as_ref(), Some(&id));
    assert!(loser.operation_id.is_none());
    assert_eq!(
        loser.error.ok_or("Нет конфликта")?.code(),
        ErrorCode::AlreadyExists
    );
    let msg = command(consumer).await?;
    let cmd = decode(&msg, &id, "v2")?;
    assert_eq!(
        accept(kv, &cmd, SystemTime::now().into()).await?,
        Delivery::Start
    );
    messaging::ack(&msg).await?;
    emit(js, &snapshot(&cmd, 2, Failed)).await?;
    let failed = get(c, &id).await?;
    check_status(&failed, Failed, 2)?;
    assert_eq!(failed.registry_version, cmd.registry_version);
    let error = failed
        .snapshot
        .as_ref()
        .and_then(|s| s.error.as_ref())
        .ok_or("Нет ошибки")?;
    assert_eq!(error.code(), ErrorCode::Unavailable);
    assert_eq!(error.message, "operation failed: upstream unavailable");
    check_summary(&failed, 0, 2)?;
    let rows = history(c).await?;
    let latest = rows.first().ok_or("Нет FAILED в истории")?;
    check_summary(latest, 0, 2)?;
    assert_eq!(latest, &failed);
    println!(
        "O6 concurrent=ALREADY_EXISTS registry=v2 FAILED sanitized=true processed=2/2 channels_failed=2 channels_with_data=0 history=ok"
    );
    Ok(failed)
}

async fn prevent(
    c: &Client,
    js: &jetstream::Context,
    consumer: &jetstream::consumer::PullConsumer,
    kv: &jetstream::kv::Store,
) -> Test<Operation> {
    let id = success(create(c, "prevent").await?)?;
    assert!(
        matches!(controlled_interrupt(c, kv, &id, true).await?, Interrupt::Error(e) if e.code() == ErrorCode::DeadlineExceeded)
    );
    check_status(&get(c, &id).await?, Pending, 0)?;
    let reopened = js.get_key_value("executor").await?;
    let Interrupt::Operation(result) = controlled_interrupt(c, &reopened, &id, false).await? else {
        return Err("Запрет не подтверждён".into());
    };
    check_status(&result, Interrupted, 0)?;
    let msg = command(consumer).await?;
    let cmd = decode(&msg, &id, "v2")?;
    assert_eq!(
        accept(&reopened, &cmd, SystemTime::now().into()).await?,
        Delivery::Prevented
    );
    messaging::ack(&msg).await?;
    emit(js, &snapshot(&cmd, 99, Completed)).await?;
    assert_eq!(get(c, &id).await?, *result);
    println!(
        "O6 prevent_timeout=PENDING confirmed=INTERRUPTED late_starts=0 late_snapshot=ignored"
    );
    Ok(*result)
}

async fn expiry(
    c: &Client,
    consumer: &jetstream::consumer::PullConsumer,
    kv: &jetstream::kv::Store,
) -> Test<Operation> {
    let id = success(create(c, "expired").await?)?;
    let msg = command(consumer).await?;
    let cmd = decode(&msg, &id, "v2")?;
    assert_eq!(
        accept(kv, &cmd, cmd.expires_at.ok_or("Нет срока")?).await?,
        Delivery::Expired
    );
    messaging::ack(&msg).await?;
    check_status(&get(c, &id).await?, Pending, 0)?;
    let Interrupt::Operation(result) = controlled_interrupt(c, kv, &id, false).await? else {
        return Err("Не удалось завершить запуск".into());
    };
    check_status(&result, Interrupted, 0)?;
    println!("O6 at_deadline starts=0 timeout_only=PENDING confirmed=INTERRUPTED");
    Ok(*result)
}
