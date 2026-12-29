use async_nats::jetstream::{
    self,
    consumer::{AckPolicy, DeliverPolicy, PullConsumer, pull},
};
use chrono::Duration;
use contracts::{
    common::v1::{Error as ProtoError, ErrorCode, OperationId as ProtoOperationId},
    operations::v1::{OperationStatus, StatusChanged},
    telegram::v1::LoadSummary,
};
use diesel::{Connection, PgConnection};
use diesel_migrations::{MigrationHarness, embed_migrations};
use futures_util::StreamExt;
use messaging::{MessageId, connect, publish, shutdown};
use operations_adapters::{
    inbound::snapshots::{
        EVENTS_STREAM, SNAPSHOTS_CONSUMER, STATUS_CHANGED_SUBJECT, open_consumer, serve_snapshots,
    },
    outbound::postgres::Store,
};
use operations_application::{
    ApplySnapshot, Creation, LOAD_OPERATION_TYPE, Prevented, ReadOperations, SnapshotDisposition,
    TELEGRAM_EXECUTOR, WriteOperations,
};
use operations_domain::{
    Details, Failure, Launch, OperationId, RegistryVersion, RequestId, Status, Timestamp,
};
use prost::Message;
use std::{
    env,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration as StdDuration,
};
use tokio::{
    io::copy_bidirectional,
    net::{TcpListener, TcpStream},
    sync::watch,
    time::{Instant, sleep, timeout},
};
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error + Send + Sync>>;

const MIGRATIONS: diesel_migrations::EmbeddedMigrations = embed_migrations!("migrations");

fn proto_ts(at: Timestamp) -> Option<prost_types::Timestamp> {
    Some(prost_types::Timestamp {
        seconds: at.timestamp(),
        nanos: i32::try_from(at.timestamp_subsec_nanos()).ok()?,
    })
}

fn launch(n: u128, key: &str) -> Launch {
    Launch {
        id: OperationId(Uuid::from_u128(
            0x3900_0000_0000_4000_8000_0000_0000_0000 + n,
        )),
        request: RequestId(key.into()),
        registry: RegistryVersion("registry-o4".into()),
        message_id: Uuid::from_u128(0x1472e7f0_fae0_438f_a660_000000000000 + n),
        created_at: Timestamp::UNIX_EPOCH + Duration::seconds(n as i64),
    }
}

fn sample_summary(received: u64, with_data: u64, partial: u64, bytes: u64) -> LoadSummary {
    LoadSummary {
        channels_with_data: with_data,
        channels_empty: 1,
        channels_partial: partial,
        channels_failed: 0,
        messages_received: received,
        messages_created: 100,
        messages_updated: 4,
        messages_unchanged: 10,
        messages_failed: 1,
        attachments_saved: 2,
        attachments_failed: 0,
        attachments_bytes: bytes,
        messages_outcome_unknown: 1,
    }
}

fn summary_any(summary: &LoadSummary) -> Option<prost_types::Any> {
    Some(prost_types::Any {
        type_url: "type.googleapis.com/telegram.v1.LoadSummary".into(),
        value: summary.encode_to_vec(),
    })
}

fn status_msg(
    id: OperationId,
    status: OperationStatus,
    revision: u64,
    observed_at: Timestamp,
    processed: u64,
    total: Option<u64>,
    details: Option<prost_types::Any>,
) -> StatusChanged {
    let finished_at = matches!(
        status,
        OperationStatus::Completed
            | OperationStatus::PartiallyCompleted
            | OperationStatus::Failed
            | OperationStatus::Interrupted
    )
    .then_some(observed_at);
    StatusChanged {
        operation_id: Some(ProtoOperationId {
            value: id.0.to_string(),
        }),
        executor: TELEGRAM_EXECUTOR.into(),
        operation_type: LOAD_OPERATION_TYPE.into(),
        revision,
        observed_at: proto_ts(observed_at),
        started_at: proto_ts(Timestamp::UNIX_EPOCH + Duration::seconds(1)),
        finished_at: finished_at.and_then(proto_ts),
        status: status.into(),
        processed,
        total,
        details,
        error: None,
        created_at: proto_ts(Timestamp::UNIX_EPOCH),
    }
}

fn decode_summary(
    details: &Option<Details>,
) -> Result<LoadSummary, Box<dyn std::error::Error + Send + Sync>> {
    let details = details.as_ref().ok_or("missing details")?;
    if details.type_url != "type.googleapis.com/telegram.v1.LoadSummary" {
        return Err("unexpected type_url".into());
    }
    Ok(LoadSummary::decode(details.value.as_slice())?)
}

async fn wait_consumer_drained(consumer: &mut PullConsumer, expected_ack_floor: u64) -> TestResult {
    let deadline = Instant::now() + StdDuration::from_secs(10);
    loop {
        let info = consumer.info().await?;
        if info.ack_floor.stream_sequence >= expected_ack_floor
            && info.num_ack_pending == 0
            && info.num_pending == 0
        {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "consumer not drained: ack_floor={}, ack_pending={}, pending={}, expected={expected_ack_floor}",
                info.ack_floor.stream_sequence, info.num_ack_pending, info.num_pending
            )
            .into());
        }
        sleep(StdDuration::from_millis(50)).await;
    }
}

async fn wait_consumer_ack_pending(consumer: &mut PullConsumer, min_pending: usize) -> TestResult {
    let deadline = Instant::now() + StdDuration::from_secs(10);
    loop {
        let info = consumer.info().await?;
        if info.num_ack_pending >= min_pending {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "consumer ack_pending={} < {min_pending}",
                info.num_ack_pending
            )
            .into());
        }
        sleep(StdDuration::from_millis(50)).await;
    }
}

async fn spawn_consumer<W: WriteOperations + 'static>(
    consumer: PullConsumer,
    store: W,
) -> (
    watch::Sender<bool>,
    tokio::task::JoinHandle<
        Result<(), operations_adapters::inbound::snapshots::SnapshotConsumerError>,
    >,
) {
    let (stop_tx, mut stop_rx) = watch::channel(false);
    let use_case = ApplySnapshot::new(store);
    let handle = tokio::spawn(async move {
        let wait_stop = async move {
            let _ = stop_rx.wait_for(|stopped| *stopped).await;
        };
        serve_snapshots(consumer, use_case, wait_stop).await
    });
    (stop_tx, handle)
}

async fn stop_consumer(
    stop_tx: watch::Sender<bool>,
    handle: tokio::task::JoinHandle<
        Result<(), operations_adapters::inbound::snapshots::SnapshotConsumerError>,
    >,
) -> TestResult {
    let _ = stop_tx.send(true);
    timeout(StdDuration::from_secs(5), handle).await???;
    Ok(())
}

fn split_postgres_url(
    url: &str,
) -> Result<(String, String, String), Box<dyn std::error::Error + Send + Sync>> {
    let (scheme, rest) = url.split_once("://").ok_or("missing scheme")?;
    let (authority, path_and_query) = rest.split_once('/').ok_or("missing path")?;
    let (creds, host_port) = match authority.rsplit_once('@') {
        Some((creds, host_port)) => (format!("{creds}@"), host_port),
        None => (String::new(), authority),
    };
    let (host, port) = match host_port.rsplit_once(':') {
        Some((h, p)) => (h, p.parse::<u16>()?),
        None => (host_port, 5432),
    };
    Ok((
        format!("{scheme}://{creds}"),
        format!("{host}:{port}"),
        format!("/{path_and_query}"),
    ))
}

struct TcpProxy {
    local_addr: SocketAddr,
    online: Arc<AtomicBool>,
    cutoff_tx: watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
}

impl TcpProxy {
    async fn start(upstream: String) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let local_addr = listener.local_addr()?;
        let online = Arc::new(AtomicBool::new(true));
        let (cutoff_tx, cutoff_rx) = watch::channel(false);
        let online_flag = Arc::clone(&online);
        let task = tokio::spawn(async move {
            loop {
                let Ok((mut inbound, _)) = listener.accept().await else {
                    break;
                };
                if !online_flag.load(Ordering::SeqCst) {
                    drop(inbound);
                    continue;
                }
                let upstream_addr = upstream.clone();
                let mut rx = cutoff_rx.clone();
                tokio::spawn(async move {
                    let Ok(mut outbound) = TcpStream::connect(upstream_addr).await else {
                        return;
                    };
                    tokio::select! {
                        _ = copy_bidirectional(&mut inbound, &mut outbound) => (),
                        _ = rx.wait_for(|cut| *cut) => (),
                    }
                });
            }
        });
        Ok(Self {
            local_addr,
            online,
            cutoff_tx,
            task,
        })
    }

    fn set_offline(&self) {
        self.online.store(false, Ordering::SeqCst);
        let _ = self.cutoff_tx.send(true);
    }

    fn set_online(&self) {
        let _ = self.cutoff_tx.send(false);
        self.online.store(true, Ordering::SeqCst);
    }
}

impl Drop for TcpProxy {
    fn drop(&mut self) {
        let _ = self.cutoff_tx.send(true);
        self.task.abort();
    }
}

async fn publish_raw(
    js: &jetstream::Context,
    subject: &str,
    payload: Vec<u8>,
) -> Result<jetstream::publish::PublishAck, Box<dyn std::error::Error + Send + Sync>> {
    let ack = js
        .publish_with_headers(
            subject.to_owned(),
            MessageId::generate().headers(),
            payload.into(),
        )
        .await?;
    Ok(ack.await?)
}

async fn create_test_consumer(
    js: &jetstream::Context,
    name: &str,
    backoff: StdDuration,
) -> Result<PullConsumer, Box<dyn std::error::Error + Send + Sync>> {
    let stream = js.get_stream(EVENTS_STREAM).await?;
    let cfg = pull::Config {
        durable_name: Some(name.into()),
        filter_subject: STATUS_CHANGED_SUBJECT.into(),
        ack_policy: AckPolicy::Explicit,
        deliver_policy: DeliverPolicy::New,
        max_deliver: 5,
        backoff: vec![backoff; 4],
        ..Default::default()
    };
    Ok(stream.create_consumer(cfg).await?)
}

#[tokio::test]
#[ignore = "Требуются чистая БД OPERATIONS_TEST_URL и NATS_URL с потоком EVENTS"]
async fn snapshots_end_to_end() -> TestResult {
    let db_url = env::var("OPERATIONS_TEST_URL")?;
    let nats_url = env::var("NATS_URL")?;
    let mut db = PgConnection::establish(&db_url)?;
    db.run_pending_migrations(MIGRATIONS)?;
    let store = Store::new(&db_url)?;
    let connection = connect(&nats_url).await?;
    let client = connection.client();
    let js = jetstream::new(client.clone());

    // 1. Рабочий consumer "operations" и фильтрация чужих subjects на брокере.
    let mut worker = open_consumer(&client, EVENTS_STREAM, SNAPSHOTS_CONSUMER).await?;
    let cfg = &worker.info().await?.config;
    assert_eq!(cfg.durable_name.as_deref(), Some(SNAPSHOTS_CONSUMER));
    assert_eq!(cfg.filter_subject, STATUS_CHANGED_SUBJECT);
    assert_eq!(cfg.ack_policy, AckPolicy::Explicit);
    assert_eq!(cfg.max_deliver, 5);
    assert_eq!(cfg.backoff, [10, 30, 60, 300].map(StdDuration::from_secs));

    let foreign = publish_raw(&js, "event.other.v1.ignored", b"ignored".to_vec()).await?;
    assert_eq!(worker.info().await?.num_pending, 0);
    let _ = foreign;

    // Подготовка тестовой операции op1.
    let l1 = launch(1, "o4-req-1");
    let op1 = l1.id;
    assert_eq!(store.create(l1).await?, Creation::Created(op1));

    let (stop_tx, task) = spawn_consumer(worker.clone(), store.clone()).await;

    // 2. Неизвестный operation_id, битый Protobuf, невалидные снимки -> ACK без изменения op1.
    let unknown_id = OperationId(Uuid::from_u128(0xdead_beef_0000_4000_8000_0000_0000_0099));
    let t0 = Timestamp::UNIX_EPOCH;
    let t1 = t0 + Duration::seconds(10);
    let t2 = t0 + Duration::seconds(20);
    let t5 = t0 + Duration::seconds(50);
    let t6 = t0 + Duration::seconds(60);
    let t7 = t0 + Duration::seconds(70);

    publish(
        &js,
        STATUS_CHANGED_SUBJECT,
        MessageId::generate(),
        &status_msg(
            unknown_id,
            OperationStatus::Running,
            1,
            t1,
            1,
            Some(1),
            None,
        ),
    )
    .await?;
    publish_raw(&js, STATUS_CHANGED_SUBJECT, vec![0xff]).await?;
    publish(
        &js,
        STATUS_CHANGED_SUBJECT,
        MessageId::generate(),
        &status_msg(op1, OperationStatus::Running, 0, t1, 1, Some(1), None),
    )
    .await?;
    publish(
        &js,
        STATUS_CHANGED_SUBJECT,
        MessageId::generate(),
        &status_msg(op1, OperationStatus::Pending, 1, t1, 1, Some(1), None),
    )
    .await?;
    let mut bad_running = status_msg(op1, OperationStatus::Running, 1, t1, 1, Some(1), None);
    bad_running.finished_at = proto_ts(t1);
    let last = publish(
        &js,
        STATUS_CHANGED_SUBJECT,
        MessageId::generate(),
        &bad_running,
    )
    .await?;
    wait_consumer_drained(&mut worker, last.sequence).await?;
    assert_eq!(store.get(unknown_id).await?, None);
    let op1_row = store.get(op1).await?.ok_or("op1 missing")?;
    assert_eq!(op1_row.snapshot.status, Status::Pending);
    assert_eq!(op1_row.snapshot.revision, 0);

    // 3. Пропуск rev 1 -> rev 2 с LoadSummary, дубль rev 2 с новым MessageId и новым observed_at,
    //    пропуск 3..4 -> rev 5, нарушение порядка rev 3, неизвестный Any rev 6, финал rev 7 и отказ отката rev 8.
    let sum2 = sample_summary(9_007_199_254_740_993, 3, 1, 1_048_576);
    let ack = publish(
        &js,
        STATUS_CHANGED_SUBJECT,
        MessageId::generate(),
        &status_msg(
            op1,
            OperationStatus::Running,
            2,
            t2,
            4,
            Some(10),
            summary_any(&sum2),
        ),
    )
    .await?;
    wait_consumer_drained(&mut worker, ack.sequence).await?;
    let row2 = store.get(op1).await?.ok_or("op1 missing")?;
    assert_eq!(row2.snapshot.status, Status::Running);
    assert_eq!(row2.snapshot.revision, 2);
    assert_eq!(row2.snapshot.observed_at, t2);
    assert_eq!(row2.snapshot.processed, 4);
    assert_eq!(row2.snapshot.total, Some(10));
    assert_eq!(decode_summary(&row2.snapshot.details)?, sum2);

    let sum2_dup = sample_summary(9_999, 99, 99, 99);
    let ack = publish(
        &js,
        STATUS_CHANGED_SUBJECT,
        MessageId::generate(),
        &status_msg(
            op1,
            OperationStatus::Running,
            2,
            t2 + Duration::minutes(5),
            99,
            Some(10),
            summary_any(&sum2_dup),
        ),
    )
    .await?;
    wait_consumer_drained(&mut worker, ack.sequence).await?;
    assert_eq!(
        store.get(op1).await?.ok_or("op1 missing")?.snapshot,
        row2.snapshot
    );

    let sum5 = sample_summary(9_007_199_254_740_995, 5, 2, 2_097_152);
    let ack = publish(
        &js,
        STATUS_CHANGED_SUBJECT,
        MessageId::generate(),
        &status_msg(
            op1,
            OperationStatus::Running,
            5,
            t5,
            7,
            Some(10),
            summary_any(&sum5),
        ),
    )
    .await?;
    wait_consumer_drained(&mut worker, ack.sequence).await?;
    let row5 = store.get(op1).await?.ok_or("op1 missing")?;
    assert_eq!(row5.snapshot.revision, 5);
    assert_eq!(row5.snapshot.observed_at, t5);
    assert_eq!(decode_summary(&row5.snapshot.details)?, sum5);

    let ack = publish(
        &js,
        STATUS_CHANGED_SUBJECT,
        MessageId::generate(),
        &status_msg(
            op1,
            OperationStatus::Running,
            3,
            t5 + Duration::minutes(1),
            1,
            Some(10),
            summary_any(&sum2_dup),
        ),
    )
    .await?;
    wait_consumer_drained(&mut worker, ack.sequence).await?;
    assert_eq!(
        store.get(op1).await?.ok_or("op1 missing")?.snapshot,
        row5.snapshot
    );

    let unknown_any = prost_types::Any {
        type_url: "type.googleapis.com/future.v1.UnknownSummary".into(),
        value: vec![0x08, 0x2a, 0x00, 0xff],
    };
    let ack = publish(
        &js,
        STATUS_CHANGED_SUBJECT,
        MessageId::generate(),
        &status_msg(
            op1,
            OperationStatus::Running,
            6,
            t6,
            9_007_199_254_740_993,
            None,
            Some(unknown_any.clone()),
        ),
    )
    .await?;
    wait_consumer_drained(&mut worker, ack.sequence).await?;
    let row6 = store.get(op1).await?.ok_or("op1 missing")?;
    assert_eq!(row6.snapshot.status, Status::Running);
    assert_eq!(row6.snapshot.revision, 6);
    assert_eq!(row6.snapshot.processed, 9_007_199_254_740_993);
    assert_eq!(row6.snapshot.total, None);
    assert!(
        row6.snapshot
            .status
            .is_stale(row6.snapshot.observed_at, t6 + Duration::minutes(2))
    );
    assert_eq!(
        row6.snapshot.details,
        Some(Details {
            type_url: unknown_any.type_url,
            value: unknown_any.value,
        })
    );

    let sum7 = sample_summary(9_007_199_254_740_999, 10, 0, 4_194_304);
    let ack = publish(
        &js,
        STATUS_CHANGED_SUBJECT,
        MessageId::generate(),
        &status_msg(
            op1,
            OperationStatus::Completed,
            7,
            t7,
            10,
            Some(10),
            summary_any(&sum7),
        ),
    )
    .await?;
    wait_consumer_drained(&mut worker, ack.sequence).await?;
    let row7 = store.get(op1).await?.ok_or("op1 missing")?;
    assert_eq!(row7.snapshot.status, Status::Completed);
    assert_eq!(row7.snapshot.revision, 7);
    assert_eq!(row7.snapshot.finished_at, Some(t7));
    assert_eq!(decode_summary(&row7.snapshot.details)?, sum7);

    let ack = publish(
        &js,
        STATUS_CHANGED_SUBJECT,
        MessageId::generate(),
        &status_msg(
            op1,
            OperationStatus::Failed,
            8,
            t7 + Duration::seconds(5),
            10,
            Some(10),
            None,
        ),
    )
    .await?;
    wait_consumer_drained(&mut worker, ack.sequence).await?;
    assert_eq!(
        store.get(op1).await?.ok_or("op1 missing")?.snapshot,
        row7.snapshot
    );

    // 4. Финал без промежуточных RUNNING.
    let l2 = launch(2, "o4-req-2");
    let op2 = l2.id;
    assert_eq!(store.create(l2).await?, Creation::Created(op2));
    let sum_direct = sample_summary(42, 2, 1, 1024);
    let ack = publish(
        &js,
        STATUS_CHANGED_SUBJECT,
        MessageId::generate(),
        &status_msg(
            op2,
            OperationStatus::PartiallyCompleted,
            1,
            t2,
            2,
            Some(2),
            summary_any(&sum_direct),
        ),
    )
    .await?;
    wait_consumer_drained(&mut worker, ack.sequence).await?;
    let row_op2 = store.get(op2).await?.ok_or("op2 missing")?;
    assert_eq!(row_op2.snapshot.status, Status::PartiallyCompleted);
    assert_eq!(decode_summary(&row_op2.snapshot.details)?, sum_direct);
    let ack = publish(
        &js,
        STATUS_CHANGED_SUBJECT,
        MessageId::generate(),
        &status_msg(op2, OperationStatus::Running, 2, t5, 1, Some(2), None),
    )
    .await?;
    wait_consumer_drained(&mut worker, ack.sequence).await?;
    assert_eq!(
        store.get(op2).await?.ok_or("op2 missing")?.snapshot,
        row_op2.snapshot
    );

    // 5. Поздние снимки после ручного завершения INTERRUPTED.
    let l3 = launch(3, "o4-req-3");
    let op3 = l3.id;
    assert_eq!(store.create(l3).await?, Creation::Created(op3));
    let ack = publish(
        &js,
        STATUS_CHANGED_SUBJECT,
        MessageId::generate(),
        &status_msg(op3, OperationStatus::Running, 1, t1, 1, Some(5), None),
    )
    .await?;
    wait_consumer_drained(&mut worker, ack.sequence).await?;
    let t_int = t1 + Duration::minutes(3);
    assert!(store.interrupt(op3, Prevented(op3), t_int).await?);
    let interrupted_before = store.get(op3).await?.ok_or("op3 missing")?.snapshot;
    assert_eq!(interrupted_before.status, Status::Interrupted);
    assert_eq!(interrupted_before.revision, 1);
    assert_eq!(interrupted_before.finished_at, Some(t_int));
    assert_eq!(interrupted_before.observed_at, t_int);

    for (rev, st) in [
        (2, OperationStatus::Running),
        (3, OperationStatus::Completed),
        (u64::MAX, OperationStatus::Failed),
    ] {
        let ack = publish(
            &js,
            STATUS_CHANGED_SUBJECT,
            MessageId::generate(),
            &status_msg(
                op3,
                st,
                rev,
                t_int + Duration::seconds(30),
                5,
                Some(5),
                None,
            ),
        )
        .await?;
        wait_consumer_drained(&mut worker, ack.sequence).await?;
    }
    assert_eq!(
        store.get(op3).await?.ok_or("op3 missing")?.snapshot,
        interrupted_before
    );

    stop_consumer(stop_tx, task).await?;

    // 6. Перезапуск после COMMIT до ACK.
    let l4 = launch(4, "o4-req-4");
    let op4 = l4.id;
    assert_eq!(store.create(l4).await?, Creation::Created(op4));
    let restart_conn = connect(&nats_url).await?;
    let restart_js = jetstream::new(restart_conn.client());
    let mut restart_consumer = create_test_consumer(
        &restart_js,
        "operations-restart-test",
        StdDuration::from_millis(200),
    )
    .await?;
    let sum_r1 = sample_summary(55, 2, 0, 2048);
    let msg_id_r1 = MessageId::generate();
    let pub_r1 = publish(
        &restart_js,
        STATUS_CHANGED_SUBJECT,
        msg_id_r1,
        &status_msg(
            op4,
            OperationStatus::Running,
            1,
            t1,
            2,
            Some(4),
            summary_any(&sum_r1),
        ),
    )
    .await?;
    let mut first_stream = restart_consumer
        .stream()
        .max_messages_per_batch(1)
        .messages()
        .await?;
    let first_msg = timeout(StdDuration::from_secs(5), first_stream.next())
        .await?
        .ok_or("missing restart msg")??;
    assert_eq!(first_msg.info()?.delivered, 1);
    assert_eq!(
        messaging::MessageId::from_headers(first_msg.headers.as_ref())?,
        msg_id_r1
    );
    let parsed = operations_adapters::inbound::snapshots::parse_status_changed(&first_msg.payload)?;
    assert_eq!(
        ApplySnapshot::new(store.clone()).handle(parsed).await?,
        SnapshotDisposition::Applied
    );
    drop(first_stream);
    // Не отправляем ACK и закрываем соединение, имитируя падение после COMMIT.
    assert_eq!(restart_consumer.info().await?.num_ack_pending, 1);
    shutdown(restart_conn).await?;

    let committed_r1 = store.get(op4).await?.ok_or("op4 missing")?.snapshot;
    assert_eq!(committed_r1.revision, 1);
    assert_eq!(committed_r1.observed_at, t1);
    assert_eq!(decode_summary(&committed_r1.details)?, sum_r1);

    let after_conn = connect(&nats_url).await?;
    let after_js = jetstream::new(after_conn.client());
    let mut after_consumer: PullConsumer = after_js
        .get_stream(EVENTS_STREAM)
        .await?
        .get_consumer("operations-restart-test")
        .await?;
    let (restart_tx, restart_task) = spawn_consumer(after_consumer.clone(), store.clone()).await;
    wait_consumer_drained(&mut after_consumer, pub_r1.sequence).await?;
    let after_info = after_consumer.info().await?;
    assert_eq!(after_info.ack_floor.stream_sequence, pub_r1.sequence);
    assert!(after_info.ack_floor.consumer_sequence >= 2);
    assert_eq!(
        store.get(op4).await?.ok_or("op4 missing")?.snapshot,
        committed_r1
    );

    let ack = publish(
        &after_js,
        STATUS_CHANGED_SUBJECT,
        MessageId::generate(),
        &status_msg(op4, OperationStatus::Completed, 2, t2, 4, Some(4), None),
    )
    .await?;
    wait_consumer_drained(&mut after_consumer, ack.sequence).await?;
    let row_op4_done = store.get(op4).await?.ok_or("op4 missing")?;
    assert_eq!(row_op4_done.snapshot.status, Status::Completed);
    assert_eq!(row_op4_done.snapshot.revision, 2);
    stop_consumer(restart_tx, restart_task).await?;
    shutdown(after_conn).await?;

    // 7. Недоступность БД и восстановление через управляемый TCP-прокси.
    let (prefix, upstream, suffix) = split_postgres_url(&db_url)?;
    let proxy = TcpProxy::start(upstream).await?;
    let proxied_url = format!("{prefix}{}{suffix}", proxy.local_addr);
    let proxied_store = Store::new(&proxied_url)?;

    let l5 = launch(5, "o4-req-5");
    let op5 = l5.id;
    assert_eq!(store.create(l5).await?, Creation::Created(op5));
    let mut db_consumer = create_test_consumer(
        &js,
        "operations-db-down-test",
        StdDuration::from_millis(500),
    )
    .await?;
    let (db_tx, db_task) = spawn_consumer(db_consumer.clone(), proxied_store).await;

    let ack = publish(
        &js,
        STATUS_CHANGED_SUBJECT,
        MessageId::generate(),
        &status_msg(op5, OperationStatus::Running, 1, t1, 1, Some(3), None),
    )
    .await?;
    wait_consumer_drained(&mut db_consumer, ack.sequence).await?;
    assert_eq!(
        store
            .get(op5)
            .await?
            .ok_or("op5 missing")?
            .snapshot
            .revision,
        1
    );

    proxy.set_offline();
    let sum_r2 = sample_summary(77, 3, 0, 8192);
    let ack2 = publish(
        &js,
        STATUS_CHANGED_SUBJECT,
        MessageId::generate(),
        &status_msg(
            op5,
            OperationStatus::Running,
            2,
            t2,
            2,
            Some(3),
            summary_any(&sum_r2),
        ),
    )
    .await?;
    wait_consumer_ack_pending(&mut db_consumer, 1).await?;
    sleep(StdDuration::from_millis(300)).await;
    assert!(db_consumer.info().await?.num_ack_pending >= 1);
    assert_eq!(
        store
            .get(op5)
            .await?
            .ok_or("op5 missing")?
            .snapshot
            .revision,
        1
    );

    proxy.set_online();
    wait_consumer_drained(&mut db_consumer, ack2.sequence).await?;
    let row_op5 = store.get(op5).await?.ok_or("op5 missing")?;
    assert_eq!(row_op5.snapshot.revision, 2);
    assert_eq!(row_op5.snapshot.observed_at, t2);
    assert_eq!(decode_summary(&row_op5.snapshot.details)?, sum_r2);

    let ack3 = publish(
        &js,
        STATUS_CHANGED_SUBJECT,
        MessageId::generate(),
        &status_msg(
            op5,
            OperationStatus::Completed,
            3,
            t5,
            3,
            Some(3),
            summary_any(&sum_r2),
        ),
    )
    .await?;
    wait_consumer_drained(&mut db_consumer, ack3.sequence).await?;
    assert_eq!(store.active().await?, None);

    stop_consumer(db_tx, db_task).await?;

    // 8. Executor-confirmed INTERRUPTED (TG-15 рестарт без возобновления) + ручной interrupt с проверкой Prevented.
    let mut worker_extra = open_consumer(&client, EVENTS_STREAM, SNAPSHOTS_CONSUMER).await?;
    let (extra_tx, extra_task) = spawn_consumer(worker_extra.clone(), store.clone()).await;

    let l6 = launch(6, "o4-req-6");
    let op6 = l6.id;
    assert_eq!(store.create(l6).await?, Creation::Created(op6));
    // Несовпадающий Prevented по-прежнему отклоняется.
    assert_eq!(
        store.interrupt(op6, Prevented(op1), t1).await,
        Err(operations_application::StorageError::InvalidData)
    );

    // Невалидные INTERRUPTED (без finished_at и с revision = 0) -> ACK без изменения состояния.
    let mut int_no_finish = status_msg(op6, OperationStatus::Interrupted, 1, t1, 1, Some(5), None);
    int_no_finish.finished_at = None;
    publish(
        &js,
        STATUS_CHANGED_SUBJECT,
        MessageId::generate(),
        &int_no_finish,
    )
    .await?;
    let ack_bad = publish(
        &js,
        STATUS_CHANGED_SUBJECT,
        MessageId::generate(),
        &status_msg(op6, OperationStatus::Interrupted, 0, t1, 1, Some(5), None),
    )
    .await?;
    wait_consumer_drained(&mut worker_extra, ack_bad.sequence).await?;
    assert_eq!(
        store.get(op6).await?.ok_or("op6 missing")?.snapshot.status,
        Status::Pending
    );

    // RUNNING rev 2 -> устаревший INTERRUPTED rev 2 и rev 1 игнорируются -> свежий INTERRUPTED rev 3 применяется.
    let sum_int = sample_summary(120, 2, 1, 4096);
    let ack = publish(
        &js,
        STATUS_CHANGED_SUBJECT,
        MessageId::generate(),
        &status_msg(
            op6,
            OperationStatus::Running,
            2,
            t2,
            2,
            Some(5),
            summary_any(&sum_int),
        ),
    )
    .await?;
    wait_consumer_drained(&mut worker_extra, ack.sequence).await?;

    for stale_rev in [1, 2] {
        let ack = publish(
            &js,
            STATUS_CHANGED_SUBJECT,
            MessageId::generate(),
            &status_msg(
                op6,
                OperationStatus::Interrupted,
                stale_rev,
                t5,
                2,
                Some(5),
                None,
            ),
        )
        .await?;
        wait_consumer_drained(&mut worker_extra, ack.sequence).await?;
    }
    assert_eq!(
        store.get(op6).await?.ok_or("op6 missing")?.snapshot.status,
        Status::Running
    );

    let ack = publish(
        &js,
        STATUS_CHANGED_SUBJECT,
        MessageId::generate(),
        &status_msg(
            op6,
            OperationStatus::Interrupted,
            3,
            t5,
            2,
            Some(5),
            summary_any(&sum_int),
        ),
    )
    .await?;
    wait_consumer_drained(&mut worker_extra, ack.sequence).await?;
    let op6_interrupted = store.get(op6).await?.ok_or("op6 missing")?.snapshot;
    assert_eq!(op6_interrupted.status, Status::Interrupted);
    assert_eq!(op6_interrupted.revision, 3);
    assert_eq!(op6_interrupted.finished_at, Some(t5));
    assert_eq!(decode_summary(&op6_interrupted.details)?, sum_int);
    assert_eq!(store.active().await?, None);

    // После executor-confirmed INTERRUPTED невозможны возобновление (RUNNING), смена итога или ручной interrupt.
    for (rev, st) in [
        (4, OperationStatus::Running),
        (5, OperationStatus::Completed),
        (6, OperationStatus::PartiallyCompleted),
        (7, OperationStatus::Failed),
        (u64::MAX, OperationStatus::Interrupted),
    ] {
        let ack = publish(
            &js,
            STATUS_CHANGED_SUBJECT,
            MessageId::generate(),
            &status_msg(op6, st, rev, t7, 5, Some(5), None),
        )
        .await?;
        wait_consumer_drained(&mut worker_extra, ack.sequence).await?;
    }
    assert!(!store.interrupt(op6, Prevented(op6), t7).await?);
    assert_eq!(
        store.get(op6).await?.ok_or("op6 missing")?.snapshot,
        op6_interrupted
    );

    // Прямой финал PENDING -> INTERRUPTED без промежуточного RUNNING.
    let l7 = launch(7, "o4-req-7");
    let op7 = l7.id;
    assert_eq!(store.create(l7).await?, Creation::Created(op7));
    let ack = publish(
        &js,
        STATUS_CHANGED_SUBJECT,
        MessageId::generate(),
        &status_msg(op7, OperationStatus::Interrupted, 1, t2, 0, Some(3), None),
    )
    .await?;
    wait_consumer_drained(&mut worker_extra, ack.sequence).await?;
    let op7_row = store.get(op7).await?.ok_or("op7 missing")?;
    assert_eq!(op7_row.snapshot.status, Status::Interrupted);
    assert_eq!(op7_row.snapshot.finished_at, Some(t2));
    assert_eq!(store.active().await?, None);

    // 9. Санитизация error.message и details / Any на реальных PostgreSQL + JetStream + ACK.
    let l8 = launch(8, "o4-req-8");
    let op8 = l8.id;
    assert_eq!(store.create(l8).await?, Creation::Created(op8));

    // LoadSummary с неизвестным wire-полем #99 (секрет отбрасывается до записи в БД).
    let sum_clean = sample_summary(333, 4, 0, 16_384);
    let mut dirty_summary_bytes = sum_clean.encode_to_vec();
    let wire_secret = "secret-o4-wire-99".to_owned();
    prost::encoding::string::encode(99, &wire_secret, &mut dirty_summary_bytes);
    let ack = publish(
        &js,
        STATUS_CHANGED_SUBJECT,
        MessageId::generate(),
        &status_msg(
            op8,
            OperationStatus::Running,
            1,
            t1,
            4,
            Some(10),
            Some(prost_types::Any {
                type_url: "type.googleapis.com/telegram.v1.LoadSummary".into(),
                value: dirty_summary_bytes,
            }),
        ),
    )
    .await?;
    wait_consumer_drained(&mut worker_extra, ack.sequence).await?;
    let op8_r1 = store.get(op8).await?.ok_or("op8 missing")?.snapshot;
    let saved_details = op8_r1.details.as_ref().ok_or("missing sanitized details")?;
    assert!(
        !saved_details
            .value
            .windows(wire_secret.len())
            .any(|w| w == wire_secret.as_bytes())
    );
    assert_eq!(decode_summary(&op8_r1.details)?, sum_clean);

    // Невалидный type_url -> details = None, но прогресс сохранён и сообщение подтверждено.
    let ack = publish(
        &js,
        STATUS_CHANGED_SUBJECT,
        MessageId::generate(),
        &status_msg(
            op8,
            OperationStatus::Running,
            2,
            t2,
            5,
            Some(10),
            Some(prost_types::Any {
                type_url: "https://s3.invalid/file?X-Amz-Signature=secret-o4-url".into(),
                value: vec![1, 2, 3],
            }),
        ),
    )
    .await?;
    wait_consumer_drained(&mut worker_extra, ack.sequence).await?;
    let op8_r2 = store.get(op8).await?.ok_or("op8 missing")?.snapshot;
    assert_eq!(op8_r2.revision, 2);
    assert_eq!(op8_r2.processed, 5);
    assert_eq!(op8_r2.details, None);

    // Битый LoadSummary -> details = None, прогресс сохранён.
    let ack = publish(
        &js,
        STATUS_CHANGED_SUBJECT,
        MessageId::generate(),
        &status_msg(
            op8,
            OperationStatus::Running,
            3,
            t5,
            6,
            Some(10),
            Some(prost_types::Any {
                type_url: "type.googleapis.com/telegram.v1.LoadSummary".into(),
                value: vec![0xff, 0xff, b's', b'e', b'c'],
            }),
        ),
    )
    .await?;
    wait_consumer_drained(&mut worker_extra, ack.sequence).await?;
    let op8_r3 = store.get(op8).await?.ok_or("op8 missing")?.snapshot;
    assert_eq!(op8_r3.revision, 3);
    assert_eq!(op8_r3.processed, 6);
    assert_eq!(op8_r3.details, None);

    // Валидный неизвестный Any ровно 64 KiB сохраняется непрозрачно; 64 KiB + 1 отбрасывается.
    let exact_64k = vec![0xab; 64 * 1024];
    let ack = publish(
        &js,
        STATUS_CHANGED_SUBJECT,
        MessageId::generate(),
        &status_msg(
            op8,
            OperationStatus::Running,
            4,
            t6,
            7,
            Some(10),
            Some(prost_types::Any {
                type_url: "type.googleapis.com/future.v2.Summary".into(),
                value: exact_64k.clone(),
            }),
        ),
    )
    .await?;
    wait_consumer_drained(&mut worker_extra, ack.sequence).await?;
    let op8_r4 = store.get(op8).await?.ok_or("op8 missing")?.snapshot;
    assert_eq!(
        op8_r4.details,
        Some(Details {
            type_url: "type.googleapis.com/future.v2.Summary".into(),
            value: exact_64k,
        })
    );

    let ack = publish(
        &js,
        STATUS_CHANGED_SUBJECT,
        MessageId::generate(),
        &status_msg(
            op8,
            OperationStatus::Running,
            5,
            t6 + Duration::seconds(5),
            8,
            Some(10),
            Some(prost_types::Any {
                type_url: "type.googleapis.com/future.v2.Summary".into(),
                value: vec![0xcd; 64 * 1024 + 1],
            }),
        ),
    )
    .await?;
    wait_consumer_drained(&mut worker_extra, ack.sequence).await?;
    let op8_r5 = store.get(op8).await?.ok_or("op8 missing")?.snapshot;
    assert_eq!(op8_r5.revision, 5);
    assert_eq!(op8_r5.processed, 8);
    assert_eq!(op8_r5.details, None);

    // Финал FAILED с raw secret + NUL в error.message и невалидным details -> финал и нормализованная ошибка сохраняются.
    let mut final_sanitized = status_msg(
        op8,
        OperationStatus::Failed,
        6,
        t7,
        8,
        Some(10),
        Some(prost_types::Any {
            type_url: String::new(),
            value: vec![1, 2],
        }),
    );
    final_sanitized.error = Some(ProtoError {
        code: ErrorCode::Unspecified as i32,
        message: "postgres://u:secret-o4-err@db/ops\0".into(),
    });
    let ack = publish(
        &js,
        STATUS_CHANGED_SUBJECT,
        MessageId::generate(),
        &final_sanitized,
    )
    .await?;
    wait_consumer_drained(&mut worker_extra, ack.sequence).await?;
    let op8_final = store.get(op8).await?.ok_or("op8 missing")?.snapshot;
    assert_eq!(op8_final.status, Status::Failed);
    assert_eq!(op8_final.revision, 6);
    assert_eq!(op8_final.finished_at, Some(t7));
    assert_eq!(op8_final.details, None);
    assert_eq!(
        op8_final.error,
        Some(Failure {
            code: ErrorCode::Internal as i32,
            message: "operation failed: internal error".into(),
        })
    );
    assert_eq!(store.active().await?, None);

    stop_consumer(extra_tx, extra_task).await?;
    shutdown(connection).await?;
    Ok(())
}
