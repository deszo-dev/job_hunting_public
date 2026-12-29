//! Разрываем только соединение исполнителя. Остальные процессы и сам NATS живы.
use super::*;
use tokio::{
    io::copy_bidirectional,
    net::{TcpListener, TcpStream},
    task::JoinHandle,
};

async fn forward(listener: &TcpListener) -> Test<JoinHandle<()>> {
    let (mut worker, _) = timeout(Duration::from_secs(12), listener.accept()).await??;
    let url = env::var("NATS_URL")?;
    let port: u16 = url
        .strip_prefix("nats://127.0.0.1:")
        .ok_or("loopback only")?
        .parse()?;
    let mut broker = TcpStream::connect(("127.0.0.1", port)).await?;
    Ok(tokio::spawn(async move {
        let _ = copy_bidirectional(&mut worker, &mut broker).await;
    }))
}

fn assert_pending(id: &OperationId) -> Test {
    assert_eq!(
        sql(
            "telegram",
            &format!(
                "SELECT state,latest_message_id FROM telegram_load CROSS JOIN telegram_channel WHERE operation_id='{}' AND source_id=2001",
                Uuid::parse_str(&id.value)?
            )
        )?,
        "running|307"
    );
    Ok(())
}

pub(super) async fn exercise(c: &Client, sources: Service) -> Test {
    let id = create(c).await?;
    drop(sources);
    let mut registry = c.subscribe("rpc.sources.v1.get_registry").await?;
    let mut puts = c.subscribe("rpc.originals.v1.put").await?;
    let mut checks = c.subscribe("rpc.originals.v1.check").await?;
    c.flush().await?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let data = json!({"channels":{"2001":[[308,2000000000,"outage"]]}});
    let (link, worker) = tokio::try_join!(
        forward(&listener),
        worker_at(data.clone(), format!("nats://{}", listener.local_addr()?))
    )?;
    let first = next(&mut registry).await?;
    link.abort();
    // Отключение длиннее таймаута RPC. БД доступна даже без доставки событий.
    sleep(Duration::from_secs(6)).await;
    assert_pending(&id)?;
    let sources = service("sources", "").await?;
    let link = forward(&listener).await?;
    assert_eq!(next(&mut registry).await?.payload, first.payload);
    drop(registry);

    // Хранилище принимает Put, а исполнитель теряет ответ и начинает сверку.
    let put = PutRequest::decode(next(&mut puts).await?.payload)?;
    let server = storage(c).await?;
    let result: PutResponse = messaging::request(c, "rpc.originals.v1.put", &put, None).await?;
    assert_eq!(result.outcome(), PutOutcome::Created);
    let _forwarded = next(&mut puts).await?;
    drop(server);
    let check = next(&mut checks).await?;
    link.abort();
    assert_pending(&id)?;
    // Короткий разрыв: связь уже восстановлена к моменту таймаута Check.
    let _link = forward(&listener).await?;
    let retry = next(&mut checks).await?;
    assert_eq!(check.payload, retry.payload);
    assert_pending(&id)?;
    let _server = storage(c).await?;
    let request = CheckRequest::decode(retry.payload)?;
    assert_eq!(request.key, put.key);
    let verified: CheckResponse =
        messaging::request(c, "rpc.originals.v1.check", &request, None).await?;
    assert!(verified.hash_matches);
    messaging::reply(c, retry.reply.ok_or("check reply")?, &verified).await?;
    let snapshot = wait_status(c, &id, Completed).await?;
    let s = LoadSummary::decode(snapshot.details.ok_or("details")?.value.as_slice())?;
    assert_eq!(
        (
            s.messages_received,
            s.messages_created,
            s.messages_unchanged,
            s.messages_outcome_unknown
        ),
        (1, 0, 0, 1)
    );
    assert_eq!(
        sql(
            "telegram",
            "SELECT latest_message_id FROM telegram_channel WHERE source_id=2001"
        )?,
        "308"
    );
    assert!(
        timeout(Duration::from_millis(150), puts.next())
            .await
            .is_err()
    );
    drop(worker);

    // Нет обработчика при исправном NATS — системный отказ.
    let missing = create(c).await?;
    drop(sources);
    let _worker = super::worker(data).await?;
    wait_status(c, &missing, Failed).await?;
    Ok(())
}
