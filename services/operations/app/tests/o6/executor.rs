use super::*;
use contracts::{
    sources::v1::{GetRegistryVersionRequest, GetRegistryVersionResponse},
    telegram::v1::{
        ExecutionActive, ExecutionPrevented, PreventExecutionRequest, PreventExecutionResponse,
        prevent_execution_response::Result as Decision,
    },
};
use jetstream::kv::{CreateErrorKind, Store};
use prost_types::Timestamp;

pub async fn source(
    client: Client,
    mut requests: async_nats::Subscriber,
    mut stop: tokio::sync::oneshot::Receiver<()>,
) -> Test<usize> {
    let mut count = 0;
    loop {
        let msg = tokio::select! {
            _ = &mut stop => return Ok(count),
            msg = requests.next() => msg.ok_or("Source отключён")?,
        };
        GetRegistryVersionRequest::decode(msg.payload)?;
        count += 1;
        // После первого ответа текущая версия меняется навсегда.
        let version = if count == 1 { "v1" } else { "v2" };
        messaging::reply(
            &client,
            msg.reply.ok_or("Нет reply Source")?,
            &GetRegistryVersionResponse {
                registry_version: Some(RegistryVersion {
                    value: version.into(),
                }),
                error: None,
            },
        )
        .await?;
    }
}

#[derive(Debug, PartialEq)]
pub enum Delivery {
    Start,
    Duplicate,
    Prevented,
    Expired,
}

// Один ключ исполнителя на операцию. Конкурирующие принятие и запрет
// используют атомарный create, состояние живёт дольше экземпляра тестового клиента.
async fn claim(kv: &Store, id: &str, state: &'static str) -> Test<bool> {
    match kv.create(id, state.into()).await {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == CreateErrorKind::AlreadyExists => Ok(false),
        Err(e) => Err(e.into()),
    }
}

pub async fn accept(kv: &Store, cmd: &LoadCommand, now: Timestamp) -> Test<Delivery> {
    let key = &cmd.operation_id.as_ref().ok_or("Нет ID")?.value;
    let expires = cmd.expires_at.ok_or("Нет срока")?;
    if (now.seconds, now.nanos) < (expires.seconds, expires.nanos)
        && claim(kv, key, "active").await?
    {
        return Ok(Delivery::Start);
    }
    match kv.get(key.clone()).await?.as_deref() {
        Some(b"active") => Ok(Delivery::Duplicate),
        Some(b"prevented") => Ok(Delivery::Prevented),
        None => Ok(Delivery::Expired),
        _ => Err("Неизвестное состояние".into()),
    }
}

pub async fn controlled_interrupt(
    c: &Client,
    kv: &Store,
    id: &OperationId,
    lose_reply: bool,
) -> Test<Interrupt> {
    let mut sub = c.subscribe("rpc.telegram.v1.prevent_execution").await?;
    c.flush().await?;
    let reply = async {
        let msg = sub.next().await.ok_or("Нет PreventExecution")?;
        let request = PreventExecutionRequest::decode(msg.payload)?;
        assert_eq!(request.operation_id.as_ref(), Some(id));
        claim(kv, &id.value, "prevented").await?;
        let decision = match kv.get(id.value.clone()).await?.as_deref() {
            Some(b"active") => Decision::Active(ExecutionActive {}),
            Some(b"prevented") => Decision::Prevented(ExecutionPrevented {}),
            _ => return Err("Нет решения исполнителя".into()),
        };
        if !lose_reply {
            messaging::reply(
                c,
                msg.reply.ok_or("Нет reply")?,
                &PreventExecutionResponse {
                    operation_id: request.operation_id,
                    result: Some(decision),
                },
            )
            .await?;
        }
        Test::Ok(())
    };
    let (result, ()) = timeout(Duration::from_secs(12), async {
        tokio::try_join!(interrupt(c, id), reply)
    })
    .await??;
    sub.unsubscribe().await?;
    c.flush().await?;
    Ok(result)
}

pub fn decode(msg: &async_nats::Message, id: &OperationId, version: &str) -> Test<LoadCommand> {
    let cmd = LoadCommand::decode(msg.payload.clone())?;
    assert_eq!(cmd.operation_id.as_ref(), Some(id));
    assert_ne!(
        MessageId::from_headers(msg.headers.as_ref())?.to_string(),
        id.value
    );
    assert_eq!(
        cmd.registry_version.as_ref().map(|v| v.value.as_str()),
        Some(version)
    );
    let mut deadline = cmd.created_at.ok_or("Нет created_at")?;
    deadline.seconds += 86400;
    assert_eq!(cmd.expires_at, Some(deadline));
    Ok(cmd)
}

pub fn snapshot(cmd: &LoadCommand, revision: u64, status: OperationStatus) -> StatusChanged {
    let now = Timestamp::from(std::time::SystemTime::now());
    let done = status != Running;
    let failed = status == Failed;
    let summary = LoadSummary {
        channels_with_data: if failed { 0 } else { 2 },
        channels_failed: if failed { 2 } else { 0 },
        ..Default::default()
    };
    StatusChanged {
        operation_id: cmd.operation_id.clone(),
        executor: "telegram".into(),
        operation_type: "load".into(),
        revision,
        status: status.into(),
        processed: if done { 2 } else { 1 },
        total: Some(2),
        observed_at: Some(now),
        started_at: cmd.created_at,
        created_at: cmd.created_at,
        finished_at: done.then_some(now),
        details: done.then(|| prost_types::Any {
            type_url: "type.googleapis.com/telegram.v1.LoadSummary".into(),
            value: summary.encode_to_vec(),
        }),
        error: failed.then(|| Error {
            code: ErrorCode::Unavailable.into(),
            message: RAW_ERROR.into(),
        }),
    }
}
