//! JetStream и Core RPC используют разные соединения с PostgreSQL.
//! Длительное ожидание источника или PubAck не блокирует PreventExecution.
use crate::outbound::{
    load::Worker,
    postgres::{Row, Store},
};
use async_nats::{
    Client,
    jetstream::{
        self,
        consumer::{PullConsumer, pull::MessagesErrorKind},
    },
};
use chrono::{DateTime, Utc};
use contracts::{
    common::v1::{ErrorCode, OperationId},
    operations::v1::{OperationStatus, StatusChanged},
    telegram::v1::{prevent_execution_response::Result as Decision, *},
};
use futures_util::StreamExt;
use prost::Message;
use prost_types::Timestamp;
use std::time::SystemTime;
use telegram_application::{Error, load::Source};
use telegram_domain::load::AttachmentsMode;
use tokio::{io::AsyncWriteExt, net::TcpListener};
use uuid::Uuid;

fn parse_id(id: Option<&OperationId>) -> Option<Uuid> {
    let raw = &id?.value;
    Uuid::parse_str(raw)
        .ok()
        .filter(|v| !v.is_nil() && v.to_string() == *raw)
}

fn command(data: &[u8]) -> Option<(Row, DateTime<Utc>)> {
    let cmd = LoadCommand::decode(data).ok()?;
    let operation_id = parse_id(cmd.operation_id.as_ref())?;
    let registry_version = cmd.registry_version?.value;
    let created = cmd.created_at?;
    let expires = cmd.expires_at?;
    if registry_version.trim().is_empty()
        || registry_version.contains('\0')
        || created.seconds.checked_add(86400) != Some(expires.seconds)
        || created.nanos != expires.nanos
        || !(0..1_000_000_000).contains(&expires.nanos)
        || created.seconds < -62135596800
        || expires.seconds > 253402300799
    {
        return None;
    }
    let deadline = DateTime::from_timestamp(expires.seconds, expires.nanos as u32)?;
    let now = Some(Timestamp::from(SystemTime::now()));
    let first = StatusChanged {
        operation_id: cmd.operation_id,
        executor: "telegram".into(),
        operation_type: "load".into(),
        created_at: Some(created),
        started_at: now,
        observed_at: now,
        revision: 1,
        status: OperationStatus::Running.into(),
        details: Some(crate::outbound::load::summary(&Default::default())),
        ..Default::default()
    };
    Some((
        Row {
            operation_id,
            registry_version,
            message_id: Uuid::new_v4(),
            snapshot: first.encode_to_vec(),
            revision: 1,
            published_revision: 0,
        },
        deadline,
    ))
}

async fn commands(mut db: Store, consumer: PullConsumer) -> Result<(), Error> {
    let mut stream = consumer
        .stream()
        .max_messages_per_batch(1)
        .messages()
        .await
        .map_err(|_| Error::Rpc)?;
    while let Some(item) = stream.next().await {
        let message = match item {
            Ok(m) => m,
            Err(e) if e.kind() == MessagesErrorKind::MissingHeartbeat => continue,
            Err(_) => return Err(Error::Rpc),
        };
        if let Some((row, deadline)) = command(&message.payload) {
            if db.accept(&row, deadline).await.is_err() {
                eprintln!("load storage unavailable or busy");
                continue;
            }
        } else {
            eprintln!("load rejected invalid command");
        }
        if messaging::ack(&message).await.is_err() {
            eprintln!("load ack unconfirmed");
        }
    }
    Err(Error::Rpc)
}

async fn decide(db: &mut Store, id: Option<&OperationId>) -> Result<Decision, Error> {
    let id = parse_id(id).ok_or(Error::Input)?;
    let row = db.prevent(id).await?;
    Ok(match row.state.as_str() {
        "prevented" => Decision::Prevented(ExecutionPrevented {}),
        "running" => Decision::Active(ExecutionActive {}),
        _ => Decision::Finished(Box::new(
            StatusChanged::decode(row.snapshot.ok_or(Error::Storage)?.as_slice())
                .map_err(|_| Error::Storage)?,
        )),
    })
}

async fn control(
    mut db: Store,
    c: Client,
    mut requests: async_nats::Subscriber,
) -> Result<(), Error> {
    while let Some(m) = requests.next().await {
        let Some(reply) = m.reply else { continue };
        let operation_id = PreventExecutionRequest::decode(m.payload)
            .ok()
            .and_then(|r| r.operation_id);
        let result = decide(&mut db, operation_id.as_ref())
            .await
            .unwrap_or_else(|err| {
                Decision::Error(contracts::common::v1::Error {
                    code: if err == Error::Input {
                        ErrorCode::InvalidArgument
                    } else {
                        ErrorCode::Unavailable
                    }
                    .into(),
                    message: "cannot confirm prevention".into(),
                })
            });
        let response = PreventExecutionResponse {
            operation_id,
            result: Some(result),
        };
        if messaging::reply(&c, reply, &response).await.is_err() {
            eprintln!("prevent reply unconfirmed");
        }
    }
    Err(Error::Rpc)
}

async fn readiness(listener: TcpListener) -> Result<(), Error> {
    loop {
        let (mut socket, _) = listener.accept().await.map_err(|_| Error::Runner)?;
        let _ = socket.write_all(b"ready\n").await;
    }
}

pub async fn serve(url: &str, nats: &str, addr: &str, source: &impl Source) -> Result<(), Error> {
    serve_with_mode(url, nats, addr, source, AttachmentsMode::Enabled, 1).await
}

pub async fn serve_with_mode(
    url: &str,
    nats: &str,
    addr: &str,
    source: &impl Source,
    attachments_mode: AttachmentsMode,
    rpc_interval_seconds: u32,
) -> Result<(), Error> {
    let mut db = Store::open(url).await?;
    db.lock().await?;
    let connection = messaging::connect(nats).await.map_err(|_| Error::Rpc)?;
    let c = connection.client();
    let js = jetstream::new(c.clone());
    let consumer = messaging::consumer(&js, "COMMANDS", "telegram", "cmd.telegram.v1.load")
        .await
        .map_err(|_| Error::Rpc)?;
    let mut worker =
        Worker::new_with_mode(db, c.clone(), js, attachments_mode, rpc_interval_seconds);
    worker.recover().await?;
    let intake = Store::open(url).await?;
    let guard = Store::open(url).await?;
    let sub = c
        .subscribe("rpc.telegram.v1.prevent_execution")
        .await
        .map_err(|_| Error::Rpc)?;
    c.flush().await.map_err(|_| Error::Rpc)?;
    let listener = TcpListener::bind(addr)
        .await
        .map_err(|_| Error::Configuration)?;
    tokio::try_join!(
        commands(intake, consumer),
        control(guard, c, sub),
        worker.run(source),
        readiness(listener)
    )?;
    Ok(())
}
