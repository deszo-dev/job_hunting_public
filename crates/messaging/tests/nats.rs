use async_nats::jetstream;
use contracts::{
    common::v1::{OperationId, RegistryVersion, RequestId},
    operations::v1::{
        CreateOperationRequest, CreateOperationResponse, GetOperationRequest, GetOperationResponse,
        OperationStatus, StatusChanged,
    },
    telegram::v1::LoadCommand,
};
use futures_util::{FutureExt, StreamExt};
use messaging::*;
use std::{env, time::Duration};
use tokio::time::timeout;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
const RPC: &str = "rpc.operations.v1.create";
const GET: &str = "rpc.operations.v1.get";
const CMD: &str = "cmd.telegram.v1.load";
const EVENT: &str = "event.operations.v1.status_changed";

#[test]
fn message_id_format() -> Result<()> {
    let id = MessageId::generate();
    assert_eq!(MessageId::from_headers(Some(&id.headers()))?, id);
    for invalid in [
        id.to_string().replace('-', ""),
        "1472E7F0-FAE0-438F-A660-519499ECDA17".into(),
        "1472e7f0-fae0-138f-a660-519499ecda17".into(),
        "1472e7f0-fae0-438f-0660-519499ecda17".into(),
    ] {
        assert!(matches!(
            invalid.parse::<MessageId>(),
            Err(Error::InvalidMessageId)
        ));
    }
    assert!(MessageId::from_headers(None).is_err());
    let mut headers = id.headers();
    headers.append(async_nats::header::NATS_MESSAGE_ID, id.to_string());
    assert!(MessageId::from_headers(Some(&headers)).is_err());
    Ok(())
}

#[test]
fn policy() {
    let cfg = consumer_config("demo", CMD);
    assert_eq!(cfg.max_deliver, 5);
    assert_eq!(cfg.backoff, [10, 30, 60, 300].map(Duration::from_secs));
    assert_eq!(DEFAULT_TIMEOUT, Duration::from_secs(5));
    assert!(matches!(
        decode::<CreateOperationRequest>(&[255]),
        Err(Error::InvalidMessage(_))
    ));
}

#[tokio::test]
#[ignore = "запускается через python3 infra/nats/test.py"]
async fn live() -> Result<()> {
    timeout(Duration::from_secs(30), scenario()).await?
}

async fn scenario() -> Result<()> {
    let connection = connect(&env::var("NATS_URL")?).await?;
    let client = connection.client();
    let js = jetstream::new(client.clone());
    let operation_id = Some(OperationId {
        value: "39f03865-afb8-4b83-82d8-bbf1ac2a337d".into(),
    });
    let call = CreateOperationRequest {
        request_id: Some(RequestId {
            value: "e22cf228-78aa-4294-b87d-04617c5c97eb".into(),
        }),
        executor: "telegram".into(),
        operation_type: "load".into(),
    };
    let created = CreateOperationResponse {
        operation_id: operation_id.clone(),
        ..Default::default()
    };
    let get = GetOperationRequest {
        operation_id: operation_id.clone(),
    };
    let at = |seconds| Some(prost_types::Timestamp { seconds, nanos: 0 });
    let command = LoadCommand {
        operation_id: operation_id.clone(),
        registry_version: Some(RegistryVersion {
            value: "registry-31".into(),
        }),
        created_at: at(1800000000),
        expires_at: at(1800086400),
    };
    let snapshot = StatusChanged {
        operation_id: operation_id.clone(),
        executor: call.executor.clone(),
        operation_type: call.operation_type.clone(),
        created_at: command.created_at,
        started_at: at(1800000001),
        observed_at: at(1800000002),
        status: OperationStatus::Running as i32,
        revision: 1,
        processed: 9007199254740993,
        ..Default::default()
    };
    let next = StatusChanged {
        revision: 2,
        processed: snapshot.processed + 1,
        observed_at: at(1800000003),
        ..snapshot.clone()
    };
    let command_id: MessageId = "78069b67-27aa-4579-8be0-e9eaf36e3932".parse()?;
    let snapshot_id: MessageId = "1472e7f0-fae0-438f-a660-519499ecda17".parse()?;
    let response = GetOperationResponse {
        operation_id,
        processed_sources: 9007199254740993,
        ..Default::default()
    };
    let commands = consumer(&js, "COMMANDS", "telegram", CMD).await?;
    let events = consumer(&js, "EVENTS", "operations", EVENT).await?;
    if env::var("PHASE")? == "before" {
        assert!(matches!(
            request::<CreateOperationResponse>(&client, RPC, &call, None).await,
            Err(Error::NoResponders)
        ));
        let mut sub = client.subscribe(RPC).await?;
        let mut lookup = client.subscribe(GET).await?;
        client.flush().await?;
        let server = async {
            let msg = lookup.next().await.ok_or("нет GetOperation")?;
            assert_eq!(decode::<GetOperationRequest>(&msg.payload)?, get);
            reply(&client, msg.reply.ok_or("нет inbox")?, &response).await?;
            let msg = sub.next().await.ok_or("нет запроса")?;
            let first = MessageId::from_headers(msg.headers.as_ref())?;
            assert_eq!(decode::<CreateOperationRequest>(&msg.payload)?, call);
            reply(&client, msg.reply.ok_or("нет inbox")?, &created).await?;
            let msg = sub.next().await.ok_or("нет запроса")?;
            assert_ne!(first, MessageId::from_headers(msg.headers.as_ref())?);
            assert_eq!(decode::<CreateOperationRequest>(&msg.payload)?, call);
            client
                .publish_with_headers(
                    msg.reply.ok_or("нет inbox")?,
                    MessageId::generate().headers(),
                    vec![255].into(),
                )
                .await?;
            Result::Ok(())
        };
        let caller = async {
            assert_eq!(
                request::<GetOperationResponse>(&client, GET, &get, None).await?,
                response
            );
            assert_eq!(
                request::<CreateOperationResponse>(&client, RPC, &call, None).await?,
                created
            );
            assert!(matches!(
                request::<CreateOperationResponse>(&client, RPC, &call, None).await,
                Err(Error::InvalidMessage(_))
            ));
            Result::Ok(())
        };
        tokio::try_join!(server, caller)?;
        for duration in [None, Some(Duration::from_millis(100))] {
            let start = tokio::time::Instant::now();
            assert!(matches!(
                request::<CreateOperationResponse>(&client, RPC, &call, duration).await,
                Err(Error::Timeout)
            ));
            assert!(start.elapsed() >= duration.unwrap_or(DEFAULT_TIMEOUT));
            assert!(start.elapsed() < duration.unwrap_or(DEFAULT_TIMEOUT) + Duration::from_secs(2));
            assert!(sub.next().await.is_some());
            assert!(
                timeout(Duration::from_millis(150), sub.next())
                    .await
                    .is_err()
            );
        }
        println!("RPC: GetOperation, нет обработчика, неверный ответ, 5 с и 100 мс без повтора");
        publish(&js, "cmd.other.v1.load", MessageId::generate(), &command).await?;
        let first = publish(&js, CMD, command_id, &command).await?;
        assert_eq!(first.stream, "COMMANDS");
        assert!(!first.duplicate);
        let duplicate = publish(&js, CMD, command_id, &command).await?;
        assert!(duplicate.duplicate);
        assert_eq!(duplicate.sequence, first.sequence);
        println!("Повтор команды с тем же Nats-Msg-Id подтверждён как дубликат");
        assert_eq!(
            publish(&js, EVENT, snapshot_id, &snapshot).await?.stream,
            "EVENTS"
        );
        assert!(publish(&js, EVENT, snapshot_id, &snapshot).await?.duplicate);
        let next_id = MessageId::generate();
        assert_ne!(next_id, snapshot_id);
        assert!(!publish(&js, EVENT, next_id, &next).await?.duplicate);
        let mut incoming = commands.messages().await?;
        let msg = incoming.next().await.ok_or("нет команды")??;
        assert_eq!(msg.subject.as_str(), CMD);
        assert_eq!(MessageId::from_headers(msg.headers.as_ref())?, command_id);
        assert_eq!(decode::<LoadCommand>(&msg.payload)?, command);
        ack(&msg).await?;
    } else {
        assert_eq!(commands.cached_info().num_ack_pending, 0);
        assert_eq!(commands.cached_info().num_pending, 0);
        assert_eq!(commands.cached_info().ack_floor.consumer_sequence, 1);
        let mut incoming = events.messages().await?;
        let event = incoming.next().await.ok_or("нет снимка")??;
        assert_eq!(
            MessageId::from_headers(event.headers.as_ref())?,
            snapshot_id
        );
        assert_eq!(decode::<StatusChanged>(&event.payload)?, snapshot);
        ack(&event).await?;
        let newer = incoming.next().await.ok_or("нет следующей ревизии")??;
        assert_ne!(
            MessageId::from_headers(newer.headers.as_ref())?,
            snapshot_id
        );
        assert_eq!(decode::<StatusChanged>(&newer.payload)?, next);
        ack(&newer).await?;
        println!(
            "LoadCommand и StatusChanged: повторы сохраняют UUID, ревизии 1 и 2 имеют разные UUID"
        );
        println!("После перезапуска сохранены ACK команды и снимок");
        let mut cfg = consumer_config("budget", CMD);
        cfg.backoff = vec![Duration::from_millis(200); 4];
        let budget = js
            .get_stream("COMMANDS")
            .await?
            .create_consumer(cfg)
            .await?;
        let mut incoming = budget.messages().await?;
        for count in 1..=5 {
            let msg = incoming.next().await.ok_or("нет доставки")??;
            assert_eq!(msg.info()?.delivered, count);
            assert_eq!(MessageId::from_headers(msg.headers.as_ref())?, command_id);
            assert_eq!(decode::<LoadCommand>(&msg.payload)?, command);
        }
        assert!(
            timeout(Duration::from_secs(1), incoming.next())
                .await
                .is_err()
        );
        println!("Без ACK получены доставки 1–5, шестой нет");
    }
    let probe = client.clone();
    let mut subscription = probe.subscribe(probe.new_inbox()).await?;
    shutdown(connection).await?;
    assert!(matches!(subscription.next().now_or_never(), Some(None)));
    assert!(probe.flush().await.is_err());
    println!("После shutdown подписка закрыта, копия клиента отклоняет flush");
    Ok(())
}
