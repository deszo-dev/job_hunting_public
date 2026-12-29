//! Транспорт для адаптеров. Nats-Msg-Id идентифицирует сообщение, request_id остаётся в Protobuf.
use async_nats::{
    Client, Request, RequestErrorKind,
    jetstream::{
        self,
        consumer::{AckPolicy, PullConsumer, pull},
        context::PublishAckFuture,
    },
};
use prost::Message;
use std::{sync::Arc, time::Duration};
use tokio::sync::Notify;

pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("истёк срок ожидания ответа")]
    Timeout,
    #[error("требуется один Nats-Msg-Id в каноническом формате UUID v4")]
    InvalidMessageId,
    #[error("истёк срок ожидания закрытия соединения NATS")]
    ShutdownTimeout,
    #[error("нет обработчика")]
    NoResponders,
    #[error("некорректное сообщение Protobuf")]
    InvalidMessage(#[from] prost::DecodeError),
    #[error("ошибка NATS при операции {0}")]
    Transport(&'static str),
    #[error("настройки существующего consumer отличаются")]
    ConsumerMismatch,
}

/// Владелец соединения. Копии Client можно передавать адаптерам и JetStream.
pub struct Connection {
    client: Client,
    closed: Arc<Notify>,
}

impl Connection {
    pub fn client(&self) -> Client {
        self.client.clone()
    }
}

pub async fn connect(url: &str) -> Result<Connection, Error> {
    let closed = Arc::new(Notify::new());
    let signal = Arc::clone(&closed);
    let client = async_nats::ConnectOptions::new()
        .event_callback(move |event| {
            let signal = Arc::clone(&signal);
            async move {
                if matches!(event, async_nats::Event::Closed) {
                    signal.notify_one();
                }
            }
        })
        .connect(url.to_owned())
        .await
        .map_err(|_| Error::Transport("connect"))?;
    Ok(Connection { client, closed })
}

/// Сначала остановите обработчики и дождитесь подтверждений публикации.
/// Общий срок для flush, drain и события Closed составляет пять секунд.
pub async fn shutdown(connection: Connection) -> Result<(), Error> {
    tokio::time::timeout(Duration::from_secs(5), async {
        connection
            .client
            .flush()
            .await
            .map_err(|_| Error::Transport("flush"))?;
        connection
            .client
            .drain()
            .await
            .map_err(|_| Error::Transport("drain"))?;
        // В async-nats 0.46 drain только ставит команду в очередь.
        // notify_one сохраняет сигнал, даже если Closed пришёл до notified().
        connection.closed.notified().await;
        Ok(())
    })
    .await
    .map_err(|_| Error::ShutdownTimeout)?
}

/// Издатель сохраняет этот UUID вместе с телом до первой публикации.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct MessageId(uuid::Uuid);

impl MessageId {
    pub fn generate() -> Self {
        Self(uuid::Uuid::new_v4())
    }

    pub fn headers(self) -> async_nats::HeaderMap {
        let mut headers = async_nats::HeaderMap::new();
        headers.insert(async_nats::header::NATS_MESSAGE_ID, self.to_string());
        headers
    }

    pub fn from_headers(headers: Option<&async_nats::HeaderMap>) -> Result<Self, Error> {
        let mut values = headers
            .ok_or(Error::InvalidMessageId)?
            .get_all(async_nats::header::NATS_MESSAGE_ID);
        let id = values.next().ok_or(Error::InvalidMessageId)?;
        if values.next().is_some() {
            return Err(Error::InvalidMessageId);
        }
        id.as_str().parse()
    }
}

impl std::fmt::Display for MessageId {
    fn fmt(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(fmt)
    }
}

impl std::str::FromStr for MessageId {
    type Err = Error;
    fn from_str(raw: &str) -> Result<Self, Error> {
        let id = uuid::Uuid::parse_str(raw).map_err(|_| Error::InvalidMessageId)?;
        if id.get_version_num() != 4
            || id.get_variant() != uuid::Variant::RFC4122
            || id.to_string() != raw
        {
            return Err(Error::InvalidMessageId);
        }
        Ok(Self(id))
    }
}

pub fn decode<T: Message + Default>(payload: &[u8]) -> Result<T, Error> {
    Ok(T::decode(payload)?)
}

/// Один вызов. Таймаут не означает, что обработчик не успел выполнить запись.
pub async fn request<T: Message + Default>(
    client: &Client,
    subject: &str,
    body: &impl Message,
    timeout: Option<Duration>,
) -> Result<T, Error> {
    let req = Request::new()
        .headers(MessageId::generate().headers())
        .payload(body.encode_to_vec().into())
        .timeout(Some(timeout.unwrap_or(DEFAULT_TIMEOUT)));
    let response = client
        .send_request(subject.to_owned(), req)
        .await
        .map_err(|err| match err.kind() {
            RequestErrorKind::TimedOut => Error::Timeout,
            RequestErrorKind::NoResponders => Error::NoResponders,
            _ => Error::Transport("request"),
        })?;
    decode(&response.payload)
}

pub async fn reply(
    client: &Client,
    inbox: async_nats::Subject,
    body: &impl Message,
) -> Result<(), Error> {
    client
        .publish_with_headers(
            inbox,
            MessageId::generate().headers(),
            body.encode_to_vec().into(),
        )
        .await
        .map_err(|_| Error::Transport("reply"))
}

/// Повтор после неопределённого PubAck требует того же id и неизменного тела.
pub async fn publish(
    js: &jetstream::Context,
    subject: &str,
    id: MessageId,
    body: &impl Message,
) -> Result<jetstream::publish::PublishAck, Error> {
    let ack: PublishAckFuture = js
        .publish_with_headers(
            subject.to_owned(),
            id.headers(),
            body.encode_to_vec().into(),
        )
        .await
        .map_err(|_| Error::Transport("publish"))?;
    ack.await.map_err(|_| Error::Transport("puback"))
}

pub fn consumer_config(name: &str, filter: &str) -> pull::Config {
    pull::Config {
        durable_name: Some(name.to_owned()),
        filter_subject: filter.to_owned(),
        ack_policy: AckPolicy::Explicit,
        max_deliver: 5,
        backoff: [10, 30, 60, 300].map(Duration::from_secs).to_vec(),
        ..Default::default()
    }
}

pub async fn consumer(
    js: &jetstream::Context,
    stream: &str,
    name: &str,
    filter: &str,
) -> Result<PullConsumer, Error> {
    let stream = js
        .get_stream(stream.to_owned())
        .await
        .map_err(|_| Error::Transport("stream"))?;
    let config = consumer_config(name, filter);
    let consumer = stream
        .get_or_create_consumer(name, config.clone())
        .await
        .map_err(|_| Error::Transport("consumer"))?;
    let actual = &consumer.cached_info().config;
    if actual.filter_subject != filter
        || actual.ack_policy != config.ack_policy
        || actual.max_deliver != config.max_deliver
        || actual.backoff != config.backoff
        || actual.durable_name != config.durable_name
    {
        return Err(Error::ConsumerMismatch);
    }
    Ok(consumer)
}

/// Вызывать только после устойчивой записи результата обработки.
pub async fn ack(message: &jetstream::Message) -> Result<(), Error> {
    message
        .double_ack()
        .await
        .map_err(|_| Error::Transport("ack"))
}
