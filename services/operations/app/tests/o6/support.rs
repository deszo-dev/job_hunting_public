use super::*;
use std::{
    env,
    io::{BufRead, BufReader, Read},
    net::{TcpListener, TcpStream},
    process::{Child, Command, Stdio},
    thread::{self, JoinHandle},
};

type Reader = JoinHandle<Test<Vec<String>>>;

pub struct App {
    child: Child,
    readers: Vec<Reader>,
}

fn drain_log(pipe: impl Read + Send + 'static) -> Reader {
    thread::spawn(move || {
        let mut events = vec![];
        for line in BufReader::new(pipe).lines() {
            let line = line?;
            for marker in ["o6-test", "postgres://", "nats://", RAW_ERROR] {
                if line.contains(marker) {
                    return Err("Нарушена безопасность журнала".into());
                }
            }
            let row: serde_json::Value = serde_json::from_str(&line)?;
            if let Some(event) = row["event"].as_str() {
                events.push(event.to_owned());
            }
        }
        Ok(events)
    })
}

fn join_log(reader: Reader) -> Test<Vec<String>> {
    reader.join().map_err(|_| "Сбой чтения журнала")?
}

#[test]
fn log_reader_drains_large_output_and_rejects_invalid_lines() -> Test {
    use std::io::{Write, pipe};
    let (read, mut write) = pipe()?;
    let reader = drain_log(read);
    let line = format!(
        "{{\"event\":\"ready\",\"padding\":\"{}\"}}\n",
        "x".repeat(8192)
    );
    for _ in 0..128 {
        write.write_all(line.as_bytes())?;
    }
    drop(write);
    assert_eq!(join_log(reader)?.len(), 128);
    assert!(join_log(drain_log(b"invalid".as_slice())).is_err());
    let unsafe_line = format!("{{\"event\":\"{RAW_ERROR}\"}}");
    assert!(join_log(drain_log(std::io::Cursor::new(unsafe_line))).is_err());
    Ok(())
}

impl Drop for App {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        for reader in self.readers.drain(..) {
            let _ = reader.join();
        }
    }
}

impl App {
    pub async fn start() -> Test<Self> {
        let addr = TcpListener::bind("127.0.0.1:0")?.local_addr()?;
        let port: u16 = env::var("O6_PG_PORT")?.parse()?;
        let mut app = Self {
            readers: Vec::new(),
            child: Command::new(env!("CARGO_BIN_EXE_operations-app"))
                .env_remove("OPERATIONS_CONFIG")
                .env(
                    "OPERATIONS_DATABASE_URL",
                    format!("postgres://o6:o6-test@127.0.0.1:{port}/o6"),
                )
                .env("OPERATIONS_NATS_URL", env::var("NATS_URL")?)
                .env("OPERATIONS_LOG_FORMAT", "json")
                .env("OPERATIONS_LOG_LEVEL", "info")
                .env("OPERATIONS_EVENTS_CONSUMER", "o6")
                .env("OPERATIONS_EVENTS_STREAM", "EVENTS")
                .env("OPERATIONS_READINESS_ADDR", addr.to_string())
                .env("OPERATIONS_PUBLISH_RETRY_INTERVAL_MS", "1000")
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()?,
        };
        // Опустошаем обе трубы до ожидания ready, иначе запись может заблокировать сервис.
        app.readers
            .push(drain_log(app.child.stdout.take().ok_or("stdout")?));
        app.readers
            .push(drain_log(app.child.stderr.take().ok_or("stderr")?));
        for _ in 0..100 {
            if app.child.try_wait()?.is_some() {
                return Err("Operations завершился до ready".into());
            }
            if let Ok(socket) = TcpStream::connect_timeout(&addr, Duration::from_millis(50)) {
                socket.set_read_timeout(Some(Duration::from_secs(2)))?;
                let mut line = String::new();
                BufReader::new(socket).read_line(&mut line)?;
                assert_eq!(line, "ready\n");
                return Ok(app);
            }
            sleep(Duration::from_millis(50)).await;
        }
        Err("Нет ready".into())
    }

    // Имитируем падение, сохраняем только имена проверенных событий.
    pub fn crash(mut self) -> Test<Vec<String>> {
        assert!(self.child.try_wait()?.is_none());
        self.child.kill()?;
        self.child.wait()?;
        let mut events = vec![];
        while let Some(reader) = self.readers.pop() {
            events.extend(join_log(reader)?);
        }
        assert!(events.iter().any(|e| e == "ready"));
        Ok(events)
    }
}

pub fn request(key: &str) -> CreateOperationRequest {
    CreateOperationRequest {
        request_id: Some(RequestId { value: key.into() }),
        executor: "telegram".into(),
        operation_type: "load".into(),
    }
}

pub async fn create(c: &Client, key: &str) -> Test<CreateOperationResponse> {
    Ok(messaging::request(c, CREATE, &request(key), Some(Duration::from_secs(12))).await?)
}

pub fn success(response: CreateOperationResponse) -> Test<OperationId> {
    assert!(response.error.is_none() && response.active_operation_id.is_none());
    Ok(response.operation_id.ok_or("Нет operation_id")?)
}

pub async fn get(c: &Client, id: &OperationId) -> Test<Operation> {
    let response: GetOperationResponse = messaging::request(
        c,
        "rpc.operations.v1.get",
        &GetOperationRequest {
            operation_id: Some(id.clone()),
        },
        None,
    )
    .await?;
    assert!(response.error.is_none());
    let operation = response.operation.ok_or("Нет результата get")?;
    let snapshot = operation.snapshot.as_ref().ok_or("Нет snapshot")?;
    assert_eq!(snapshot.operation_id.as_ref(), Some(id));
    assert_eq!(response.operation_id, snapshot.operation_id);
    assert_eq!(response.processed_sources, snapshot.processed);
    Ok(operation)
}

pub async fn active(c: &Client) -> Test<Option<Operation>> {
    let response: GetActiveOperationResponse = messaging::request(
        c,
        "rpc.operations.v1.get_active",
        &GetActiveOperationRequest {},
        None,
    )
    .await?;
    assert!(response.error.is_none());
    Ok(response.operation)
}

pub async fn history(c: &Client) -> Test<Vec<Operation>> {
    let response: ListOperationsResponse = messaging::request(
        c,
        "rpc.operations.v1.list",
        &ListOperationsRequest::default(),
        None,
    )
    .await?;
    assert!(response.error.is_none() && response.next_page_token.is_empty());
    Ok(response.operations)
}

pub async fn interrupt(c: &Client, id: &OperationId) -> Test<Interrupt> {
    let response: InterruptOperationResponse = messaging::request(
        c,
        "rpc.operations.v1.interrupt",
        &InterruptOperationRequest {
            operation_id: Some(id.clone()),
        },
        Some(Duration::from_secs(10)),
    )
    .await?;
    Ok(response.result.ok_or("Нет результата interrupt")?)
}

pub fn check_status(op: &Operation, status: OperationStatus, revision: u64) -> Test {
    let s = op.snapshot.as_ref().ok_or("Нет снимка")?;
    assert_eq!((s.status(), s.revision), (status, revision));
    Ok(())
}

pub async fn command(consumer: &jetstream::consumer::PullConsumer) -> Test<jetstream::Message> {
    let mut batch = consumer
        .batch()
        .max_messages(1)
        .expires(Duration::from_secs(10))
        .messages()
        .await?;
    let msg = batch.next().await.ok_or("Нет команды")??;
    assert_eq!(msg.subject.as_str(), LOAD);
    Ok(msg)
}

pub fn same_command(first: &async_nats::Message, retry: &async_nats::Message) -> Test {
    assert_eq!(
        MessageId::from_headers(first.headers.as_ref())?,
        MessageId::from_headers(retry.headers.as_ref())?
    );
    assert_eq!(first.payload, retry.payload);
    Ok(())
}

// В том числе для заведомо игнорируемых снимков дожидаемся ACK до чтения.
pub async fn emit(js: &jetstream::Context, snapshot: &StatusChanged) -> Test {
    let ack = messaging::publish(
        js,
        "event.operations.v1.status_changed",
        MessageId::generate(),
        snapshot,
    )
    .await?;
    let mut consumer: jetstream::consumer::PullConsumer =
        js.get_stream("EVENTS").await?.get_consumer("o6").await?;
    timeout(Duration::from_secs(10), async {
        loop {
            if consumer.info().await?.ack_floor.stream_sequence >= ack.sequence {
                return Test::Ok(());
            }
            sleep(Duration::from_millis(30)).await;
        }
    })
    .await??;
    Ok(())
}
