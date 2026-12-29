mod configuration;
use operations_adapters::{
    inbound::{
        read::ReadHandlers,
        rpc::{
            run_recovery_loop, serve_create, serve_interrupt, subscribe_create, subscribe_interrupt,
        },
        serve_readiness,
        snapshots::{open_consumer, serve_snapshots},
    },
    outbound::{
        nats::{JetStreamCommandPublisher, NatsExecutorControl, NatsRegistryClient},
        postgres::Store,
    },
};
use operations_application::{ApplySnapshot, OperationQueries, OperationsService, SystemClock};
use std::{process::ExitCode, sync::Arc, time::Duration};
use tokio::{net::TcpListener, signal, sync::watch};

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("{message}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<(), &'static str> {
    let settings = configuration::load()?;
    let format = match settings.log_format {
        configuration::LogFormat::Console => observability::Format::Console,
        configuration::LogFormat::Json => observability::Format::Json,
    };
    observability::init("operations", &settings.log_level, format)
        .map_err(|_| "Проверьте log_level и настройки логирования")?;
    #[cfg(unix)]
    let shutdown = {
        use signal::unix::{SignalKind, signal};
        let mut terminate = signal(SignalKind::terminate()).map_err(|_| "Ошибка SIGTERM")?;
        let mut interrupt = signal(SignalKind::interrupt()).map_err(|_| "Ошибка SIGINT")?;
        async move {
            tokio::select! {
                _ = terminate.recv() => (),
                _ = interrupt.recv() => (),
            }
            Ok(())
        }
    };
    #[cfg(not(unix))]
    let shutdown = signal::ctrl_c();

    let Some((database_url, nats_url)) = settings.database_url.zip(settings.nats_url) else {
        let listener = TcpListener::bind(settings.readiness_addr)
            .await
            .map_err(|_| "Не удалось открыть readiness_addr")?;
        tracing::info!(event = "ready");
        let outcome = tokio::select! {
            result = serve_readiness(listener) => result.map_err(|_| "Ошибка readiness"),
            result = shutdown => result.map_err(|_: std::io::Error| "Ошибка обработки сигнала"),
        };
        tracing::info!(event = "stopped");
        return outcome;
    };

    let store = Store::new(&database_url).map_err(|_| "Не удалось подключиться к PostgreSQL")?;
    store
        .check_ready()
        .await
        .map_err(|_| "PostgreSQL или схема operations недоступны")?;
    let connection = messaging::connect(&nats_url)
        .await
        .map_err(|_| "Не удалось подключиться к NATS")?;
    let client = connection.client();
    let publisher = JetStreamCommandPublisher::from_client(client.clone());
    publisher
        .check_ready()
        .await
        .map_err(|_| "Поток JetStream COMMANDS недоступен")?;
    let consumer = match open_consumer(
        &connection.client(),
        &settings.events_stream,
        &settings.events_consumer,
    )
    .await
    {
        Ok(consumer) => consumer,
        Err(_) => {
            let _ = messaging::shutdown(connection).await;
            return Err("Не удалось открыть consumer снимков");
        }
    };
    let apply = ApplySnapshot::new(store.clone());
    let queries = Arc::new(OperationQueries::new(store.clone(), SystemClock));
    let service = Arc::new(OperationsService::new(
        store,
        NatsRegistryClient::new(client.clone(), None),
        publisher,
        NatsExecutorControl::new(client.clone(), None),
        SystemClock,
    ));

    let handlers = ReadHandlers::subscribe(&client)
        .await
        .map_err(|_| "Не удалось подписаться на RPC чтения операций")?;
    let create_sub = subscribe_create(&client)
        .await
        .map_err(|_| "Не удалось подписаться на создание операций")?;
    let interrupt_sub = subscribe_interrupt(&client)
        .await
        .map_err(|_| "Не удалось подписаться на ручное завершение операций")?;
    client
        .flush()
        .await
        .map_err(|_| "Не удалось подтвердить подписки NATS")?;

    let (stop_tx, stop_rx) = watch::channel(false);
    let mut snapshot_stop = stop_rx.clone();
    let listener = TcpListener::bind(settings.readiness_addr)
        .await
        .map_err(|_| "Не удалось открыть readiness_addr")?;
    tracing::info!(event = "ready");
    let mut snapshots = tokio::spawn(async move {
        let stop = async move {
            let _ = snapshot_stop.wait_for(|stopped| *stopped).await;
        };
        serve_snapshots(consumer, apply, stop).await
    });
    let read_task = tokio::spawn(handlers.serve(client.clone(), queries, stop_rx.clone()));
    let create_task = tokio::spawn(serve_create(
        client.clone(),
        create_sub,
        Arc::clone(&service),
        stop_rx.clone(),
    ));
    let interrupt_task = tokio::spawn(serve_interrupt(
        client.clone(),
        interrupt_sub,
        Arc::clone(&service),
        stop_rx.clone(),
    ));
    let recovery_task = tokio::spawn(run_recovery_loop(
        Arc::clone(&service),
        Duration::from_millis(settings.publish_retry_interval_ms),
        stop_rx,
    ));

    let mut outcome = tokio::select! {
        result = serve_readiness(listener) => result.map_err(|_| "Ошибка readiness"),
        result = &mut snapshots => match result {
            Ok(Ok(())) => Ok(()),
            _ => Err("Ошибка обработчика снимков"),
        },
        result = shutdown => result.map_err(|_: std::io::Error| "Ошибка обработки сигнала"),
    };
    let _ = stop_tx.send(true);
    if !snapshots.is_finished() && !matches!(snapshots.await, Ok(Ok(()))) && outcome.is_ok() {
        outcome = Err("Ошибка остановки обработчика снимков");
    }
    let _ = read_task.await;
    let _ = create_task.await;
    let _ = interrupt_task.await;
    let _ = recovery_task.await;
    let close_result = messaging::shutdown(connection)
        .await
        .map_err(|_| "Ошибка закрытия соединения NATS");
    tracing::info!(event = "stopped");
    outcome.and(close_result)
}
