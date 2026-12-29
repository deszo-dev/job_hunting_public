mod configuration;

use configuration::Mode;
use sources_adapters::{
    inbound::{
        import::{ImportError, import_reader},
        readiness::serve_readiness,
        rpc::{
            serve_get_registry, serve_get_registry_version, subscribe_get_registry,
            subscribe_get_registry_version,
        },
    },
    outbound::postgres::Store,
};
use sources_application::{Error as RegistryError, Registry};
use sources_domain::Platform;
use std::{env, ffi::OsString, fs::File, io, path::PathBuf, process::ExitCode, sync::Arc};
use tokio::{net::TcpListener, signal, sync::watch};

enum Command {
    Serve,
    Import(OsString),
}

fn parse_command(args: impl IntoIterator<Item = OsString>) -> Result<Command, &'static str> {
    let mut args = args.into_iter();
    match (args.next(), args.next(), args.next()) {
        (None, _, _) => Ok(Command::Serve),
        (Some(cmd), None, None) if cmd == "serve" => Ok(Command::Serve),
        (Some(cmd), Some(path), None) if cmd == "import" && !path.is_empty() => {
            Ok(Command::Import(path))
        }
        _ => Err("Использование: sources-app [serve | import <file|->]"),
    }
}

fn init_logging(settings: &configuration::Settings) -> Result<(), &'static str> {
    let format = match settings.log_format {
        configuration::LogFormat::Console => observability::Format::Console,
        configuration::LogFormat::Json => observability::Format::Json,
    };
    observability::init("sources", &settings.log_level, format)
        .map_err(|_| "Проверьте log_level и настройки логирования")
}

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
    match parse_command(env::args_os().skip(1))? {
        Command::Serve => run_serve().await,
        Command::Import(path) => run_import(path).await,
    }
}

async fn run_import(path: OsString) -> Result<(), &'static str> {
    let settings = configuration::load(Mode::Import)?;
    init_logging(&settings)?;
    let database_url = settings
        .database_url
        .as_deref()
        .ok_or("Укажите непустой database_url")?;
    let store = Store::new(database_url).map_err(|_| "Не удалось подключиться к PostgreSQL")?;
    store
        .check_ready()
        .await
        .map_err(|_| "PostgreSQL или схема sources недоступны")?;
    let registry = Registry::new(store);
    let outcome = if path == "-" {
        import_reader(&registry, io::stdin().lock()).await
    } else {
        let file =
            File::open(PathBuf::from(path)).map_err(|_| "Не удалось открыть файл импорта")?;
        import_reader(&registry, file).await
    };
    match outcome {
        Ok(_) => {
            tracing::info!(event = "registry_imported");
            Ok(())
        }
        Err(ImportError::ResponseTooLarge) => {
            Err("Размер ответа GetRegistry превышает допустимый предел NATS (1020 КиБ)")
        }
        Err(ImportError::TooLarge) => {
            Err("Размер файла импорта превышает допустимый предел (4 МиБ)")
        }
        Err(ImportError::InvalidFormat) => Err("Некорректный JSON-манифест импорта"),
        Err(ImportError::UnsupportedSchemaVersion(_)) => {
            Err("Неподдерживаемая версия схемы манифеста импорта")
        }
        Err(ImportError::Io) => Err("Не удалось прочитать файл импорта"),
        Err(ImportError::Registry(RegistryError::Conflict)) => {
            Err("Версия реестра уже существует с другим составом")
        }
        Err(ImportError::Registry(RegistryError::Invalid)) => Err("Некорректный состав реестра"),
        Err(ImportError::Registry(RegistryError::Storage)) => {
            Err("Хранилище Source Service недоступно")
        }
        Err(ImportError::Registry(RegistryError::NotFound)) => Err("Версия реестра не найдена"),
    }
}

async fn run_serve() -> Result<(), &'static str> {
    let settings = configuration::load(Mode::Serve)?;
    init_logging(&settings)?;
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

    let database_url = settings
        .database_url
        .as_deref()
        .ok_or("Укажите непустой database_url")?;
    let nats_url = settings
        .nats_url
        .as_deref()
        .ok_or("Укажите непустой nats_url для режима serve")?;
    let store = Store::new(database_url).map_err(|_| "Не удалось подключиться к PostgreSQL")?;
    store
        .check_ready()
        .await
        .map_err(|_| "PostgreSQL или схема sources недоступны")?;
    let connection = messaging::connect(nats_url)
        .await
        .map_err(|_| "Не удалось подключиться к NATS")?;
    let client = connection.client();
    let version_sub = match subscribe_get_registry_version(&client).await {
        Ok(sub) => sub,
        Err(_) => {
            let _ = messaging::shutdown(connection).await;
            return Err("Не удалось подписаться на GetRegistryVersion");
        }
    };
    let registry_sub = match subscribe_get_registry(&client).await {
        Ok(sub) => sub,
        Err(_) => {
            let _ = messaging::shutdown(connection).await;
            return Err("Не удалось подписаться на GetRegistry");
        }
    };
    if client.flush().await.is_err() {
        let _ = messaging::shutdown(connection).await;
        return Err("Не удалось подтвердить подписки NATS");
    }

    let listener = match TcpListener::bind(settings.readiness_addr).await {
        Ok(listener) => listener,
        Err(_) => {
            let _ = messaging::shutdown(connection).await;
            return Err("Не удалось открыть readiness_addr");
        }
    };
    let registry = Arc::new(Registry::new(store));
    let platform = Platform(settings.rpc_platform);
    let (stop_tx, stop_rx) = watch::channel(false);
    tracing::info!(event = "ready");
    let version_task = tokio::spawn(serve_get_registry_version(
        client.clone(),
        version_sub,
        Arc::clone(&registry),
        platform.clone(),
        stop_rx.clone(),
    ));
    let registry_task = tokio::spawn(serve_get_registry(
        client,
        registry_sub,
        registry,
        platform,
        stop_rx,
    ));

    let outcome = tokio::select! {
        result = serve_readiness(listener) => result.map_err(|_| "Ошибка readiness"),
        result = shutdown => result.map_err(|_: io::Error| "Ошибка обработки сигнала"),
    };
    let _ = stop_tx.send(true);
    let _ = version_task.await;
    let _ = registry_task.await;
    let close_result = messaging::shutdown(connection)
        .await
        .map_err(|_| "Ошибка закрытия соединения NATS");
    tracing::info!(event = "stopped");
    outcome.and(close_result)
}
