use std::{env, fs, path::Path, process::ExitCode};
use telegram_adapters::{
    inbound::{self, CliCommand, registry_io},
    outbound,
};
use telegram_application::Error;

fn read_api_credentials() -> Result<(i32, String), Error> {
    let id = env::var("TG_API_ID")
        .ok()
        .and_then(|s| s.parse::<i32>().ok())
        .filter(|i| *i > 0)
        .ok_or(Error::Configuration)?;
    let hash = env::var("TG_API_HASH").map_err(|_| Error::Configuration)?;
    if hash.len() != 32 || !hash.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(Error::Configuration);
    }
    Ok((id, hash))
}

fn write_text_file(path: &Path, content: &str) -> Result<(), Error> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent).map_err(|_| Error::Storage)?;
    }
    fs::write(path, format!("{content}\n")).map_err(|_| Error::Storage)
}

fn read_attachments_mode() -> Result<inbound::AttachmentsMode, Error> {
    let raw = match env::var("TELEGRAM_ATTACHMENTS_MODE") {
        Ok(value) => Some(value),
        Err(env::VarError::NotPresent) => None,
        Err(env::VarError::NotUnicode(_)) => return Err(Error::Configuration),
    };
    inbound::parse_attachments_mode(raw.as_deref())
}

async fn run() -> Result<(), Error> {
    match inbound::command()? {
        mode @ (CliCommand::ServeSynthetic | CliCommand::Serve) => {
            let get = |key| env::var(key).map_err(|_| Error::Configuration);
            let url = get("TELEGRAM_DATABASE_URL")?;
            let nats = get("TELEGRAM_NATS_URL")?;
            let addr = get("TELEGRAM_READINESS_ADDR")?;
            let attachments_mode = read_attachments_mode()?;
            let interval = match env::var("TELEGRAM_RPC_INTERVAL_SECONDS") {
                Ok(value) => Some(value),
                Err(env::VarError::NotPresent) => None,
                Err(env::VarError::NotUnicode(_)) => return Err(Error::Configuration),
            };
            let interval = inbound::parse_rpc_interval_seconds(
                interval.as_deref(),
                mode == CliCommand::ServeSynthetic,
            )?;
            if mode == CliCommand::Serve {
                let (id, _) = read_api_credentials()?;
                outbound::serve_with_mode(id, &url, &nats, &addr, attachments_mode, interval).await
            } else {
                let scenario = env::var("TELEGRAM_SCENARIO").unwrap_or_else(|_| "normal".into());
                let mut data = env::var("TELEGRAM_FIXTURE").ok();
                // Большая синтетика не помещается в окружение процесса.
                if data.as_deref() == Some("-") {
                    use std::io::Read;
                    const MAX: u64 = 16 * 1024 * 1024;
                    let mut raw = String::new();
                    std::io::stdin()
                        .take(MAX + 1)
                        .read_to_string(&mut raw)
                        .map_err(|_| Error::Configuration)?;
                    if raw.len() as u64 > MAX {
                        return Err(Error::Configuration);
                    }
                    data = Some(raw);
                }
                let fixture = outbound::synthetic::Fixture::new(&scenario, data.as_deref())?;
                inbound::load::serve_with_mode(
                    &url,
                    &nats,
                    &addr,
                    &fixture,
                    attachments_mode,
                    interval,
                )
                .await
            }
        }
        CliCommand::Auth(command) => {
            let (id, hash) = read_api_credentials()?;
            let result = outbound::run(command, &inbound::Terminal, id, &hash).await?;
            println!("OK {result:?}");
            Ok(())
        }
        CliCommand::PrepareRegistry {
            from_markdown,
            version,
            output,
        } => {
            let markdown = fs::read_to_string(&from_markdown).map_err(|_| Error::Storage)?;
            let rows = registry_io::parse_issue7_markdown(&markdown)?;
            let source_doc = from_markdown.to_string_lossy().replace('\\', "/");
            let input_file = registry_io::build_issue7_input(&version, Some(&source_doc), &rows)?;
            let count = input_file.entries.len();
            registry_io::write_registry_input(&output, &input_file)?;
            println!("OK Prepared entries={count} version={version}");
            Ok(())
        }
        CliCommand::ResolveRegistry {
            input,
            manifest_out,
            report_out,
            max_entries,
        } => {
            let input_file = registry_io::read_registry_input(&input)?;
            let entries = input_file.to_entries()?;
            if entries.len() > max_entries {
                return Err(Error::Configuration);
            }
            let (id, hash) = read_api_credentials()?;
            let resolved = outbound::run_resolve(id, &hash, &input_file.version, &entries).await?;
            let manifest = resolved.to_source_manifest();
            let manifest_json = registry_io::format_source_manifest(&manifest)?;
            write_text_file(&manifest_out, &manifest_json)?;
            if let Some(report_path) = report_out {
                let report_json = registry_io::format_resolution_report(&resolved)?;
                write_text_file(&report_path, &report_json)?;
            }
            println!(
                "OK resolved={} unique={} aliases={} unresolved={}",
                resolved.summary.resolved_inputs,
                resolved.summary.unique_channels,
                resolved.summary.alias_inputs,
                resolved.summary.unresolved_inputs
            );
            Ok(())
        }
    }
}

#[tokio::main(worker_threads = 2)]
async fn main() -> ExitCode {
    std::panic::set_hook(Box::new(|_| eprintln!("FAILED INTERNAL")));
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            match e {
                Error::FloodWait(Some(seconds)) => {
                    eprintln!("FAILED FLOOD_WAIT wait_seconds={seconds}")
                }
                Error::FloodWait(None) => eprintln!("FAILED FLOOD_WAIT"),
                _ => eprintln!("FAILED {e:?}"),
            }
            ExitCode::FAILURE
        }
    }
}
