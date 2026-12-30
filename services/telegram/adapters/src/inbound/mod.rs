pub mod load;
pub mod registry_io;

use std::{ffi::OsString, path::PathBuf};
use telegram_application::{Command, Error, Field, Input};
pub use telegram_domain::load::AttachmentsMode;

pub fn parse_attachments_mode(raw: Option<&str>) -> Result<AttachmentsMode, Error> {
    match raw {
        None | Some("enabled") => Ok(AttachmentsMode::Enabled),
        Some("skip") => Ok(AttachmentsMode::Skip),
        _ => Err(Error::Configuration),
    }
}

/// В реальном режиме нельзя отключать профилактический интервал.
pub fn parse_rpc_interval_seconds(raw: Option<&str>, synthetic: bool) -> Result<u32, Error> {
    match raw {
        None => Ok(if synthetic { 0 } else { 1 }),
        Some(value) => value
            .parse::<u32>()
            .ok()
            .filter(|seconds| (1..=60).contains(seconds) || (synthetic && *seconds == 0))
            .ok_or(Error::Configuration),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CliCommand {
    Auth(Command),
    Serve,
    ServeSynthetic,
    PrepareRegistry {
        from_markdown: PathBuf,
        version: String,
        output: PathBuf,
    },
    ResolveRegistry {
        input: PathBuf,
        manifest_out: PathBuf,
        report_out: Option<PathBuf>,
        max_entries: usize,
    },
}

pub fn command() -> Result<CliCommand, Error> {
    parse_command(std::env::args_os().skip(1))
}

pub fn parse_command(args: impl IntoIterator<Item = OsString>) -> Result<CliCommand, Error> {
    let items: Vec<OsString> = args.into_iter().collect();
    match items.as_slice() {
        [cmd] if cmd == "serve" => Ok(CliCommand::Serve),
        [cmd] if cmd == "serve-synthetic" => Ok(CliCommand::ServeSynthetic),
        [cmd] if cmd == "login" => Ok(CliCommand::Auth(Command::Login)),
        [cmd] if cmd == "check" => Ok(CliCommand::Auth(Command::Check)),
        [cmd, rest @ ..] if cmd == "prepare-registry" => parse_prepare(rest),
        [cmd, rest @ ..] if cmd == "resolve-registry" => parse_resolve(rest),
        _ => Err(Error::Configuration),
    }
}

fn parse_prepare(args: &[OsString]) -> Result<CliCommand, Error> {
    let mut from_markdown = None;
    let mut version = None;
    let mut output = None;
    let mut idx = 0;
    while idx < args.len() {
        let Some(flag) = args[idx].to_str() else {
            return Err(Error::Configuration);
        };
        let Some(val) = args.get(idx + 1) else {
            return Err(Error::Configuration);
        };
        match flag {
            "--from-markdown" if from_markdown.is_none() => {
                from_markdown = Some(PathBuf::from(val));
            }
            "--version" if version.is_none() => {
                let v = val.to_str().ok_or(Error::Configuration)?;
                if v.trim().is_empty() {
                    return Err(Error::Configuration);
                }
                version = Some(v.to_owned());
            }
            "--output" if output.is_none() => {
                output = Some(PathBuf::from(val));
            }
            _ => return Err(Error::Configuration),
        }
        idx += 2;
    }
    Ok(CliCommand::PrepareRegistry {
        from_markdown: from_markdown.ok_or(Error::Configuration)?,
        version: version.ok_or(Error::Configuration)?,
        output: output.ok_or(Error::Configuration)?,
    })
}

fn parse_resolve(args: &[OsString]) -> Result<CliCommand, Error> {
    let mut input = None;
    let mut manifest_out = None;
    let mut report_out = None;
    let mut max_entries = None;
    let mut idx = 0;
    while idx < args.len() {
        let Some(flag) = args[idx].to_str() else {
            return Err(Error::Configuration);
        };
        let Some(val) = args.get(idx + 1) else {
            return Err(Error::Configuration);
        };
        match flag {
            "--input" if input.is_none() => {
                input = Some(PathBuf::from(val));
            }
            "--manifest-out" if manifest_out.is_none() => {
                manifest_out = Some(PathBuf::from(val));
            }
            "--report-out" if report_out.is_none() => {
                report_out = Some(PathBuf::from(val));
            }
            "--max-entries" if max_entries.is_none() => {
                let parsed = val
                    .to_str()
                    .ok_or(Error::Configuration)?
                    .parse::<usize>()
                    .map_err(|_| Error::Configuration)?;
                if parsed == 0 {
                    return Err(Error::Configuration);
                }
                max_entries = Some(parsed);
            }
            _ => return Err(Error::Configuration),
        }
        idx += 2;
    }
    Ok(CliCommand::ResolveRegistry {
        input: input.ok_or(Error::Configuration)?,
        manifest_out: manifest_out.ok_or(Error::Configuration)?,
        report_out,
        max_entries: max_entries.unwrap_or(1),
    })
}

pub struct Terminal;
impl Input for Terminal {
    fn read(&self, field: Field) -> Result<String, Error> {
        let prompt = match field {
            Field::Phone => "Телефон: ",
            Field::Code => "Код: ",
            Field::Password => "Пароль 2FA: ",
        };
        let value = rpassword::prompt_password(prompt).map_err(|_| Error::Input)?;
        if value.trim().is_empty() {
            return Err(Error::Input);
        }
        Ok(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(items: &[&str]) -> Vec<OsString> {
        items.iter().map(OsString::from).collect()
    }

    #[test]
    fn preserves_auth_commands_and_parses_registry_commands() {
        assert!(matches!(
            parse_command(args(&["login"])),
            Ok(CliCommand::Auth(Command::Login))
        ));
        assert!(matches!(
            parse_command(args(&["check"])),
            Ok(CliCommand::Auth(Command::Check))
        ));
        assert_eq!(parse_command(args(&[])), Err(Error::Configuration));
        assert_eq!(
            parse_command(args(&["login", "extra"])),
            Err(Error::Configuration)
        );
        assert_eq!(
            parse_command(args(&["prepare-registry", "--from-markdown", "a.md"])),
            Err(Error::Configuration)
        );
        assert_eq!(
            parse_command(args(&[
                "prepare-registry",
                "--from-markdown",
                "services/telegram/registry/synthetic-bulk.md",
                "--version",
                "tg-synthetic-bulk-v1",
                "--output",
                "out.json",
            ])),
            Ok(CliCommand::PrepareRegistry {
                from_markdown: PathBuf::from("services/telegram/registry/synthetic-bulk.md"),
                version: "tg-synthetic-bulk-v1".into(),
                output: PathBuf::from("out.json"),
            })
        );
        assert_eq!(
            parse_command(args(&[
                "resolve-registry",
                "--input",
                "in.json",
                "--manifest-out",
                "manifest.json",
            ])),
            Ok(CliCommand::ResolveRegistry {
                input: PathBuf::from("in.json"),
                manifest_out: PathBuf::from("manifest.json"),
                report_out: None,
                max_entries: 1,
            })
        );
        assert_eq!(
            parse_command(args(&[
                "resolve-registry",
                "--input",
                "in.json",
                "--manifest-out",
                "manifest.json",
                "--max-entries",
                "0",
            ])),
            Err(Error::Configuration)
        );
    }

    #[test]
    fn live_rpc_pacing_cannot_be_disabled() {
        assert_eq!(parse_rpc_interval_seconds(None, false), Ok(1));
        assert_eq!(parse_rpc_interval_seconds(Some("2"), false), Ok(2));
        assert_eq!(parse_rpc_interval_seconds(None, true), Ok(0));
        assert_eq!(parse_rpc_interval_seconds(Some("0"), true), Ok(0));
        for invalid in ["0", "-1", "", "abc", "61"] {
            assert_eq!(
                parse_rpc_interval_seconds(Some(invalid), false),
                Err(Error::Configuration)
            );
        }
    }
    #[test]
    fn parses_attachments_mode_strictly() {
        assert_eq!(
            parse_attachments_mode(None),
            Ok(telegram_domain::load::AttachmentsMode::Enabled)
        );
        assert_eq!(
            parse_attachments_mode(Some("enabled")),
            Ok(telegram_domain::load::AttachmentsMode::Enabled)
        );
        assert_eq!(
            parse_attachments_mode(Some("skip")),
            Ok(telegram_domain::load::AttachmentsMode::Skip)
        );
        for invalid in ["", "SKIP", "disabled", "invalid"] {
            assert_eq!(
                parse_attachments_mode(Some(invalid)),
                Err(Error::Configuration)
            );
        }
    }
}
