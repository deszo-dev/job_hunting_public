use serde::{Deserialize, Serialize};
use std::{fs, path::Path};
use telegram_application::Error;
use telegram_domain::registry::{
    ChannelId, EntryOutcome, RegistryInputEntry, ResolvedRegistry, ResolvedVia, SourceManifest,
    UnresolvedReason,
};

pub const REGISTRY_INPUT_SCHEMA_VERSION: u32 = 1;
pub const SOURCE_MANIFEST_SCHEMA_VERSION: u32 = 1;
pub const RESOLUTION_REPORT_SCHEMA_VERSION: u32 = 1;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Issue7Row {
    pub address: String,
    pub title: String,
    pub section: String,
    pub line: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RegistryInputFile {
    pub schema_version: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_doc: Option<String>,
    pub version: String,
    pub entries: Vec<RegistryInputRecord>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RegistryInputRecord {
    pub address: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_channel_id: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub section: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_line: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

impl RegistryInputFile {
    pub fn to_entries(&self) -> Result<Vec<RegistryInputEntry>, Error> {
        if self.schema_version != REGISTRY_INPUT_SCHEMA_VERSION
            || self.version.trim().is_empty()
            || self.entries.is_empty()
        {
            return Err(Error::Configuration);
        }
        self.entries
            .iter()
            .map(|row| {
                let expected_channel_id = match row.expected_channel_id {
                    Some(raw) => Some(ChannelId::new(raw).ok_or(Error::Configuration)?),
                    None => None,
                };
                Ok(RegistryInputEntry {
                    original_address: row.address.clone(),
                    expected_channel_id,
                })
            })
            .collect()
    }
}

fn section_key(heading: &str) -> Option<&'static str> {
    let title = heading.strip_prefix("### ")?.trim();
    if title.starts_with("Оба типа") {
        Some("both")
    } else if title.starts_with("Только проекты и заказы") {
        Some("projects")
    } else if title.starts_with("Только вакансии") {
        Some("vacancies")
    } else {
        None
    }
}

fn parse_markdown_link(cell: &str) -> Option<(String, String)> {
    let rest = cell.trim().strip_prefix('[')?;
    let (title, after_bracket) = rest.split_once("](")?;
    let url = after_bracket.strip_suffix(')')?;
    if title.trim().is_empty() || url.trim().is_empty() {
        return None;
    }
    Some((title.trim().to_owned(), url.trim().to_owned()))
}

pub fn parse_issue7_markdown(markdown: &str) -> Result<Vec<Issue7Row>, Error> {
    let mut in_registry = false;
    let mut current_section: Option<&'static str> = None;
    let mut rows = Vec::new();

    for (index, raw_line) in markdown.lines().enumerate() {
        let line = raw_line.trim_end();
        if line == "## Реестр" {
            in_registry = true;
            current_section = None;
            continue;
        }
        if !in_registry {
            continue;
        }
        if line.starts_with("## ") {
            break;
        }
        if line.starts_with("### ") {
            current_section = section_key(line);
            continue;
        }
        let Some(section) = current_section else {
            continue;
        };
        if !line.starts_with("| [") || line.starts_with("| Канал") {
            continue;
        }
        let Some(without_prefix) = line.strip_prefix('|') else {
            return Err(Error::Configuration);
        };
        let Some(first_cell) = without_prefix.split('|').next() else {
            return Err(Error::Configuration);
        };
        let Some((title, address)) = parse_markdown_link(first_cell) else {
            return Err(Error::Configuration);
        };
        rows.push(Issue7Row {
            address,
            title,
            section: section.to_owned(),
            line: index + 1,
        });
    }

    if rows.is_empty() {
        return Err(Error::Configuration);
    }
    Ok(rows)
}

pub fn build_issue7_input(
    version: &str,
    source_doc: Option<&str>,
    rows: &[Issue7Row],
) -> Result<RegistryInputFile, Error> {
    if version.trim().is_empty() || rows.is_empty() {
        return Err(Error::Configuration);
    }
    Ok(RegistryInputFile {
        schema_version: REGISTRY_INPUT_SCHEMA_VERSION,
        source_doc: source_doc.map(str::to_owned),
        version: version.to_owned(),
        entries: rows
            .iter()
            .map(|row| RegistryInputRecord {
                address: row.address.clone(),
                expected_channel_id: None,
                title: Some(row.title.clone()),
                section: Some(row.section.clone()),
                source_line: Some(row.line),
                note: None,
            })
            .collect(),
    })
}

pub fn read_registry_input(path: &Path) -> Result<RegistryInputFile, Error> {
    let content = fs::read_to_string(path).map_err(|_| Error::Storage)?;
    let parsed: RegistryInputFile =
        serde_json::from_str(&content).map_err(|_| Error::Configuration)?;
    let _ = parsed.to_entries()?;
    Ok(parsed)
}

pub fn write_registry_input(path: &Path, file: &RegistryInputFile) -> Result<(), Error> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent).map_err(|_| Error::Storage)?;
    }
    let json = serde_json::to_string_pretty(file).map_err(|_| Error::Storage)?;
    fs::write(path, format!("{json}\n")).map_err(|_| Error::Storage)
}

#[derive(Serialize)]
struct SourceManifestDto<'a> {
    schema_version: u32,
    version: &'a str,
    entries: Vec<SourceManifestEntryDto<'a>>,
}

#[derive(Serialize)]
struct SourceManifestEntryDto<'a> {
    platform: &'a str,
    address: &'a str,
    source: Option<&'a str>,
}

pub fn format_source_manifest(manifest: &SourceManifest) -> Result<String, Error> {
    let dto = SourceManifestDto {
        schema_version: SOURCE_MANIFEST_SCHEMA_VERSION,
        version: &manifest.version,
        entries: manifest
            .entries
            .iter()
            .map(|entry| SourceManifestEntryDto {
                platform: entry.platform,
                address: &entry.address,
                source: entry.source.as_deref(),
            })
            .collect(),
    };
    serde_json::to_string_pretty(&dto).map_err(|_| Error::Storage)
}

#[derive(Serialize)]
struct ReportDto<'a> {
    schema_version: u32,
    version: &'a str,
    summary: ReportSummaryDto,
    entries: Vec<ReportEntryDto<'a>>,
    channels: Vec<ReportChannelDto<'a>>,
    unresolved: Vec<ReportUnresolvedDto<'a>>,
}

#[derive(Serialize)]
struct ReportSummaryDto {
    total_inputs: usize,
    resolved_inputs: usize,
    unique_channels: usize,
    alias_inputs: usize,
    unresolved_inputs: usize,
}

#[derive(Serialize)]
struct ReportEntryDto<'a> {
    original_address: &'a str,
    status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    channel_id: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    bound_channel_id: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    resolved_via: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    current_username: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    renamed_from_input: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
}

#[derive(Serialize)]
struct ReportChannelDto<'a> {
    channel_id: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    current_username: Option<&'a str>,
    original_addresses: &'a [String],
}

#[derive(Serialize)]
struct ReportUnresolvedDto<'a> {
    original_address: &'a str,
    reason: String,
}

pub(crate) fn reason_code(reason: UnresolvedReason) -> String {
    match reason {
        UnresolvedReason::InvalidAddress => "invalid_address".into(),
        UnresolvedReason::MessageLink => "message_link".into(),
        UnresolvedReason::InviteNotAllowed => "invite_not_allowed".into(),
        UnresolvedReason::NotFound => "not_found".into(),
        UnresolvedReason::NotBroadcastChannel => "not_broadcast_channel".into(),
        UnresolvedReason::AccessDenied => "access_denied".into(),
        UnresolvedReason::AccessHashUnavailable => "access_hash_unavailable".into(),
        UnresolvedReason::OwnershipChanged { expected, actual } => {
            format!("ownership_changed:expected={expected},actual={actual}")
        }
        UnresolvedReason::ConflictingExpectedIds { first, second } => {
            format!("conflicting_expected_ids:first={first},second={second}")
        }
    }
}

pub fn format_resolution_report(registry: &ResolvedRegistry) -> Result<String, Error> {
    let dto = ReportDto {
        schema_version: RESOLUTION_REPORT_SCHEMA_VERSION,
        version: &registry.version,
        summary: ReportSummaryDto {
            total_inputs: registry.summary.total_inputs,
            resolved_inputs: registry.summary.resolved_inputs,
            unique_channels: registry.summary.unique_channels,
            alias_inputs: registry.summary.alias_inputs,
            unresolved_inputs: registry.summary.unresolved_inputs,
        },
        entries: registry
            .entries
            .iter()
            .map(|entry| match &entry.outcome {
                EntryOutcome::Resolved {
                    channel_id,
                    resolved_via,
                    current_username,
                    renamed_from_input,
                } => ReportEntryDto {
                    original_address: &entry.original_address,
                    status: "resolved",
                    channel_id: Some(channel_id.as_i64()),
                    bound_channel_id: None,
                    resolved_via: Some(match resolved_via {
                        ResolvedVia::Username => "username",
                        ResolvedVia::StableId => "stable_id",
                    }),
                    current_username: current_username.as_ref().map(|u| u.as_str()),
                    renamed_from_input: Some(*renamed_from_input),
                    reason: None,
                },
                EntryOutcome::Unresolved { reason } => ReportEntryDto {
                    original_address: &entry.original_address,
                    status: "unresolved",
                    channel_id: None,
                    bound_channel_id: entry.bound_channel_id.map(ChannelId::as_i64),
                    resolved_via: None,
                    current_username: None,
                    renamed_from_input: None,
                    reason: Some(reason_code(*reason)),
                },
            })
            .collect(),
        channels: registry
            .channels
            .iter()
            .map(|ch| ReportChannelDto {
                channel_id: ch.channel_id.as_i64(),
                current_username: ch.current_username.as_ref().map(|u| u.as_str()),
                original_addresses: &ch.original_addresses,
            })
            .collect(),
        unresolved: registry
            .unresolved
            .iter()
            .map(|item| ReportUnresolvedDto {
                original_address: &item.original_address,
                reason: reason_code(item.reason),
            })
            .collect(),
    };
    serde_json::to_string_pretty(&dto).map_err(|_| Error::Storage)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use telegram_domain::registry::{
        AddressTarget, ChannelGroup, ResolutionSummary, ResolvedEntry, SourceManifestEntry,
        UnresolvedEntry, Username, parse_address,
    };

    fn repo_root() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("..")
            .join("..")
            .join("..")
    }

    #[test]
    fn parses_synthetic_registry_with_exact_324_rows_and_no_post_ids() {
        let md_path = repo_root().join("services/telegram/registry/synthetic-bulk.md");
        let markdown = match fs::read_to_string(&md_path) {
            Ok(s) => s,
            Err(e) => panic!("cannot read {}: {e}", md_path.display()),
        };
        let rows = match parse_issue7_markdown(&markdown) {
            Ok(r) => r,
            Err(e) => panic!("parse error: {e:?}"),
        };
        assert_eq!(rows.len(), 324);
        assert_eq!(rows.iter().filter(|r| r.section == "both").count(), 50);
        assert_eq!(rows.iter().filter(|r| r.section == "projects").count(), 47);
        assert_eq!(
            rows.iter().filter(|r| r.section == "vacancies").count(),
            227
        );
        for row in &rows {
            assert!(
                matches!(parse_address(&row.address), Ok(AddressTarget::Username(_))),
                "unexpected address format: {}",
                row.address
            );
        }
        let file = match build_issue7_input(
            "tg-synthetic-bulk-v1",
            Some("services/telegram/registry/synthetic-bulk.md"),
            &rows,
        ) {
            Ok(f) => f,
            Err(e) => panic!("build input error: {e:?}"),
        };
        assert_eq!(file.entries.len(), 324);
        assert!(file.entries.iter().all(|e| e.expected_channel_id.is_none()));
    }

    #[test]
    fn formats_strict_source_manifest_with_null_source_and_no_extra_fields() {
        let manifest = SourceManifest {
            version: "tg-synth-A".into(),
            entries: vec![
                SourceManifestEntry {
                    platform: "telegram",
                    address: "@MixedCase".into(),
                    source: Some("1001".into()),
                },
                SourceManifestEntry {
                    platform: "telegram",
                    address: "@Unresolved".into(),
                    source: None,
                },
            ],
        };
        let json = match format_source_manifest(&manifest) {
            Ok(s) => s,
            Err(e) => panic!("format error: {e:?}"),
        };
        let value: serde_json::Value = match serde_json::from_str(&json) {
            Ok(v) => v,
            Err(e) => panic!("invalid json: {e}"),
        };
        assert_eq!(value["schema_version"], 1);
        assert_eq!(value["version"], "tg-synth-A");
        assert_eq!(value["entries"][0]["platform"], "telegram");
        assert_eq!(value["entries"][0]["address"], "@MixedCase");
        assert_eq!(value["entries"][0]["source"], "1001");
        assert_eq!(value["entries"][1]["address"], "@Unresolved");
        assert!(value["entries"][1]["source"].is_null());
        let Some(obj) = value.as_object() else {
            panic!("expected object");
        };
        assert_eq!(obj.len(), 3);
        let Some(entry_obj) = value["entries"][0].as_object() else {
            panic!("expected entry object");
        };
        assert_eq!(entry_obj.len(), 3);
    }

    #[test]
    fn formats_resolution_report_without_secrets() {
        let Some(cid) = ChannelId::new(1001) else {
            panic!("bad cid");
        };
        let Some(cid_1004) = ChannelId::new(1004) else {
            panic!("bad cid");
        };
        let Some(cid_1005) = ChannelId::new(1005) else {
            panic!("bad cid");
        };
        let registry = ResolvedRegistry {
            version: "v1".into(),
            entries: vec![
                ResolvedEntry {
                    original_address: "@Alpha".into(),
                    target: Username::parse("Alpha").map(AddressTarget::Username),
                    bound_channel_id: Some(cid),
                    outcome: EntryOutcome::Resolved {
                        channel_id: cid,
                        resolved_via: ResolvedVia::Username,
                        current_username: Username::parse("Alpha"),
                        renamed_from_input: false,
                    },
                },
                ResolvedEntry {
                    original_address: "@LostAccess".into(),
                    target: Username::parse("LostAccess").map(AddressTarget::Username),
                    bound_channel_id: Some(cid_1004),
                    outcome: EntryOutcome::Unresolved {
                        reason: UnresolvedReason::AccessDenied,
                    },
                },
                ResolvedEntry {
                    original_address: "@Clash".into(),
                    target: Username::parse("Clash").map(AddressTarget::Username),
                    bound_channel_id: Some(cid_1004),
                    outcome: EntryOutcome::Unresolved {
                        reason: UnresolvedReason::ConflictingExpectedIds {
                            first: cid_1004,
                            second: cid_1005,
                        },
                    },
                },
            ],
            channels: vec![ChannelGroup {
                channel_id: cid,
                current_username: Username::parse("Alpha"),
                original_addresses: vec!["@Alpha".into()],
            }],
            unresolved: vec![
                UnresolvedEntry {
                    original_address: "@LostAccess".into(),
                    reason: UnresolvedReason::AccessDenied,
                },
                UnresolvedEntry {
                    original_address: "@Clash".into(),
                    reason: UnresolvedReason::ConflictingExpectedIds {
                        first: cid_1004,
                        second: cid_1005,
                    },
                },
            ],
            summary: ResolutionSummary {
                total_inputs: 3,
                resolved_inputs: 1,
                unique_channels: 1,
                alias_inputs: 0,
                unresolved_inputs: 2,
            },
        };
        let report = match format_resolution_report(&registry) {
            Ok(s) => s,
            Err(e) => panic!("format error: {e:?}"),
        };
        assert!(!report.contains("access_hash"));
        assert!(!report.contains("session"));
        let value: serde_json::Value = match serde_json::from_str(&report) {
            Ok(v) => v,
            Err(e) => panic!("invalid json: {e}"),
        };
        assert_eq!(value["schema_version"], 1);
        assert!(value["entries"][0].get("bound_channel_id").is_none());
        assert_eq!(value["entries"][1]["bound_channel_id"], 1004);
        assert_eq!(value["entries"][1]["reason"], "access_denied");
        assert_eq!(value["entries"][2]["bound_channel_id"], 1004);
        assert_eq!(
            value["entries"][2]["reason"],
            "conflicting_expected_ids:first=1004,second=1005"
        );
        assert_eq!(value["channels"][0]["channel_id"], 1001);
        assert_eq!(value["unresolved"][0]["reason"], "access_denied");
        assert_eq!(
            value["unresolved"][1]["reason"],
            "conflicting_expected_ids:first=1004,second=1005"
        );
    }

    #[test]
    fn committed_registry_files_stay_in_sync_and_valid() {
        let root = repo_root();
        let md_path = root.join("services/telegram/registry/synthetic-bulk.md");
        let markdown = match fs::read_to_string(&md_path) {
            Ok(s) => s,
            Err(e) => panic!("cannot read {}: {e}", md_path.display()),
        };
        let rows = match parse_issue7_markdown(&markdown) {
            Ok(r) => r,
            Err(e) => panic!("parse error: {e:?}"),
        };
        let expected = match build_issue7_input(
            "tg-synthetic-bulk-v1",
            Some("services/telegram/registry/synthetic-bulk.md"),
            &rows,
        ) {
            Ok(f) => f,
            Err(e) => panic!("build input error: {e:?}"),
        };
        let actual_path = root.join("services/telegram/registry/synthetic-bulk.json");
        let actual = match read_registry_input(&actual_path) {
            Ok(f) => f,
            Err(e) => panic!("cannot read {}: {e:?}", actual_path.display()),
        };
        assert_eq!(actual, expected);

        let sample_path = root.join("services/telegram/registry/synthetic-sample.json");
        let sample = match read_registry_input(&sample_path) {
            Ok(f) => f,
            Err(e) => panic!("cannot read {}: {e:?}", sample_path.display()),
        };
        assert_eq!(sample.entries.len(), 10);
        let entries = match sample.to_entries() {
            Ok(e) => e,
            Err(e) => panic!("invalid sample entries: {e:?}"),
        };
        assert_eq!(entries.len(), 10);
    }
}
