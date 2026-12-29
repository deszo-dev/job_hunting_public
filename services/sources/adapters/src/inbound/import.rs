//! Воспроизводимый импорт подготовленного JSON-манифеста в каталог Source Service.
use crate::inbound::rpc::validate_rpc_response_bounds;
use serde::Deserialize;
use sources_application::{Error as RegistryError, Registry, Repository};
use sources_domain::{Entry, Platform, SourceId, Version};
use std::io::Read;

pub const IMPORT_SCHEMA_VERSION: u32 = 1;
/// Предел размера сырого JSON-манифеста (4 МиБ), согласован с лимитом ответа NATS (1 МиБ).
pub const MAX_IMPORT_BYTES: u64 = 4 * 1024 * 1024;

#[derive(Debug, PartialEq, Eq)]
pub struct ImportOutcome {
    pub version: Version,
    pub entry_count: usize,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ImportError {
    Io,
    TooLarge,
    ResponseTooLarge,
    InvalidFormat,
    UnsupportedSchemaVersion(u32),
    Registry(RegistryError),
}

impl std::fmt::Display for ImportError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io => write!(f, "не удалось прочитать файл импорта"),
            Self::TooLarge => write!(f, "размер манифеста импорта превышает допустимый предел"),
            Self::ResponseTooLarge => {
                write!(
                    f,
                    "размер сериализованного ответа реестра превышает предел NATS"
                )
            }
            Self::InvalidFormat => write!(f, "некорректный JSON-манифест импорта"),
            Self::UnsupportedSchemaVersion(version) => {
                write!(f, "неподдерживаемая версия схемы манифеста: {version}")
            }
            Self::Registry(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for ImportError {}

impl From<RegistryError> for ImportError {
    fn from(value: RegistryError) -> Self {
        Self::Registry(value)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    schema_version: u32,
    version: String,
    entries: Vec<ManifestEntry>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ManifestEntry {
    platform: String,
    address: String,
    #[serde(default)]
    source: Option<String>,
}

/// Разбирает JSON без нормализации и дедупликации исходных строк.
pub fn parse_manifest(raw: &str) -> Result<(Version, Vec<Entry>), ImportError> {
    let manifest: Manifest = serde_json::from_str(raw).map_err(|_| ImportError::InvalidFormat)?;
    if manifest.schema_version != IMPORT_SCHEMA_VERSION {
        return Err(ImportError::UnsupportedSchemaVersion(
            manifest.schema_version,
        ));
    }
    let entries = manifest
        .entries
        .into_iter()
        .map(|entry| Entry {
            platform: Platform(entry.platform),
            address: entry.address,
            source: entry.source.map(SourceId),
        })
        .collect();
    Ok((Version(manifest.version), entries))
}

pub async fn import_reader<R: Repository, I: Read>(
    registry: &Registry<R>,
    reader: I,
) -> Result<ImportOutcome, ImportError> {
    let mut buf = Vec::new();
    reader
        .take(MAX_IMPORT_BYTES + 1)
        .read_to_end(&mut buf)
        .map_err(|_| ImportError::Io)?;
    if buf.len() as u64 > MAX_IMPORT_BYTES {
        return Err(ImportError::TooLarge);
    }
    let raw = std::str::from_utf8(&buf).map_err(|_| ImportError::InvalidFormat)?;
    let (version, entries) = parse_manifest(raw)?;
    if !version.valid() || entries.is_empty() || !entries.iter().all(Entry::valid) {
        return Err(ImportError::Registry(RegistryError::Invalid));
    }
    validate_rpc_response_bounds(&version, &entries).map_err(|_| ImportError::ResponseTooLarge)?;
    let entry_count = entries.len();
    registry.publish(&version, &entries).await?;
    Ok(ImportOutcome {
        version,
        entry_count,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    type StoredVersions = Vec<(Version, Vec<Entry>)>;

    #[derive(Clone, Default)]
    struct FakeRepo(Arc<Mutex<StoredVersions>>);

    impl Repository for FakeRepo {
        async fn insert(&self, key: &Version, entries: &[Entry]) -> Result<bool, RegistryError> {
            let mut guard = self.0.lock().map_err(|_| RegistryError::Storage)?;
            if guard.iter().any(|(v, _)| v == key) {
                return Ok(false);
            }
            guard.push((key.clone(), entries.to_vec()));
            Ok(true)
        }

        async fn read(&self, key: &Version) -> Result<Vec<Entry>, RegistryError> {
            let guard = self.0.lock().map_err(|_| RegistryError::Storage)?;
            guard
                .iter()
                .find(|(v, _)| v == key)
                .map(|(_, e)| e.clone())
                .ok_or(RegistryError::NotFound)
        }

        async fn latest(&self) -> Result<Version, RegistryError> {
            let guard = self.0.lock().map_err(|_| RegistryError::Storage)?;
            guard
                .last()
                .map(|(v, _)| v.clone())
                .ok_or(RegistryError::NotFound)
        }

        async fn read_for_platform(
            &self,
            key: &Version,
            platform: &Platform,
        ) -> Result<Vec<Entry>, RegistryError> {
            let guard = self.0.lock().map_err(|_| RegistryError::Storage)?;
            let Some((_, entries)) = guard.iter().find(|(v, _)| v == key) else {
                return Err(RegistryError::NotFound);
            };
            let filtered: Vec<Entry> = entries
                .iter()
                .filter(|e| &e.platform == platform)
                .cloned()
                .collect();
            if filtered.is_empty() {
                return Err(RegistryError::NotFound);
            }
            Ok(filtered)
        }

        async fn latest_for_platform(&self, platform: &Platform) -> Result<Version, RegistryError> {
            let guard = self.0.lock().map_err(|_| RegistryError::Storage)?;
            guard
                .iter()
                .rev()
                .find(|(_, entries)| entries.iter().any(|e| &e.platform == platform))
                .map(|(v, _)| v.clone())
                .ok_or(RegistryError::NotFound)
        }
    }

    #[tokio::test]
    async fn imports_aliases_null_and_omitted_source_and_multiple_platforms() {
        let json = r#"{
            "schema_version": 1,
            "version": "tg-synth-A",
            "entries": [
                { "platform": "telegram", "address": "@Alpha", "source": "1001" },
                { "platform": "telegram", "address": "https://t.me/alpha_alias", "source": "1001" },
                { "platform": "telegram", "address": "@UnresolvedNull", "source": null },
                { "platform": "telegram", "address": "@UnresolvedOmitted" },
                { "platform": "other", "address": "https://other.example/1", "source": "ext-1" }
            ]
        }"#;
        let registry = Registry::new(FakeRepo::default());
        let outcome = import_reader(&registry, json.as_bytes()).await;
        assert_eq!(
            outcome,
            Ok(ImportOutcome {
                version: Version("tg-synth-A".into()),
                entry_count: 5,
            })
        );
        // Повторный импорт с тем же составом идемпотентен.
        assert_eq!(import_reader(&registry, json.as_bytes()).await, outcome);

        let stored = registry.read(&Version("tg-synth-A".into())).await;
        assert_eq!(
            stored,
            Ok(vec![
                Entry {
                    platform: Platform("telegram".into()),
                    address: "@Alpha".into(),
                    source: Some(SourceId("1001".into())),
                },
                Entry {
                    platform: Platform("telegram".into()),
                    address: "https://t.me/alpha_alias".into(),
                    source: Some(SourceId("1001".into())),
                },
                Entry {
                    platform: Platform("telegram".into()),
                    address: "@UnresolvedNull".into(),
                    source: None,
                },
                Entry {
                    platform: Platform("telegram".into()),
                    address: "@UnresolvedOmitted".into(),
                    source: None,
                },
                Entry {
                    platform: Platform("other".into()),
                    address: "https://other.example/1".into(),
                    source: Some(SourceId("ext-1".into())),
                },
            ])
        );
    }

    #[tokio::test]
    async fn rejects_conflict_unknown_fields_bad_schema_empty_entries_and_oversized_input() {
        let registry = Registry::new(FakeRepo::default());
        let base = r#"{"schema_version":1,"version":"v1","entries":[{"platform":"telegram","address":"@A"}]}"#;
        assert!(import_reader(&registry, base.as_bytes()).await.is_ok());

        let conflict = r#"{"schema_version":1,"version":"v1","entries":[{"platform":"telegram","address":"@B"}]}"#;
        assert_eq!(
            import_reader(&registry, conflict.as_bytes()).await,
            Err(ImportError::Registry(RegistryError::Conflict))
        );

        let unknown_field = r#"{"schema_version":1,"version":"v2","extra":true,"entries":[{"platform":"telegram","address":"@A"}]}"#;
        assert_eq!(
            import_reader(&registry, unknown_field.as_bytes()).await,
            Err(ImportError::InvalidFormat)
        );

        let bad_schema = r#"{"schema_version":2,"version":"v2","entries":[{"platform":"telegram","address":"@A"}]}"#;
        assert_eq!(
            import_reader(&registry, bad_schema.as_bytes()).await,
            Err(ImportError::UnsupportedSchemaVersion(2))
        );

        let empty = r#"{"schema_version":1,"version":"v2","entries":[]}"#;
        assert_eq!(
            import_reader(&registry, empty.as_bytes()).await,
            Err(ImportError::Registry(RegistryError::Invalid))
        );

        let oversized = vec![b' '; (MAX_IMPORT_BYTES as usize) + 1];
        assert_eq!(
            import_reader(&registry, oversized.as_slice()).await,
            Err(ImportError::TooLarge)
        );
    }

    fn build_entry_for_response_len(version: &str, target_len: usize) -> (String, String) {
        use crate::inbound::rpc::build_get_registry_response;
        use prost::Message;

        let len_for = |addr_len: usize, src_len: usize| {
            build_get_registry_response(
                version.into(),
                vec![Entry {
                    platform: Platform("telegram".into()),
                    address: "x".repeat(addr_len),
                    source: Some(SourceId("1".repeat(src_len))),
                }],
            )
            .encoded_len()
        };
        let mut lo = 0usize;
        let mut hi = target_len;
        while lo < hi {
            let mid = lo + (hi - lo).div_ceil(2);
            if len_for(mid, 1) <= target_len {
                lo = mid;
            } else {
                hi = mid - 1;
            }
        }
        let addr_len = lo;
        let mut src_len = 1usize;
        while len_for(addr_len, src_len) < target_len {
            src_len += 1;
        }
        assert_eq!(len_for(addr_len, src_len), target_len);
        ("x".repeat(addr_len), "1".repeat(src_len))
    }

    #[tokio::test]
    async fn enforces_per_platform_rpc_response_bound_before_publishing() {
        use crate::inbound::rpc::MAX_REGISTRY_RESPONSE_BYTES;

        let registry = Registry::new(FakeRepo::default());

        let (over_addr, over_src) =
            build_entry_for_response_len("over-1", MAX_REGISTRY_RESPONSE_BYTES + 1);
        let over_json = format!(
            r#"{{"schema_version":1,"version":"over-1","entries":[{{"platform":"telegram","address":"{over_addr}","source":"{over_src}"}}]}}"#
        );
        assert!((over_json.len() as u64) < MAX_IMPORT_BYTES);
        assert_eq!(
            import_reader(&registry, over_json.as_bytes()).await,
            Err(ImportError::ResponseTooLarge)
        );
        assert_eq!(registry.latest().await, Err(RegistryError::NotFound));

        let (exact_addr, exact_src) =
            build_entry_for_response_len("exact-1", MAX_REGISTRY_RESPONSE_BYTES);
        let exact_json = format!(
            r#"{{"schema_version":1,"version":"exact-1","entries":[{{"platform":"telegram","address":"{exact_addr}","source":"{exact_src}"}}]}}"#
        );
        assert_eq!(
            import_reader(&registry, exact_json.as_bytes()).await,
            Ok(ImportOutcome {
                version: Version("exact-1".into()),
                entry_count: 1,
            })
        );
        assert_eq!(registry.latest().await, Ok(Version("exact-1".into())));

        // Две площадки по отдельности в пределах лимита, суммарно больше лимита -> Ok.
        let (half_tg, half_tg_src) =
            build_entry_for_response_len("multi-ok", (MAX_REGISTRY_RESPONSE_BYTES / 2) + 10_000);
        let (half_other, half_other_src) =
            build_entry_for_response_len("multi-ok", (MAX_REGISTRY_RESPONSE_BYTES / 2) + 10_000);
        let multi_ok_json = format!(
            r#"{{"schema_version":1,"version":"multi-ok","entries":[{{"platform":"telegram","address":"{half_tg}","source":"{half_tg_src}"}},{{"platform":"other","address":"{half_other}","source":"{half_other_src}"}}]}}"#
        );
        assert_eq!(
            import_reader(&registry, multi_ok_json.as_bytes()).await,
            Ok(ImportOutcome {
                version: Version("multi-ok".into()),
                entry_count: 2,
            })
        );

        // Одна площадка (other) превышает лимит, telegram мал -> отклонить до публикации.
        let (other_over, other_over_src) =
            build_entry_for_response_len("multi-over", MAX_REGISTRY_RESPONSE_BYTES + 1);
        let multi_over_json = format!(
            r#"{{"schema_version":1,"version":"multi-over","entries":[{{"platform":"telegram","address":"@Small"}},{{"platform":"other","address":"{other_over}","source":"{other_over_src}"}}]}}"#
        );
        assert_eq!(
            import_reader(&registry, multi_over_json.as_bytes()).await,
            Err(ImportError::ResponseTooLarge)
        );
        assert_eq!(registry.latest().await, Ok(Version("multi-ok".into())));

        // Ключ версии превышает предел ответа GetRegistryVersion.
        let long_ver = "v".repeat(MAX_REGISTRY_RESPONSE_BYTES);
        let long_ver_json = format!(
            r#"{{"schema_version":1,"version":"{long_ver}","entries":[{{"platform":"telegram","address":"@Small"}}]}}"#
        );
        assert_eq!(
            import_reader(&registry, long_ver_json.as_bytes()).await,
            Err(ImportError::ResponseTooLarge)
        );
        assert_eq!(registry.latest().await, Ok(Version("multi-ok".into())));

        // Запись ~600 КиБ с source = None помещалась в одно поле addresses, но с обоими полями превышает лимит.
        let legacy_big = "y".repeat(600_000);
        let legacy_big_json = format!(
            r#"{{"schema_version":1,"version":"legacy-big","entries":[{{"platform":"telegram","address":"{legacy_big}","source":null}}]}}"#
        );
        assert_eq!(
            import_reader(&registry, legacy_big_json.as_bytes()).await,
            Err(ImportError::ResponseTooLarge)
        );
        assert_eq!(registry.latest().await, Ok(Version("multi-ok".into())));
    }
}
