//! Обработчики Core NATS Request/Reply для Source Service v1.
use async_nats::{Client, Subscriber};
use contracts::{
    common::v1::{Error as PbError, ErrorCode, RegistryVersion as PbRegistryVersion},
    sources::v1::{
        GetRegistryRequest, GetRegistryResponse, GetRegistryVersionRequest,
        GetRegistryVersionResponse, RegistryEntry,
    },
};
use futures_util::StreamExt;
use prost::Message;
use sources_application::{Error as RegistryError, Registry, Repository};
use sources_domain::{Entry, Platform, Version};
use std::{collections::BTreeMap, sync::Arc};
use tokio::sync::watch;

pub const GET_REGISTRY_VERSION_SUBJECT: &str = "rpc.sources.v1.get_registry_version";
pub const GET_REGISTRY_SUBJECT: &str = "rpc.sources.v1.get_registry";
pub const DEFAULT_RPC_PLATFORM: &str = "telegram";

/// Лимит `max_payload` по умолчанию в NATS 2.15.4 (1 МиБ).
pub const NATS_DEFAULT_MAX_PAYLOAD_BYTES: usize = 1024 * 1024;
/// Запас под служебные заголовки ответа (`HPUB` / `Nats-Msg-Id`).
pub const NATS_REPLY_HEADER_RESERVE_BYTES: usize = 4 * 1024;
/// Максимальный размер сериализованного Protobuf-ответа `GetRegistry*Response` на одну площадку.
pub const MAX_REGISTRY_RESPONSE_BYTES: usize =
    NATS_DEFAULT_MAX_PAYLOAD_BYTES - NATS_REPLY_HEADER_RESERVE_BYTES;

const RESPONSE_TOO_LARGE_MESSAGE: &str = "размер ответа реестра превышает предел NATS";

/// Собирает совместимый ответ `GetRegistryResponse` с обоими повторяющимися полями:
/// `entries` (`address`, `source_id`) и устаревшим `addresses`.
#[allow(deprecated)]
pub fn build_get_registry_response(version: String, entries: Vec<Entry>) -> GetRegistryResponse {
    let addresses = entries.iter().map(|entry| entry.address.clone()).collect();
    let pb_entries = entries
        .into_iter()
        .map(|entry| RegistryEntry {
            address: entry.address,
            source_id: entry.source.map(|id| id.0),
        })
        .collect();
    GetRegistryResponse {
        registry_version: Some(PbRegistryVersion { value: version }),
        addresses,
        error: None,
        entries: pb_entries,
    }
}

#[allow(deprecated)]
fn empty_get_registry_error(error: PbError) -> GetRegistryResponse {
    GetRegistryResponse {
        registry_version: None,
        addresses: Vec::new(),
        error: Some(error),
        entries: Vec::new(),
    }
}

/// Проверяет до публикации, что ответы `GetRegistryVersion` и `GetRegistry`
/// (с обоими повторяющимися полями `addresses` и `entries`) для каждой площадки
/// помещаются в один NATS reply в пределах `MAX_REGISTRY_RESPONSE_BYTES`.
pub fn validate_rpc_response_bounds(version: &Version, entries: &[Entry]) -> Result<(), usize> {
    let version_response = GetRegistryVersionResponse {
        registry_version: Some(PbRegistryVersion {
            value: version.0.clone(),
        }),
        error: None,
    };
    let version_len = version_response.encoded_len();
    if version_len > MAX_REGISTRY_RESPONSE_BYTES {
        return Err(version_len);
    }

    let mut by_platform: BTreeMap<&str, Vec<Entry>> = BTreeMap::new();
    for entry in entries {
        by_platform
            .entry(entry.platform.0.as_str())
            .or_default()
            .push(entry.clone());
    }
    for platform_entries in by_platform.into_values() {
        let response = build_get_registry_response(version.0.clone(), platform_entries);
        let encoded_len = response.encoded_len();
        if encoded_len > MAX_REGISTRY_RESPONSE_BYTES {
            return Err(encoded_len);
        }
    }
    Ok(())
}

pub async fn subscribe_get_registry_version(
    client: &Client,
) -> Result<Subscriber, messaging::Error> {
    client
        .subscribe(GET_REGISTRY_VERSION_SUBJECT)
        .await
        .map_err(|_| messaging::Error::Transport("subscribe_get_registry_version"))
}

pub async fn subscribe_get_registry(client: &Client) -> Result<Subscriber, messaging::Error> {
    client
        .subscribe(GET_REGISTRY_SUBJECT)
        .await
        .map_err(|_| messaging::Error::Transport("subscribe_get_registry"))
}

fn pb_error(code: ErrorCode, message: &'static str) -> PbError {
    PbError {
        code: code as i32,
        message: message.into(),
    }
}

fn map_registry_error(err: RegistryError) -> PbError {
    match err {
        RegistryError::NotFound => pb_error(ErrorCode::NotFound, "версия реестра не найдена"),
        RegistryError::Invalid => {
            pb_error(ErrorCode::InvalidArgument, "некорректный запрос реестра")
        }
        RegistryError::Storage => pb_error(ErrorCode::Unavailable, "хранилище реестра недоступно"),
        RegistryError::Conflict => pb_error(ErrorCode::Internal, "конфликт версии реестра"),
    }
}

pub async fn handle_get_registry_version<R: Repository>(
    registry: &Registry<R>,
    platform: &Platform,
    payload: &[u8],
) -> GetRegistryVersionResponse {
    let _req: GetRegistryVersionRequest = match messaging::decode(payload) {
        Ok(req) => req,
        Err(_) => {
            return GetRegistryVersionResponse {
                registry_version: None,
                error: Some(pb_error(
                    ErrorCode::InvalidArgument,
                    "некорректный Protobuf GetRegistryVersionRequest",
                )),
            };
        }
    };
    match registry.latest_for_platform(platform).await {
        Ok(version) => {
            let response = GetRegistryVersionResponse {
                registry_version: Some(PbRegistryVersion { value: version.0 }),
                error: None,
            };
            if response.encoded_len() > MAX_REGISTRY_RESPONSE_BYTES {
                return GetRegistryVersionResponse {
                    registry_version: None,
                    error: Some(pb_error(ErrorCode::Internal, RESPONSE_TOO_LARGE_MESSAGE)),
                };
            }
            response
        }
        Err(err) => GetRegistryVersionResponse {
            registry_version: None,
            error: Some(map_registry_error(err)),
        },
    }
}

pub async fn handle_get_registry<R: Repository>(
    registry: &Registry<R>,
    platform: &Platform,
    payload: &[u8],
) -> GetRegistryResponse {
    let req: GetRegistryRequest = match messaging::decode(payload) {
        Ok(req) => req,
        Err(_) => {
            return empty_get_registry_error(pb_error(
                ErrorCode::InvalidArgument,
                "некорректный Protobuf GetRegistryRequest",
            ));
        }
    };
    let Some(version_raw) = req
        .registry_version
        .map(|v| v.value)
        .filter(|v| !v.trim().is_empty())
    else {
        return empty_get_registry_error(pb_error(
            ErrorCode::InvalidArgument,
            "отсутствует registry_version",
        ));
    };
    match registry
        .read_for_platform(&Version(version_raw.clone()), platform)
        .await
    {
        Ok(entries) => {
            let response = build_get_registry_response(version_raw, entries);
            if response.encoded_len() > MAX_REGISTRY_RESPONSE_BYTES {
                return empty_get_registry_error(pb_error(
                    ErrorCode::Internal,
                    RESPONSE_TOO_LARGE_MESSAGE,
                ));
            }
            response
        }
        Err(err) => empty_get_registry_error(map_registry_error(err)),
    }
}

pub async fn serve_get_registry_version<R: Repository>(
    client: Client,
    mut subscriber: Subscriber,
    registry: Arc<Registry<R>>,
    platform: Platform,
    mut shutdown: watch::Receiver<bool>,
) {
    loop {
        if *shutdown.borrow() {
            break;
        }
        let message = tokio::select! {
            _ = shutdown.changed() => break,
            next = subscriber.next() => match next {
                Some(msg) => msg,
                None => break,
            },
        };
        if let Some(reply_to) = message.reply {
            let response =
                handle_get_registry_version(&registry, &platform, &message.payload).await;
            if messaging::reply(&client, reply_to, &response)
                .await
                .is_err()
            {
                tracing::warn!(event = "get_registry_version_reply_failed");
            }
        }
    }
    let _ = subscriber.unsubscribe().await;
}

pub async fn serve_get_registry<R: Repository>(
    client: Client,
    mut subscriber: Subscriber,
    registry: Arc<Registry<R>>,
    platform: Platform,
    mut shutdown: watch::Receiver<bool>,
) {
    loop {
        if *shutdown.borrow() {
            break;
        }
        let message = tokio::select! {
            _ = shutdown.changed() => break,
            next = subscriber.next() => match next {
                Some(msg) => msg,
                None => break,
            },
        };
        if let Some(reply_to) = message.reply {
            let response = handle_get_registry(&registry, &platform, &message.payload).await;
            if messaging::reply(&client, reply_to, &response)
                .await
                .is_err()
            {
                tracing::warn!(event = "get_registry_reply_failed");
            }
        }
    }
    let _ = subscriber.unsubscribe().await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;
    use sources_domain::{Entry, SourceId};
    use std::sync::Mutex;

    type StoredVersions = Vec<(Version, Vec<Entry>)>;

    #[derive(Clone, Default)]
    struct FakeRepo {
        versions: Arc<Mutex<StoredVersions>>,
        fail_storage: bool,
    }

    impl FakeRepo {
        fn failing() -> Self {
            Self {
                versions: Arc::default(),
                fail_storage: true,
            }
        }
    }

    impl Repository for FakeRepo {
        async fn insert(&self, key: &Version, entries: &[Entry]) -> Result<bool, RegistryError> {
            if self.fail_storage {
                return Err(RegistryError::Storage);
            }
            let mut guard = self.versions.lock().map_err(|_| RegistryError::Storage)?;
            if guard.iter().any(|(v, _)| v == key) {
                return Ok(false);
            }
            guard.push((key.clone(), entries.to_vec()));
            Ok(true)
        }

        async fn read(&self, key: &Version) -> Result<Vec<Entry>, RegistryError> {
            if self.fail_storage {
                return Err(RegistryError::Storage);
            }
            let guard = self.versions.lock().map_err(|_| RegistryError::Storage)?;
            guard
                .iter()
                .find(|(v, _)| v == key)
                .map(|(_, e)| e.clone())
                .ok_or(RegistryError::NotFound)
        }

        async fn latest(&self) -> Result<Version, RegistryError> {
            if self.fail_storage {
                return Err(RegistryError::Storage);
            }
            let guard = self.versions.lock().map_err(|_| RegistryError::Storage)?;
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
            if self.fail_storage {
                return Err(RegistryError::Storage);
            }
            let guard = self.versions.lock().map_err(|_| RegistryError::Storage)?;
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
            if self.fail_storage {
                return Err(RegistryError::Storage);
            }
            let guard = self.versions.lock().map_err(|_| RegistryError::Storage)?;
            guard
                .iter()
                .rev()
                .find(|(_, entries)| entries.iter().any(|e| &e.platform == platform))
                .map(|(v, _)| v.clone())
                .ok_or(RegistryError::NotFound)
        }
    }

    fn row(platform: &str, address: &str, source: Option<&str>) -> Entry {
        Entry {
            platform: Platform(platform.into()),
            address: address.into(),
            source: source.map(|s| SourceId(s.into())),
        }
    }

    #[tokio::test]
    async fn get_registry_version_handles_empty_invalid_unavailable_and_platform_boundary() {
        let tg = Platform(DEFAULT_RPC_PLATFORM.into());
        let reg = Registry::new(FakeRepo::default());

        let empty_resp =
            handle_get_registry_version(&reg, &tg, &GetRegistryVersionRequest {}.encode_to_vec())
                .await;
        assert!(empty_resp.registry_version.is_none());
        assert_eq!(
            empty_resp.error.as_ref().map(|e| e.code),
            Some(ErrorCode::NotFound as i32)
        );

        let bad_proto = handle_get_registry_version(&reg, &tg, &[0xff, 0xff]).await;
        assert!(bad_proto.registry_version.is_none());
        assert_eq!(
            bad_proto.error.as_ref().map(|e| e.code),
            Some(ErrorCode::InvalidArgument as i32)
        );

        let unavailable = handle_get_registry_version(
            &Registry::new(FakeRepo::failing()),
            &tg,
            &GetRegistryVersionRequest {}.encode_to_vec(),
        )
        .await;
        assert!(unavailable.registry_version.is_none());
        assert_eq!(
            unavailable.error.as_ref().map(|e| e.code),
            Some(ErrorCode::Unavailable as i32)
        );

        assert!(
            reg.publish(
                &Version("A".into()),
                &[row("telegram", "@Alpha", Some("1"))]
            )
            .await
            .is_ok()
        );
        assert!(
            reg.publish(
                &Version("other-X".into()),
                &[row("other", "https://other.example/1", Some("o1"))]
            )
            .await
            .is_ok()
        );

        let still_a =
            handle_get_registry_version(&reg, &tg, &GetRegistryVersionRequest {}.encode_to_vec())
                .await;
        assert!(still_a.error.is_none());
        assert_eq!(
            still_a.registry_version.as_ref().map(|v| v.value.as_str()),
            Some("A")
        );

        assert!(
            reg.publish(&Version("B".into()), &[row("telegram", "@Beta", Some("2"))])
                .await
                .is_ok()
        );
        let now_b =
            handle_get_registry_version(&reg, &tg, &GetRegistryVersionRequest {}.encode_to_vec())
                .await;
        assert!(now_b.error.is_none());
        assert_eq!(
            now_b.registry_version.as_ref().map(|v| v.value.as_str()),
            Some("B")
        );
    }

    #[tokio::test]
    async fn get_registry_returns_exact_platform_addresses_and_rejects_unknown_or_invalid() {
        let tg = Platform(DEFAULT_RPC_PLATFORM.into());
        let reg = Registry::new(FakeRepo::default());

        let version_a = vec![
            row("other", "https://other.example/job/1", Some("o1")),
            row("telegram", "@Alpha", Some("1")),
            row("telegram", "https://t.me/alpha_alias", Some("1")),
            row("telegram", "@Alpha", Some("1")),
            row("telegram", "@Unresolved", None),
        ];
        let version_b = vec![
            row("telegram", "@Beta", Some("2")),
            row("other", "https://other.example/job/2", Some("o2")),
        ];
        assert!(reg.publish(&Version("A".into()), &version_a).await.is_ok());
        assert!(
            reg.publish(
                &Version("other-only".into()),
                &[row("other", "https://other.example/job/3", Some("o3"))]
            )
            .await
            .is_ok()
        );
        assert!(reg.publish(&Version("B".into()), &version_b).await.is_ok());

        let bad_proto = handle_get_registry(&reg, &tg, &[0xff, 0xff]).await;
        assert_eq!(
            bad_proto.error.as_ref().map(|e| e.code),
            Some(ErrorCode::InvalidArgument as i32)
        );
        assert!(bad_proto.registry_version.is_none());
        #[allow(deprecated)]
        {
            assert!(bad_proto.addresses.is_empty());
        }
        assert!(bad_proto.entries.is_empty());

        for req in [
            GetRegistryRequest {
                registry_version: None,
            },
            GetRegistryRequest {
                registry_version: Some(PbRegistryVersion { value: "  ".into() }),
            },
        ] {
            let resp = handle_get_registry(&reg, &tg, &req.encode_to_vec()).await;
            assert_eq!(
                resp.error.as_ref().map(|e| e.code),
                Some(ErrorCode::InvalidArgument as i32)
            );
            assert!(resp.registry_version.is_none());
            #[allow(deprecated)]
            {
                assert!(resp.addresses.is_empty());
            }
            assert!(resp.entries.is_empty());
        }

        for unknown in ["missing", "other-only"] {
            let req = GetRegistryRequest {
                registry_version: Some(PbRegistryVersion {
                    value: unknown.into(),
                }),
            };
            let resp = handle_get_registry(&reg, &tg, &req.encode_to_vec()).await;
            assert_eq!(
                resp.error.as_ref().map(|e| e.code),
                Some(ErrorCode::NotFound as i32)
            );
            assert!(resp.registry_version.is_none());
            #[allow(deprecated)]
            {
                assert!(resp.addresses.is_empty());
            }
            assert!(resp.entries.is_empty());
        }

        let got_a = handle_get_registry(
            &reg,
            &tg,
            &GetRegistryRequest {
                registry_version: Some(PbRegistryVersion { value: "A".into() }),
            }
            .encode_to_vec(),
        )
        .await;
        assert!(got_a.error.is_none());
        assert_eq!(
            got_a.registry_version.as_ref().map(|v| v.value.as_str()),
            Some("A")
        );
        #[allow(deprecated)]
        {
            assert_eq!(
                got_a.addresses,
                vec![
                    "@Alpha",
                    "https://t.me/alpha_alias",
                    "@Alpha",
                    "@Unresolved"
                ]
            );
        }
        assert_eq!(
            got_a.entries,
            vec![
                RegistryEntry {
                    address: "@Alpha".into(),
                    source_id: Some("1".into()),
                },
                RegistryEntry {
                    address: "https://t.me/alpha_alias".into(),
                    source_id: Some("1".into()),
                },
                RegistryEntry {
                    address: "@Alpha".into(),
                    source_id: Some("1".into()),
                },
                RegistryEntry {
                    address: "@Unresolved".into(),
                    source_id: None,
                },
            ]
        );

        let unavailable = handle_get_registry(
            &Registry::new(FakeRepo::failing()),
            &tg,
            &GetRegistryRequest {
                registry_version: Some(PbRegistryVersion { value: "A".into() }),
            }
            .encode_to_vec(),
        )
        .await;
        assert_eq!(
            unavailable.error.as_ref().map(|e| e.code),
            Some(ErrorCode::Unavailable as i32)
        );
        assert!(unavailable.registry_version.is_none());
        #[allow(deprecated)]
        {
            assert!(unavailable.addresses.is_empty());
        }
        assert!(unavailable.entries.is_empty());
    }

    fn build_single_entry_with_exact_response_len(
        version: &str,
        target_len: usize,
    ) -> (String, String) {
        let len_for = |addr_len: usize, src_len: usize| {
            build_get_registry_response(
                version.into(),
                vec![Entry {
                    platform: Platform("telegram".into()),
                    address: "a".repeat(addr_len),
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
        ("a".repeat(addr_len), "1".repeat(src_len))
    }

    #[tokio::test]
    async fn get_registry_and_version_enforce_response_size_bound_with_typed_error() {
        let tg = Platform(DEFAULT_RPC_PLATFORM.into());
        let reg = Registry::new(FakeRepo::default());

        let (exact_addr, exact_src) =
            build_single_entry_with_exact_response_len("exact", MAX_REGISTRY_RESPONSE_BYTES);
        assert!(
            reg.publish(
                &Version("exact".into()),
                &[row("telegram", &exact_addr, Some(&exact_src))]
            )
            .await
            .is_ok()
        );
        let exact_resp = handle_get_registry(
            &reg,
            &tg,
            &GetRegistryRequest {
                registry_version: Some(PbRegistryVersion {
                    value: "exact".into(),
                }),
            }
            .encode_to_vec(),
        )
        .await;
        assert!(exact_resp.error.is_none());
        assert_eq!(exact_resp.encoded_len(), MAX_REGISTRY_RESPONSE_BYTES);
        assert_eq!(exact_resp.entries.len(), 1);
        assert_eq!(exact_resp.entries[0].address.len(), exact_addr.len());
        #[allow(deprecated)]
        {
            assert_eq!(exact_resp.addresses.len(), 1);
            assert_eq!(exact_resp.addresses[0].len(), exact_addr.len());
        }

        let (over_addr, over_src) =
            build_single_entry_with_exact_response_len("over", MAX_REGISTRY_RESPONSE_BYTES + 1);
        assert!(
            reg.publish(
                &Version("over".into()),
                &[row("telegram", &over_addr, Some(&over_src))]
            )
            .await
            .is_ok()
        );
        let over_resp = handle_get_registry(
            &reg,
            &tg,
            &GetRegistryRequest {
                registry_version: Some(PbRegistryVersion {
                    value: "over".into(),
                }),
            }
            .encode_to_vec(),
        )
        .await;
        assert!(over_resp.registry_version.is_none());
        #[allow(deprecated)]
        {
            assert!(over_resp.addresses.is_empty());
        }
        assert!(over_resp.entries.is_empty());
        let over_err = over_resp.error.as_ref();
        assert_eq!(over_err.map(|e| e.code), Some(ErrorCode::Internal as i32));
        assert!(
            over_err
                .map(|e| !e.message.contains("aaaa"))
                .unwrap_or(false)
        );

        // Запись ~600 КиБ помещалась в одно поле addresses, но с двумя полями exceeds MAX_REGISTRY_RESPONSE_BYTES.
        let legacy_addr = "b".repeat(600_000);
        assert!(
            reg.publish(
                &Version("legacy-over".into()),
                &[row("telegram", &legacy_addr, None)]
            )
            .await
            .is_ok()
        );
        let legacy_over_resp = handle_get_registry(
            &reg,
            &tg,
            &GetRegistryRequest {
                registry_version: Some(PbRegistryVersion {
                    value: "legacy-over".into(),
                }),
            }
            .encode_to_vec(),
        )
        .await;
        assert!(legacy_over_resp.registry_version.is_none());
        #[allow(deprecated)]
        {
            assert!(legacy_over_resp.addresses.is_empty());
        }
        assert!(legacy_over_resp.entries.is_empty());
        assert_eq!(
            legacy_over_resp.error.as_ref().map(|e| e.code),
            Some(ErrorCode::Internal as i32)
        );

        // Проверка декодирования legacy-ответа только с полями 1 и 2 (без поля 4 entries).
        let legacy_bytes: &[u8] = &[
            10, 3, 10, 1, b'A', 18, 6, b'@', b'A', b'l', b'p', b'h', b'a',
        ];
        let legacy_decoded = GetRegistryResponse::decode(legacy_bytes);
        assert!(legacy_decoded.is_ok());
        if let Ok(decoded) = legacy_decoded {
            assert_eq!(
                decoded.registry_version.as_ref().map(|v| v.value.as_str()),
                Some("A")
            );
            #[allow(deprecated)]
            {
                assert_eq!(decoded.addresses, vec!["@Alpha"]);
            }
            assert!(decoded.entries.is_empty());
        }

        let huge_version = "v".repeat(MAX_REGISTRY_RESPONSE_BYTES);
        let huge_reg = Registry::new(FakeRepo::default());
        assert!(
            huge_reg
                .publish(
                    &Version(huge_version.clone()),
                    &[row("telegram", "@Alpha", Some("1"))]
                )
                .await
                .is_ok()
        );
        let huge_ver_resp = handle_get_registry_version(
            &huge_reg,
            &tg,
            &GetRegistryVersionRequest {}.encode_to_vec(),
        )
        .await;
        assert!(huge_ver_resp.registry_version.is_none());
        let huge_err = huge_ver_resp.error.as_ref();
        assert_eq!(huge_err.map(|e| e.code), Some(ErrorCode::Internal as i32));
        assert!(
            huge_err
                .map(|e| !e.message.contains("vvvv"))
                .unwrap_or(false)
        );
    }
}
