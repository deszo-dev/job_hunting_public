use crate::Error;
use std::collections::BTreeMap;
use telegram_domain::registry::{
    AddressTarget, ChannelGroup, ChannelId, EntryOutcome, RegistryInputEntry, ResolutionSummary,
    ResolvedChannel, ResolvedEntry, ResolvedRegistry, ResolvedVia, SourceManifest,
    SourceManifestEntry, UnresolvedEntry, UnresolvedReason, Username, parse_address,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LookupResult {
    Channel(ResolvedChannel),
    NotFound,
    NotBroadcastChannel,
    AccessDenied,
    AccessHashUnavailable,
}

#[allow(async_fn_in_trait)]
pub trait ChannelResolver {
    async fn resolve_username(&self, username: &Username) -> Result<LookupResult, Error>;
    async fn resolve_channel_id(&self, channel_id: ChannelId) -> Result<LookupResult, Error>;
}

fn lookup_reason(result: LookupResult) -> UnresolvedReason {
    match result {
        LookupResult::NotFound => UnresolvedReason::NotFound,
        LookupResult::NotBroadcastChannel => UnresolvedReason::NotBroadcastChannel,
        LookupResult::AccessDenied => UnresolvedReason::AccessDenied,
        LookupResult::AccessHashUnavailable => UnresolvedReason::AccessHashUnavailable,
        LookupResult::Channel(_) => UnresolvedReason::InvalidAddress,
    }
}

async fn cached_username(
    resolver: &impl ChannelResolver,
    cache: &mut BTreeMap<String, LookupResult>,
    username: &Username,
) -> Result<LookupResult, Error> {
    if let Some(found) = cache.get(username.as_str()) {
        return Ok(found.clone());
    }
    let result = resolver.resolve_username(username).await?;
    cache.insert(username.as_str().to_owned(), result.clone());
    Ok(result)
}

async fn cached_channel_id(
    resolver: &impl ChannelResolver,
    cache: &mut BTreeMap<ChannelId, LookupResult>,
    channel_id: ChannelId,
) -> Result<LookupResult, Error> {
    if let Some(found) = cache.get(&channel_id) {
        return Ok(found.clone());
    }
    let result = resolver.resolve_channel_id(channel_id).await?;
    cache.insert(channel_id, result.clone());
    Ok(result)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum KnownBinding {
    Single(ChannelId),
    Conflict { first: ChannelId, second: ChannelId },
}

fn precompute_known_bindings(
    inputs: &[RegistryInputEntry],
) -> BTreeMap<AddressTarget, KnownBinding> {
    let mut bindings = BTreeMap::new();
    for input in inputs {
        let Ok(target) = parse_address(&input.original_address) else {
            continue;
        };
        let Some(expected_id) = input.expected_channel_id else {
            continue;
        };
        bindings
            .entry(target)
            .and_modify(|existing| match *existing {
                KnownBinding::Single(prev) if prev != expected_id => {
                    *existing = KnownBinding::Conflict {
                        first: prev,
                        second: expected_id,
                    };
                }
                KnownBinding::Single(_) | KnownBinding::Conflict { .. } => {}
            })
            .or_insert(KnownBinding::Single(expected_id));
    }
    bindings
}

pub async fn resolve_registry(
    resolver: &impl ChannelResolver,
    version: &str,
    inputs: &[RegistryInputEntry],
) -> Result<ResolvedRegistry, Error> {
    if version.trim().is_empty() || inputs.is_empty() {
        return Err(Error::Configuration);
    }

    let known_bindings = precompute_known_bindings(inputs);
    let mut username_cache: BTreeMap<String, LookupResult> = BTreeMap::new();
    let mut id_cache: BTreeMap<ChannelId, LookupResult> = BTreeMap::new();
    let mut entries = Vec::with_capacity(inputs.len());
    let mut channels: Vec<ChannelGroup> = Vec::new();
    let mut group_index: BTreeMap<ChannelId, usize> = BTreeMap::new();
    let mut unresolved = Vec::new();
    let mut resolved_inputs = 0usize;

    for input in inputs {
        let parsed = parse_address(&input.original_address);
        let target = parsed.as_ref().ok().cloned();

        let (bound_channel_id, outcome) = match parsed {
            Err(reason) => (None, EntryOutcome::Unresolved { reason }),
            Ok(ref t) => match known_bindings.get(t).copied() {
                Some(KnownBinding::Conflict { first, second }) => (
                    input.expected_channel_id,
                    EntryOutcome::Unresolved {
                        reason: UnresolvedReason::ConflictingExpectedIds { first, second },
                    },
                ),
                binding => {
                    let effective_expected = match binding {
                        Some(KnownBinding::Single(id)) => Some(id),
                        _ => None,
                    };
                    match t {
                        AddressTarget::ChannelId(explicit_id) => {
                            let explicit_id = *explicit_id;
                            if let Some(expected_id) = effective_expected
                                && explicit_id != expected_id
                            {
                                (
                                    Some(expected_id),
                                    EntryOutcome::Unresolved {
                                        reason: UnresolvedReason::OwnershipChanged {
                                            expected: expected_id,
                                            actual: explicit_id,
                                        },
                                    },
                                )
                            } else {
                                match cached_channel_id(resolver, &mut id_cache, explicit_id)
                                    .await?
                                {
                                    LookupResult::Channel(channel) => {
                                        if channel.channel_id != explicit_id {
                                            (
                                                effective_expected,
                                                EntryOutcome::Unresolved {
                                                    reason: UnresolvedReason::OwnershipChanged {
                                                        expected: explicit_id,
                                                        actual: channel.channel_id,
                                                    },
                                                },
                                            )
                                        } else {
                                            (
                                                Some(channel.channel_id),
                                                EntryOutcome::Resolved {
                                                    channel_id: channel.channel_id,
                                                    resolved_via: ResolvedVia::StableId,
                                                    current_username: channel.canonical_username,
                                                    renamed_from_input: false,
                                                },
                                            )
                                        }
                                    }
                                    other => (
                                        effective_expected,
                                        EntryOutcome::Unresolved {
                                            reason: lookup_reason(other),
                                        },
                                    ),
                                }
                            }
                        }
                        AddressTarget::Username(username) => {
                            if let Some(expected_id) = effective_expected {
                                match cached_username(resolver, &mut username_cache, username)
                                    .await?
                                {
                                    LookupResult::Channel(channel) => {
                                        if channel.channel_id != expected_id {
                                            (
                                                Some(expected_id),
                                                EntryOutcome::Unresolved {
                                                    reason: UnresolvedReason::OwnershipChanged {
                                                        expected: expected_id,
                                                        actual: channel.channel_id,
                                                    },
                                                },
                                            )
                                        } else {
                                            (
                                                Some(expected_id),
                                                EntryOutcome::Resolved {
                                                    channel_id: channel.channel_id,
                                                    resolved_via: ResolvedVia::Username,
                                                    current_username: channel.canonical_username,
                                                    renamed_from_input: false,
                                                },
                                            )
                                        }
                                    }
                                    LookupResult::NotFound => {
                                        match cached_channel_id(
                                            resolver,
                                            &mut id_cache,
                                            expected_id,
                                        )
                                        .await?
                                        {
                                            LookupResult::Channel(channel) => {
                                                if channel.channel_id != expected_id {
                                                    (
                                                        Some(expected_id),
                                                        EntryOutcome::Unresolved {
                                                            reason:
                                                                UnresolvedReason::OwnershipChanged {
                                                                    expected: expected_id,
                                                                    actual: channel.channel_id,
                                                                },
                                                        },
                                                    )
                                                } else {
                                                    let renamed_from_input =
                                                        !channel.matches_username(username);
                                                    (
                                                        Some(expected_id),
                                                        EntryOutcome::Resolved {
                                                            channel_id: channel.channel_id,
                                                            resolved_via: ResolvedVia::StableId,
                                                            current_username: channel
                                                                .canonical_username,
                                                            renamed_from_input,
                                                        },
                                                    )
                                                }
                                            }
                                            other => (
                                                Some(expected_id),
                                                EntryOutcome::Unresolved {
                                                    reason: lookup_reason(other),
                                                },
                                            ),
                                        }
                                    }
                                    other => (
                                        Some(expected_id),
                                        EntryOutcome::Unresolved {
                                            reason: lookup_reason(other),
                                        },
                                    ),
                                }
                            } else {
                                match cached_username(resolver, &mut username_cache, username)
                                    .await?
                                {
                                    LookupResult::Channel(channel) => (
                                        Some(channel.channel_id),
                                        EntryOutcome::Resolved {
                                            channel_id: channel.channel_id,
                                            resolved_via: ResolvedVia::Username,
                                            current_username: channel.canonical_username,
                                            renamed_from_input: false,
                                        },
                                    ),
                                    other => (
                                        None,
                                        EntryOutcome::Unresolved {
                                            reason: lookup_reason(other),
                                        },
                                    ),
                                }
                            }
                        }
                    }
                }
            },
        };

        match &outcome {
            EntryOutcome::Resolved {
                channel_id,
                current_username,
                ..
            } => {
                resolved_inputs += 1;
                if let Some(&idx) = group_index.get(channel_id) {
                    channels[idx]
                        .original_addresses
                        .push(input.original_address.clone());
                    if channels[idx].current_username.is_none() {
                        channels[idx].current_username = current_username.clone();
                    }
                } else {
                    let idx = channels.len();
                    group_index.insert(*channel_id, idx);
                    channels.push(ChannelGroup {
                        channel_id: *channel_id,
                        current_username: current_username.clone(),
                        original_addresses: vec![input.original_address.clone()],
                    });
                }
            }
            EntryOutcome::Unresolved { reason } => {
                unresolved.push(UnresolvedEntry {
                    original_address: input.original_address.clone(),
                    reason: *reason,
                });
            }
        }

        entries.push(ResolvedEntry {
            original_address: input.original_address.clone(),
            target,
            bound_channel_id,
            outcome,
        });
    }

    let unique_channels = channels.len();
    let unresolved_inputs = unresolved.len();
    let summary = ResolutionSummary {
        total_inputs: inputs.len(),
        resolved_inputs,
        unique_channels,
        alias_inputs: resolved_inputs.saturating_sub(unique_channels),
        unresolved_inputs,
    };

    Ok(ResolvedRegistry {
        version: version.to_owned(),
        entries,
        channels,
        unresolved,
        summary,
    })
}

pub fn export_unresolved_manifest(
    version: &str,
    inputs: &[RegistryInputEntry],
) -> Result<SourceManifest, Error> {
    if version.trim().is_empty() || inputs.is_empty() {
        return Err(Error::Configuration);
    }
    let known_bindings = precompute_known_bindings(inputs);
    Ok(SourceManifest {
        version: version.to_owned(),
        entries: inputs
            .iter()
            .map(|input| {
                let source = match parse_address(&input.original_address) {
                    Err(_) => None,
                    Ok(target) => match known_bindings.get(&target).copied() {
                        Some(KnownBinding::Single(id)) => Some(id.as_source_id()),
                        Some(KnownBinding::Conflict { .. }) => {
                            input.expected_channel_id.map(ChannelId::as_source_id)
                        }
                        None => None,
                    },
                };
                SourceManifestEntry {
                    platform: "telegram",
                    address: input.original_address.clone(),
                    source,
                }
            })
            .collect(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{cell::RefCell, collections::BTreeMap};
    use telegram_domain::registry::{
        EntryOutcome, ResolvedVia, SourceManifestEntry, UnresolvedReason,
    };

    #[derive(Default)]
    struct FakeResolver {
        by_username: BTreeMap<String, Result<LookupResult, Error>>,
        by_id: BTreeMap<ChannelId, Result<LookupResult, Error>>,
        username_calls: RefCell<Vec<String>>,
        id_calls: RefCell<Vec<ChannelId>>,
    }

    impl ChannelResolver for FakeResolver {
        async fn resolve_username(&self, username: &Username) -> Result<LookupResult, Error> {
            self.username_calls
                .borrow_mut()
                .push(username.as_str().to_owned());
            self.by_username
                .get(username.as_str())
                .cloned()
                .unwrap_or(Ok(LookupResult::NotFound))
        }

        async fn resolve_channel_id(&self, channel_id: ChannelId) -> Result<LookupResult, Error> {
            self.id_calls.borrow_mut().push(channel_id);
            self.by_id
                .get(&channel_id)
                .cloned()
                .unwrap_or(Ok(LookupResult::AccessHashUnavailable))
        }
    }

    fn cid(raw: i64) -> ChannelId {
        match ChannelId::new(raw) {
            Some(id) => id,
            None => panic!("invalid test channel id {raw}"),
        }
    }

    fn uname(raw: &str) -> Username {
        match Username::parse(raw) {
            Some(u) => u,
            None => panic!("invalid test username {raw}"),
        }
    }

    fn ch(id: i64, main_name: Option<&str>, aliases: &[&str]) -> ResolvedChannel {
        ResolvedChannel {
            channel_id: cid(id),
            title: Some(format!("Channel {id}")),
            canonical_username: main_name.map(uname),
            active_usernames: aliases.iter().copied().map(uname).collect(),
        }
    }

    fn block_on<F: std::future::Future>(future: F) -> F::Output {
        use std::{
            pin::pin,
            task::{Context, Poll, Waker},
        };
        let waker = Waker::noop();
        let mut ctx = Context::from_waker(waker);
        let mut future = pin!(future);
        match future.as_mut().poll(&mut ctx) {
            Poll::Ready(value) => value,
            Poll::Pending => panic!("fake resolver future must complete immediately"),
        }
    }

    #[test]
    fn groups_aliases_by_stable_channel_id_and_preserves_original_addresses() {
        let mut resolver = FakeResolver::default();
        let alpha = ch(1001, Some("Alpha"), &["alpha_alias"]);
        resolver
            .by_username
            .insert("alpha".into(), Ok(LookupResult::Channel(alpha.clone())));
        resolver.by_username.insert(
            "alpha_alias".into(),
            Ok(LookupResult::Channel(alpha.clone())),
        );
        resolver
            .by_id
            .insert(cid(1001), Ok(LookupResult::Channel(alpha)));

        let inputs = vec![
            RegistryInputEntry {
                original_address: "@Alpha".into(),
                expected_channel_id: None,
            },
            RegistryInputEntry {
                original_address: "https://t.me/alpha_alias".into(),
                expected_channel_id: None,
            },
            RegistryInputEntry {
                original_address: "alpha_alias".into(),
                expected_channel_id: None,
            },
            RegistryInputEntry {
                original_address: "channel:1001".into(),
                expected_channel_id: None,
            },
        ];

        let resolved = match block_on(resolve_registry(&resolver, "tg-synth-A", &inputs)) {
            Ok(r) => r,
            Err(e) => panic!("unexpected error: {e:?}"),
        };

        assert_eq!(resolved.entries.len(), 4);
        assert_eq!(resolved.channels.len(), 1);
        assert_eq!(resolved.channels[0].channel_id, cid(1001));
        assert_eq!(
            resolved.channels[0].original_addresses,
            vec![
                "@Alpha",
                "https://t.me/alpha_alias",
                "alpha_alias",
                "channel:1001",
            ]
        );
        assert_eq!(
            resolved.summary,
            ResolutionSummary {
                total_inputs: 4,
                resolved_inputs: 4,
                unique_channels: 1,
                alias_inputs: 3,
                unresolved_inputs: 0,
            }
        );
        // Повторный username alpha_alias не должен вызывать RPC дважды.
        assert_eq!(
            resolver.username_calls.borrow().as_slice(),
            &["alpha", "alpha_alias"]
        );

        let manifest = resolved.to_source_manifest();
        assert_eq!(
            manifest.entries,
            inputs
                .iter()
                .map(|i| SourceManifestEntry {
                    platform: "telegram",
                    address: i.original_address.clone(),
                    source: Some("1001".into()),
                })
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn preserves_inaccessible_and_unresolved_addresses_with_reasons() {
        let mut resolver = FakeResolver::default();
        resolver
            .by_username
            .insert("private_ch".into(), Ok(LookupResult::AccessDenied));
        resolver
            .by_username
            .insert("missing_ch".into(), Ok(LookupResult::NotFound));
        resolver
            .by_username
            .insert("group_ch".into(), Ok(LookupResult::NotBroadcastChannel));
        resolver
            .by_id
            .insert(cid(9999), Ok(LookupResult::AccessHashUnavailable));
        resolver.by_username.insert(
            "ok_ch".into(),
            Ok(LookupResult::Channel(ch(2002, Some("ok_ch"), &[]))),
        );

        let inputs = vec![
            RegistryInputEntry {
                original_address: "@private_ch".into(),
                expected_channel_id: None,
            },
            RegistryInputEntry {
                original_address: "@missing_ch".into(),
                expected_channel_id: None,
            },
            RegistryInputEntry {
                original_address: "@group_ch".into(),
                expected_channel_id: None,
            },
            RegistryInputEntry {
                original_address: "channel:9999".into(),
                expected_channel_id: None,
            },
            RegistryInputEntry {
                original_address: "https://t.me/+invite".into(),
                expected_channel_id: None,
            },
            RegistryInputEntry {
                original_address: "https://t.me/ok_ch/42".into(),
                expected_channel_id: None,
            },
            RegistryInputEntry {
                original_address: "bad address".into(),
                expected_channel_id: None,
            },
            RegistryInputEntry {
                original_address: "@ok_ch".into(),
                expected_channel_id: None,
            },
        ];

        let resolved = match block_on(resolve_registry(&resolver, "v-mixed", &inputs)) {
            Ok(r) => r,
            Err(e) => panic!("unexpected error: {e:?}"),
        };

        assert_eq!(resolved.summary.total_inputs, 8);
        assert_eq!(resolved.summary.resolved_inputs, 1);
        assert_eq!(resolved.summary.unique_channels, 1);
        assert_eq!(resolved.summary.unresolved_inputs, 7);
        assert_eq!(
            resolved
                .unresolved
                .iter()
                .map(|u| u.reason)
                .collect::<Vec<_>>(),
            vec![
                UnresolvedReason::AccessDenied,
                UnresolvedReason::NotFound,
                UnresolvedReason::NotBroadcastChannel,
                UnresolvedReason::AccessHashUnavailable,
                UnresolvedReason::InviteNotAllowed,
                UnresolvedReason::MessageLink,
                UnresolvedReason::InvalidAddress,
            ]
        );
        let manifest = resolved.to_source_manifest();
        assert_eq!(manifest.entries.len(), 8);
        assert!(manifest.entries[..7].iter().all(|e| e.source.is_none()));
        assert_eq!(manifest.entries[7].source.as_deref(), Some("2002"));
    }

    #[test]
    fn handles_rename_by_stable_id_and_blocks_ownership_hijack() {
        let mut resolver = FakeResolver::default();
        // Канал 1003 переименовался с @OldUnassigned на @NewName; старое имя свободно.
        resolver.by_id.insert(
            cid(1003),
            Ok(LookupResult::Channel(ch(1003, Some("NewName"), &[]))),
        );
        resolver
            .by_username
            .insert("oldunassigned".into(), Ok(LookupResult::NotFound));
        resolver.by_username.insert(
            "newname".into(),
            Ok(LookupResult::Channel(ch(1003, Some("NewName"), &[]))),
        );
        // Канал 1004 тоже доступен по ID, но его старое имя @OldReclaimed занял новый канал 2003.
        resolver.by_id.insert(
            cid(1004),
            Ok(LookupResult::Channel(ch(1004, Some("Moved1004"), &[]))),
        );
        resolver.by_username.insert(
            "oldreclaimed".into(),
            Ok(LookupResult::Channel(ch(2003, Some("OldReclaimed"), &[]))),
        );
        // Канал 1005 переименовался (имя свободно), но access_hash отсутствует в сессии.
        resolver
            .by_username
            .insert("oldnohash".into(), Ok(LookupResult::NotFound));
        resolver
            .by_id
            .insert(cid(1005), Ok(LookupResult::AccessHashUnavailable));
        // Канал 1006 с совпадающим текущим именем.
        resolver.by_username.insert(
            "still1006".into(),
            Ok(LookupResult::Channel(ch(1006, Some("Still1006"), &[]))),
        );
        // По-настоящему новый непривязанный канал 3001.
        resolver.by_username.insert(
            "brandnew".into(),
            Ok(LookupResult::Channel(ch(3001, Some("BrandNew"), &[]))),
        );

        let inputs = vec![
            // 1. Свободное старое имя + доступный ID 1003 -> восстановление по ID (renamed_from_input=true).
            RegistryInputEntry {
                original_address: "@OldUnassigned".into(),
                expected_channel_id: Some(cid(1003)),
            },
            // 2. Новое имя того же канала 1003 -> объединяется в группу 1003.
            RegistryInputEntry {
                original_address: "https://t.me/NewName".into(),
                expected_channel_id: None,
            },
            // 3. Старое имя занято каналом 2003, даже при доступном ID 1004 -> OwnershipChanged, без подмены!
            RegistryInputEntry {
                original_address: "@OldReclaimed".into(),
                expected_channel_id: Some(cid(1004)),
            },
            // 4. Дубликат того же адреса без ожидания наследует привязку 1004 и тоже блокирует 2003.
            RegistryInputEntry {
                original_address: "@OldReclaimed".into(),
                expected_channel_id: None,
            },
            // 5. Переименование без access_hash в сессии -> AccessHashUnavailable, привязка 1005 сохранена.
            RegistryInputEntry {
                original_address: "@OldNoHash".into(),
                expected_channel_id: Some(cid(1005)),
            },
            // 6. Совпадающий ID -> продолжаем штатно по username.
            RegistryInputEntry {
                original_address: "@Still1006".into(),
                expected_channel_id: Some(cid(1006)),
            },
            // 7. По-настоящему новый адрес без ожидания -> отдельная группа 3001.
            RegistryInputEntry {
                original_address: "@BrandNew".into(),
                expected_channel_id: None,
            },
        ];

        let resolved = match block_on(resolve_registry(&resolver, "v-rename", &inputs)) {
            Ok(r) => r,
            Err(e) => panic!("unexpected error: {e:?}"),
        };

        assert_eq!(
            resolved.entries[0].outcome,
            EntryOutcome::Resolved {
                channel_id: cid(1003),
                resolved_via: ResolvedVia::StableId,
                current_username: Some(uname("NewName")),
                renamed_from_input: true,
            }
        );
        assert_eq!(
            resolved.entries[2].outcome,
            EntryOutcome::Unresolved {
                reason: UnresolvedReason::OwnershipChanged {
                    expected: cid(1004),
                    actual: cid(2003),
                },
            }
        );
        assert_eq!(
            resolved.entries[3].outcome,
            EntryOutcome::Unresolved {
                reason: UnresolvedReason::OwnershipChanged {
                    expected: cid(1004),
                    actual: cid(2003),
                },
            }
        );
        assert_eq!(
            resolved.entries[4].outcome,
            EntryOutcome::Unresolved {
                reason: UnresolvedReason::AccessHashUnavailable,
            }
        );
        assert_eq!(
            resolved.entries[5].outcome,
            EntryOutcome::Resolved {
                channel_id: cid(1006),
                resolved_via: ResolvedVia::Username,
                current_username: Some(uname("Still1006")),
                renamed_from_input: false,
            }
        );
        assert_eq!(
            resolved.entries[6].outcome,
            EntryOutcome::Resolved {
                channel_id: cid(3001),
                resolved_via: ResolvedVia::Username,
                current_username: Some(uname("BrandNew")),
                renamed_from_input: false,
            }
        );
        assert_eq!(resolved.channels.len(), 3);
        assert_eq!(resolved.channels[0].channel_id, cid(1003));
        assert_eq!(
            resolved.channels[0].original_addresses,
            vec!["@OldUnassigned", "https://t.me/NewName"]
        );
        assert_eq!(resolved.channels[1].channel_id, cid(1006));
        assert_eq!(resolved.channels[2].channel_id, cid(3001));
        assert_eq!(resolved.channels[2].original_addresses, vec!["@BrandNew"]);

        let manifest = resolved.to_source_manifest();
        assert_eq!(manifest.entries[2].source.as_deref(), Some("1004"));
        assert_eq!(manifest.entries[3].source.as_deref(), Some("1004"));
        assert_eq!(manifest.entries[4].source.as_deref(), Some("1005"));
        assert_eq!(manifest.entries[6].source.as_deref(), Some("3001"));
        // Для захваченного имени 1004 не должны подменять его на 2003 или маскировать захват.
        assert!(!resolver.id_calls.borrow().contains(&cid(1004)));
    }

    #[test]
    fn stops_immediately_on_flood_wait_or_invalid_session() {
        for fatal in [Error::FloodWait(Some(60)), Error::SessionInvalid] {
            let mut resolver = FakeResolver::default();
            resolver.by_username.insert("first".into(), Err(fatal));
            resolver.by_username.insert(
                "second".into(),
                Ok(LookupResult::Channel(ch(1001, Some("second"), &[]))),
            );
            let inputs = vec![
                RegistryInputEntry {
                    original_address: "@first".into(),
                    expected_channel_id: None,
                },
                RegistryInputEntry {
                    original_address: "@second".into(),
                    expected_channel_id: None,
                },
            ];
            assert_eq!(
                block_on(resolve_registry(&resolver, "v1", &inputs)),
                Err(fatal)
            );
            assert_eq!(resolver.username_calls.borrow().as_slice(), &["first"]);
        }
    }

    #[test]
    fn exports_unresolved_manifest_and_rejects_empty_inputs() {
        assert_eq!(
            export_unresolved_manifest(" ", &[]),
            Err(Error::Configuration)
        );
        assert_eq!(
            export_unresolved_manifest("v1", &[]),
            Err(Error::Configuration)
        );
        let inputs = vec![RegistryInputEntry {
            original_address: "https://t.me/Example".into(),
            expected_channel_id: None,
        }];
        let manifest = match export_unresolved_manifest("v1", &inputs) {
            Ok(m) => m,
            Err(e) => panic!("unexpected error: {e:?}"),
        };
        assert_eq!(manifest.version, "v1");
        assert_eq!(
            manifest.entries,
            vec![SourceManifestEntry {
                platform: "telegram",
                address: "https://t.me/Example".into(),
                source: None,
            }]
        );
    }

    #[test]
    fn rejects_invalid_invite_and_message_links_even_with_expected_channel_id_without_resolver_calls()
     {
        let mut resolver = FakeResolver::default();
        resolver.by_id.insert(
            cid(1001),
            Ok(LookupResult::Channel(ch(1001, Some("SynthAlpha"), &[]))),
        );
        let inputs = vec![
            RegistryInputEntry {
                original_address: "https://t.me/+invite".into(),
                expected_channel_id: Some(cid(1001)),
            },
            RegistryInputEntry {
                original_address: "https://t.me/synth_alpha/42".into(),
                expected_channel_id: Some(cid(1001)),
            },
            RegistryInputEntry {
                original_address: "https://t.me/c/1001/42".into(),
                expected_channel_id: Some(cid(1001)),
            },
            RegistryInputEntry {
                original_address: "bad address".into(),
                expected_channel_id: Some(cid(1001)),
            },
        ];

        let resolved = match block_on(resolve_registry(&resolver, "v-bad-with-expected", &inputs)) {
            Ok(r) => r,
            Err(e) => panic!("unexpected error: {e:?}"),
        };

        assert_eq!(resolved.summary.resolved_inputs, 0);
        assert_eq!(resolved.summary.unresolved_inputs, 4);
        assert_eq!(
            resolved
                .unresolved
                .iter()
                .map(|u| u.reason)
                .collect::<Vec<_>>(),
            vec![
                UnresolvedReason::InviteNotAllowed,
                UnresolvedReason::MessageLink,
                UnresolvedReason::MessageLink,
                UnresolvedReason::InvalidAddress,
            ]
        );
        assert!(
            resolved
                .to_source_manifest()
                .entries
                .iter()
                .all(|e| e.source.is_none())
        );
        assert!(resolver.id_calls.borrow().is_empty());
        assert!(resolver.username_calls.borrow().is_empty());
    }

    #[test]
    fn rejects_explicit_numeric_channel_id_mismatch_with_expected_id_without_resolver_calls() {
        let mut resolver = FakeResolver::default();
        resolver.by_id.insert(
            cid(1001),
            Ok(LookupResult::Channel(ch(1001, Some("One"), &[]))),
        );
        resolver.by_id.insert(
            cid(2002),
            Ok(LookupResult::Channel(ch(2002, Some("Two"), &[]))),
        );

        let mismatch_inputs = vec![
            RegistryInputEntry {
                original_address: "channel:2002".into(),
                expected_channel_id: Some(cid(1001)),
            },
            RegistryInputEntry {
                original_address: "-1002002".into(),
                expected_channel_id: Some(cid(1001)),
            },
            RegistryInputEntry {
                original_address: "2002".into(),
                expected_channel_id: Some(cid(1001)),
            },
        ];

        let mismatch_resolved =
            match block_on(resolve_registry(&resolver, "v-mismatch", &mismatch_inputs)) {
                Ok(r) => r,
                Err(e) => panic!("unexpected error: {e:?}"),
            };

        assert_eq!(mismatch_resolved.summary.resolved_inputs, 0);
        assert_eq!(mismatch_resolved.summary.unresolved_inputs, 3);
        for entry in &mismatch_resolved.entries {
            assert_eq!(
                entry.outcome,
                EntryOutcome::Unresolved {
                    reason: UnresolvedReason::OwnershipChanged {
                        expected: cid(1001),
                        actual: cid(2002),
                    },
                }
            );
        }
        assert!(
            mismatch_resolved
                .to_source_manifest()
                .entries
                .iter()
                .all(|e| e.source.as_deref() == Some("1001"))
        );
        assert!(resolver.id_calls.borrow().is_empty());
        assert!(resolver.username_calls.borrow().is_empty());

        let mixed_inputs = vec![
            RegistryInputEntry {
                original_address: "channel:1001".into(),
                expected_channel_id: Some(cid(1001)),
            },
            RegistryInputEntry {
                original_address: "channel:2002".into(),
                expected_channel_id: Some(cid(1001)),
            },
        ];
        let mixed_resolved =
            match block_on(resolve_registry(&resolver, "v-mixed-id", &mixed_inputs)) {
                Ok(r) => r,
                Err(e) => panic!("unexpected error: {e:?}"),
            };
        assert_eq!(mixed_resolved.summary.resolved_inputs, 1);
        assert_eq!(mixed_resolved.summary.unresolved_inputs, 1);
        assert_eq!(
            mixed_resolved.entries[0].outcome,
            EntryOutcome::Resolved {
                channel_id: cid(1001),
                resolved_via: ResolvedVia::StableId,
                current_username: Some(uname("One")),
                renamed_from_input: false,
            }
        );
        assert_eq!(
            mixed_resolved.entries[1].outcome,
            EntryOutcome::Unresolved {
                reason: UnresolvedReason::OwnershipChanged {
                    expected: cid(1001),
                    actual: cid(2002),
                },
            }
        );
        assert_eq!(resolver.id_calls.borrow().as_slice(), &[cid(1001)]);
        assert!(resolver.username_calls.borrow().is_empty());
    }

    fn inputs_from_manifest(manifest: &SourceManifest) -> Vec<RegistryInputEntry> {
        manifest
            .entries
            .iter()
            .map(|entry| RegistryInputEntry {
                original_address: entry.address.clone(),
                expected_channel_id: entry.source.as_deref().map(|raw| {
                    match raw.parse::<i64>().ok().and_then(ChannelId::new) {
                        Some(id) => id,
                        None => panic!("invalid source_id in manifest: {raw}"),
                    }
                }),
            })
            .collect()
    }

    #[test]
    fn preserves_known_binding_across_ownership_changed_inaccessible_and_temp_failures_and_blocks_rebind_on_re_resolution()
     {
        let mut resolver = FakeResolver::default();
        resolver.by_username.insert(
            "reclaimed".into(),
            Ok(LookupResult::Channel(ch(2004, Some("reclaimed"), &[]))),
        );
        resolver
            .by_username
            .insert("denied".into(), Ok(LookupResult::AccessDenied));
        resolver
            .by_username
            .insert("nohash".into(), Ok(LookupResult::NotFound));
        resolver
            .by_id
            .insert(cid(1006), Ok(LookupResult::AccessHashUnavailable));
        resolver
            .by_username
            .insert("gone".into(), Ok(LookupResult::NotFound));
        resolver.by_id.insert(cid(1007), Ok(LookupResult::NotFound));
        resolver
            .by_username
            .insert("nowgroup".into(), Ok(LookupResult::NotBroadcastChannel));

        let inputs = vec![
            RegistryInputEntry {
                original_address: "@Reclaimed".into(),
                expected_channel_id: Some(cid(1004)),
            },
            RegistryInputEntry {
                original_address: "@Denied".into(),
                expected_channel_id: Some(cid(1005)),
            },
            RegistryInputEntry {
                original_address: "@NoHash".into(),
                expected_channel_id: Some(cid(1006)),
            },
            RegistryInputEntry {
                original_address: "@Gone".into(),
                expected_channel_id: Some(cid(1007)),
            },
            RegistryInputEntry {
                original_address: "@NowGroup".into(),
                expected_channel_id: Some(cid(1008)),
            },
        ];

        let first = match block_on(resolve_registry(&resolver, "v-b", &inputs)) {
            Ok(r) => r,
            Err(e) => panic!("unexpected error: {e:?}"),
        };
        assert!(first.channels.is_empty());
        assert_eq!(first.summary.unresolved_inputs, 5);
        assert_eq!(
            first
                .unresolved
                .iter()
                .map(|u| u.reason)
                .collect::<Vec<_>>(),
            vec![
                UnresolvedReason::OwnershipChanged {
                    expected: cid(1004),
                    actual: cid(2004),
                },
                UnresolvedReason::AccessDenied,
                UnresolvedReason::AccessHashUnavailable,
                UnresolvedReason::NotFound,
                UnresolvedReason::NotBroadcastChannel,
            ]
        );
        let manifest = first.to_source_manifest();
        assert_eq!(
            manifest
                .entries
                .iter()
                .map(|e| e.source.as_deref())
                .collect::<Vec<_>>(),
            vec![
                Some("1004"),
                Some("1005"),
                Some("1006"),
                Some("1007"),
                Some("1008"),
            ]
        );

        let re_inputs = inputs_from_manifest(&manifest);
        let second = match block_on(resolve_registry(&resolver, "v-c", &re_inputs)) {
            Ok(r) => r,
            Err(e) => panic!("unexpected error: {e:?}"),
        };
        assert!(second.channels.is_empty());
        assert_eq!(
            second.entries[0].outcome,
            EntryOutcome::Unresolved {
                reason: UnresolvedReason::OwnershipChanged {
                    expected: cid(1004),
                    actual: cid(2004),
                },
            }
        );
        assert_eq!(
            second.to_source_manifest().entries[0].source.as_deref(),
            Some("1004")
        );
    }

    #[test]
    fn precomputed_binding_blocks_unbound_normalized_duplicate_in_either_order() {
        let mut resolver = FakeResolver::default();
        resolver.by_username.insert(
            "reclaimed".into(),
            Ok(LookupResult::Channel(ch(2004, Some("reclaimed"), &[]))),
        );
        resolver
            .by_username
            .insert("unknown".into(), Ok(LookupResult::NotFound));

        for inputs in [
            vec![
                RegistryInputEntry {
                    original_address: "@Reclaimed".into(),
                    expected_channel_id: None,
                },
                RegistryInputEntry {
                    original_address: "https://t.me/RECLAIMED".into(),
                    expected_channel_id: Some(cid(1004)),
                },
                RegistryInputEntry {
                    original_address: "@Unknown".into(),
                    expected_channel_id: None,
                },
            ],
            vec![
                RegistryInputEntry {
                    original_address: "https://t.me/RECLAIMED".into(),
                    expected_channel_id: Some(cid(1004)),
                },
                RegistryInputEntry {
                    original_address: "@Reclaimed".into(),
                    expected_channel_id: None,
                },
                RegistryInputEntry {
                    original_address: "@Unknown".into(),
                    expected_channel_id: None,
                },
            ],
        ] {
            resolver.username_calls.borrow_mut().clear();
            let resolved = match block_on(resolve_registry(&resolver, "v-dup", &inputs)) {
                Ok(r) => r,
                Err(e) => panic!("unexpected error: {e:?}"),
            };
            assert!(resolved.channels.is_empty());
            assert_eq!(resolved.summary.unresolved_inputs, 3);
            for entry in &resolved.entries[..2] {
                assert_eq!(entry.bound_channel_id, Some(cid(1004)));
                assert_eq!(
                    entry.outcome,
                    EntryOutcome::Unresolved {
                        reason: UnresolvedReason::OwnershipChanged {
                            expected: cid(1004),
                            actual: cid(2004),
                        },
                    }
                );
            }
            assert_eq!(resolved.entries[2].bound_channel_id, None);
            assert_eq!(resolved.to_source_manifest().entries[2].source, None);
            assert_eq!(
                resolver.username_calls.borrow().as_slice(),
                &["reclaimed", "unknown"]
            );
        }
    }

    #[test]
    fn rejects_conflicting_known_ids_for_same_canonical_address_without_resolver_calls() {
        let mut resolver = FakeResolver::default();
        resolver.by_username.insert(
            "clash".into(),
            Ok(LookupResult::Channel(ch(2004, Some("clash"), &[]))),
        );
        let inputs = vec![
            RegistryInputEntry {
                original_address: "@Clash".into(),
                expected_channel_id: Some(cid(1004)),
            },
            RegistryInputEntry {
                original_address: "https://t.me/CLASH".into(),
                expected_channel_id: Some(cid(1005)),
            },
            RegistryInputEntry {
                original_address: "clash".into(),
                expected_channel_id: None,
            },
        ];

        let first = match block_on(resolve_registry(&resolver, "v-clash-1", &inputs)) {
            Ok(r) => r,
            Err(e) => panic!("unexpected error: {e:?}"),
        };
        assert!(resolver.username_calls.borrow().is_empty());
        assert!(resolver.id_calls.borrow().is_empty());
        assert!(first.channels.is_empty());
        assert_eq!(first.summary.unresolved_inputs, 3);
        for entry in &first.entries {
            assert_eq!(
                entry.outcome,
                EntryOutcome::Unresolved {
                    reason: UnresolvedReason::ConflictingExpectedIds {
                        first: cid(1004),
                        second: cid(1005),
                    },
                }
            );
        }
        let manifest = first.to_source_manifest();
        assert_eq!(
            manifest
                .entries
                .iter()
                .map(|e| e.source.as_deref())
                .collect::<Vec<_>>(),
            vec![Some("1004"), Some("1005"), None]
        );

        let re_inputs = inputs_from_manifest(&manifest);
        let second = match block_on(resolve_registry(&resolver, "v-clash-2", &re_inputs)) {
            Ok(r) => r,
            Err(e) => panic!("unexpected error: {e:?}"),
        };
        assert!(resolver.username_calls.borrow().is_empty());
        assert!(resolver.id_calls.borrow().is_empty());
        assert!(second.channels.is_empty());
        assert!(second.entries.iter().all(|e| matches!(
            e.outcome,
            EntryOutcome::Unresolved {
                reason: UnresolvedReason::ConflictingExpectedIds { .. }
            }
        )));
    }

    #[test]
    fn malformed_address_with_expected_id_does_not_bind_or_pollute_valid_entries() {
        let mut resolver = FakeResolver::default();
        resolver.by_username.insert(
            "valid".into(),
            Ok(LookupResult::Channel(ch(1001, Some("valid"), &[]))),
        );
        let inputs = vec![
            RegistryInputEntry {
                original_address: "https://t.me/+invite".into(),
                expected_channel_id: Some(cid(1001)),
            },
            RegistryInputEntry {
                original_address: "@Valid".into(),
                expected_channel_id: None,
            },
        ];
        let resolved = match block_on(resolve_registry(&resolver, "v-malformed-mix", &inputs)) {
            Ok(r) => r,
            Err(e) => panic!("unexpected error: {e:?}"),
        };
        assert_eq!(resolved.entries[0].bound_channel_id, None);
        assert_eq!(
            resolved.entries[0].outcome,
            EntryOutcome::Unresolved {
                reason: UnresolvedReason::InviteNotAllowed,
            }
        );
        assert_eq!(resolved.to_source_manifest().entries[0].source, None);
        assert_eq!(resolved.channels.len(), 1);
        assert_eq!(resolved.channels[0].channel_id, cid(1001));
        assert_eq!(resolver.username_calls.borrow().as_slice(), &["valid"]);
        assert!(resolver.id_calls.borrow().is_empty());

        let unresolved_manifest = match export_unresolved_manifest("v-export", &inputs) {
            Ok(m) => m,
            Err(e) => panic!("unexpected error: {e:?}"),
        };
        assert_eq!(unresolved_manifest.entries[0].source, None);
        assert_eq!(unresolved_manifest.entries[1].source, None);
    }

    #[test]
    fn export_unresolved_manifest_preserves_valid_expected_channel_id() {
        let inputs = vec![
            RegistryInputEntry {
                original_address: "@Known".into(),
                expected_channel_id: Some(cid(1004)),
            },
            RegistryInputEntry {
                original_address: "https://t.me/known".into(),
                expected_channel_id: None,
            },
            RegistryInputEntry {
                original_address: "@Unknown".into(),
                expected_channel_id: None,
            },
            RegistryInputEntry {
                original_address: "https://t.me/+invite".into(),
                expected_channel_id: Some(cid(1009)),
            },
        ];
        let manifest = match export_unresolved_manifest("v-preserve", &inputs) {
            Ok(m) => m,
            Err(e) => panic!("unexpected error: {e:?}"),
        };
        assert_eq!(
            manifest
                .entries
                .iter()
                .map(|e| e.source.as_deref())
                .collect::<Vec<_>>(),
            vec![Some("1004"), Some("1004"), None, None]
        );
    }
}
