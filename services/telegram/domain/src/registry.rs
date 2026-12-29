use std::fmt;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ChannelId(i64);

impl ChannelId {
    pub fn new(raw: i64) -> Option<Self> {
        (raw > 0).then_some(Self(raw))
    }

    pub fn as_i64(self) -> i64 {
        self.0
    }

    pub fn as_source_id(self) -> String {
        self.0.to_string()
    }
}

impl fmt::Display for ChannelId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MessageId(i32);

impl MessageId {
    pub fn new(raw: i32) -> Option<Self> {
        (raw > 0).then_some(Self(raw))
    }

    pub fn as_i32(self) -> i32 {
        self.0
    }
}

impl fmt::Display for MessageId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Username(String);

impl Username {
    pub fn parse(raw: &str) -> Option<Self> {
        let mut bytes = raw.bytes();
        let first = bytes.next()?;
        if !first.is_ascii_alphabetic()
            || raw.len() > 32
            || !bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
        {
            return None;
        }
        Some(Self(raw.to_ascii_lowercase()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Username {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum AddressTarget {
    Username(Username),
    ChannelId(ChannelId),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MessageLinkRef {
    PublicPost {
        username: Username,
        message_id: MessageId,
    },
    PrivatePost {
        channel_id: ChannelId,
        message_id: MessageId,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnresolvedReason {
    InvalidAddress,
    MessageLink,
    InviteNotAllowed,
    NotFound,
    NotBroadcastChannel,
    AccessDenied,
    AccessHashUnavailable,
    OwnershipChanged {
        expected: ChannelId,
        actual: ChannelId,
    },
    ConflictingExpectedIds {
        first: ChannelId,
        second: ChannelId,
    },
}

fn strip_telegram_url_path(raw: &str) -> Option<&str> {
    let rest = raw
        .strip_prefix("https://")
        .or_else(|| raw.strip_prefix("http://"))?;
    let (host, path) = rest.split_once('/')?;
    if host.eq_ignore_ascii_case("t.me") || host.eq_ignore_ascii_case("telegram.me") {
        Some(path)
    } else {
        None
    }
}

fn parse_positive_i64(raw: &str) -> Option<i64> {
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    raw.parse::<i64>().ok().filter(|&v| v > 0)
}

fn parse_positive_i32(raw: &str) -> Option<i32> {
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    raw.parse::<i32>().ok().filter(|&v| v > 0)
}

fn is_invite_path(path: &str) -> bool {
    let trimmed = path.trim_end_matches('/');
    trimmed.starts_with('+')
        || trimmed
            .strip_prefix("joinchat/")
            .is_some_and(|code| !code.is_empty())
}

pub fn parse_message_link(raw: &str) -> Option<MessageLinkRef> {
    let path = strip_telegram_url_path(raw.trim())?;
    let (clean, _) = path.split_once('?').unwrap_or((path, ""));
    let (clean, _) = clean.split_once('#').unwrap_or((clean, ""));
    let parts: Vec<&str> = clean.trim_end_matches('/').split('/').collect();
    match parts.as_slice() {
        ["c", channel_raw, msg_raw] | ["c", channel_raw, _, msg_raw] => {
            let channel_id = ChannelId::new(parse_positive_i64(channel_raw)?)?;
            let message_id = MessageId::new(parse_positive_i32(msg_raw)?)?;
            Some(MessageLinkRef::PrivatePost {
                channel_id,
                message_id,
            })
        }
        ["s", user_raw, msg_raw] | [user_raw, msg_raw] => {
            let username = Username::parse(user_raw)?;
            let message_id = MessageId::new(parse_positive_i32(msg_raw)?)?;
            Some(MessageLinkRef::PublicPost {
                username,
                message_id,
            })
        }
        _ => None,
    }
}

pub fn parse_address(raw: &str) -> Result<AddressTarget, UnresolvedReason> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(UnresolvedReason::InvalidAddress);
    }

    if let Some(path) = strip_telegram_url_path(trimmed) {
        if is_invite_path(path) {
            return Err(UnresolvedReason::InviteNotAllowed);
        }
        if parse_message_link(trimmed).is_some() {
            return Err(UnresolvedReason::MessageLink);
        }
        if path.contains('?') || path.contains('#') {
            return Err(UnresolvedReason::InvalidAddress);
        }
        let no_trailing = path.strip_suffix('/').unwrap_or(path);
        let name = no_trailing.strip_prefix("s/").unwrap_or(no_trailing);
        if name.contains('/') {
            return Err(UnresolvedReason::InvalidAddress);
        }
        return Username::parse(name)
            .map(AddressTarget::Username)
            .ok_or(UnresolvedReason::InvalidAddress);
    }

    if let Some((prefix, rest)) = trimmed.split_once(':') {
        if prefix.eq_ignore_ascii_case("channel") {
            return parse_positive_i64(rest)
                .and_then(ChannelId::new)
                .map(AddressTarget::ChannelId)
                .ok_or(UnresolvedReason::InvalidAddress);
        }
        return Err(UnresolvedReason::InvalidAddress);
    }

    if let Some(rest) = trimmed.strip_prefix("-100") {
        return parse_positive_i64(rest)
            .and_then(ChannelId::new)
            .map(AddressTarget::ChannelId)
            .ok_or(UnresolvedReason::InvalidAddress);
    }

    if trimmed.bytes().all(|b| b.is_ascii_digit()) {
        return parse_positive_i64(trimmed)
            .and_then(ChannelId::new)
            .map(AddressTarget::ChannelId)
            .ok_or(UnresolvedReason::InvalidAddress);
    }

    let name = trimmed.strip_prefix('@').unwrap_or(trimmed);
    Username::parse(name)
        .map(AddressTarget::Username)
        .ok_or(UnresolvedReason::InvalidAddress)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegistryInputEntry {
    pub original_address: String,
    pub expected_channel_id: Option<ChannelId>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedChannel {
    pub channel_id: ChannelId,
    pub title: Option<String>,
    pub canonical_username: Option<Username>,
    pub active_usernames: Vec<Username>,
}

impl ResolvedChannel {
    pub fn matches_username(&self, username: &Username) -> bool {
        self.canonical_username.as_ref() == Some(username)
            || self.active_usernames.iter().any(|u| u == username)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResolvedVia {
    Username,
    StableId,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EntryOutcome {
    Resolved {
        channel_id: ChannelId,
        resolved_via: ResolvedVia,
        current_username: Option<Username>,
        renamed_from_input: bool,
    },
    Unresolved {
        reason: UnresolvedReason,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedEntry {
    pub original_address: String,
    pub target: Option<AddressTarget>,
    pub bound_channel_id: Option<ChannelId>,
    pub outcome: EntryOutcome,
}

impl ResolvedEntry {
    pub fn source_id(&self) -> Option<String> {
        match self.outcome {
            EntryOutcome::Resolved { channel_id, .. } => Some(channel_id.as_source_id()),
            EntryOutcome::Unresolved { .. } => self.bound_channel_id.map(ChannelId::as_source_id),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChannelGroup {
    pub channel_id: ChannelId,
    pub current_username: Option<Username>,
    pub original_addresses: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnresolvedEntry {
    pub original_address: String,
    pub reason: UnresolvedReason,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ResolutionSummary {
    pub total_inputs: usize,
    pub resolved_inputs: usize,
    pub unique_channels: usize,
    pub alias_inputs: usize,
    pub unresolved_inputs: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedRegistry {
    pub version: String,
    pub entries: Vec<ResolvedEntry>,
    pub channels: Vec<ChannelGroup>,
    pub unresolved: Vec<UnresolvedEntry>,
    pub summary: ResolutionSummary,
}

impl ResolvedRegistry {
    pub fn to_source_manifest(&self) -> SourceManifest {
        SourceManifest {
            version: self.version.clone(),
            entries: self
                .entries
                .iter()
                .map(|entry| SourceManifestEntry {
                    platform: "telegram",
                    address: entry.original_address.clone(),
                    source: entry.source_id(),
                })
                .collect(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceManifest {
    pub version: String,
    pub entries: Vec<SourceManifestEntry>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceManifestEntry {
    pub platform: &'static str,
    pub address: String,
    pub source: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn channel_id_and_message_id_reject_non_positive() {
        assert_eq!(ChannelId::new(0), None);
        assert_eq!(ChannelId::new(-1001), None);
        assert_eq!(MessageId::new(0), None);
        assert_eq!(MessageId::new(-42), None);

        let Some(cid) = ChannelId::new(1001) else {
            panic!("expected valid channel id");
        };
        let Some(mid) = MessageId::new(42) else {
            panic!("expected valid message id");
        };
        assert_eq!(cid.as_i64(), 1001);
        assert_eq!(cid.as_source_id(), "1001");
        assert_eq!(mid.as_i32(), 42);
    }

    #[test]
    fn parses_supported_username_and_channel_id_formats() {
        let Some(alpha) = Username::parse("Alpha_1") else {
            panic!("expected valid username");
        };
        assert_eq!(alpha.as_str(), "alpha_1");

        for raw in [
            "@Alpha_1",
            "Alpha_1",
            "https://t.me/Alpha_1",
            "https://t.me/Alpha_1/",
            "http://t.me/Alpha_1",
            "https://telegram.me/Alpha_1",
            "http://telegram.me/Alpha_1",
            "https://t.me/s/Alpha_1",
            "https://telegram.me/s/Alpha_1",
            "  https://t.me/Alpha_1  ",
        ] {
            assert_eq!(
                parse_address(raw),
                Ok(AddressTarget::Username(alpha.clone())),
                "failed for {raw}"
            );
        }

        let Some(cid) = ChannelId::new(1001) else {
            panic!("expected valid channel id");
        };
        for raw in ["channel:1001", "CHANNEL:1001", "-1001001", "1001"] {
            assert_eq!(
                parse_address(raw),
                Ok(AddressTarget::ChannelId(cid)),
                "failed for {raw}"
            );
        }
    }

    #[test]
    fn distinguishes_message_links_from_channel_ids() {
        let Some(user) = Username::parse("fixture_domain_channel_jh") else {
            panic!("expected valid username");
        };
        let Some(msg_4242) = MessageId::new(4242) else {
            panic!("expected valid message id");
        };
        let Some(cid_1001) = ChannelId::new(1001) else {
            panic!("expected valid channel id");
        };
        let Some(msg_42) = MessageId::new(42) else {
            panic!("expected valid message id");
        };

        assert_eq!(
            parse_message_link("https://t.me/fixture_domain_channel_jh/4242"),
            Some(MessageLinkRef::PublicPost {
                username: user.clone(),
                message_id: msg_4242,
            })
        );
        assert_eq!(
            parse_message_link("https://t.me/s/fixture_domain_channel_jh/4242"),
            Some(MessageLinkRef::PublicPost {
                username: user.clone(),
                message_id: msg_4242,
            })
        );
        assert_eq!(
            parse_message_link("https://telegram.me/fixture_domain_channel_jh/4242"),
            Some(MessageLinkRef::PublicPost {
                username: user.clone(),
                message_id: msg_4242,
            })
        );
        assert_eq!(
            parse_message_link("https://telegram.me/s/fixture_domain_channel_jh/4242"),
            Some(MessageLinkRef::PublicPost {
                username: user,
                message_id: msg_4242,
            })
        );
        assert_eq!(
            parse_message_link("https://t.me/c/1001/42"),
            Some(MessageLinkRef::PrivatePost {
                channel_id: cid_1001,
                message_id: msg_42,
            })
        );
        assert_eq!(
            parse_message_link("https://t.me/c/1001/7/42"),
            Some(MessageLinkRef::PrivatePost {
                channel_id: cid_1001,
                message_id: msg_42,
            })
        );

        for raw in [
            "https://t.me/fixture_domain_channel_jh/4242",
            "https://t.me/s/fixture_domain_channel_jh/4242",
            "https://telegram.me/fixture_domain_channel_jh/4242",
            "https://t.me/c/1001/42",
            "https://t.me/c/1001/7/42",
        ] {
            assert_eq!(
                parse_address(raw),
                Err(UnresolvedReason::MessageLink),
                "expected MessageLink for {raw}"
            );
        }
    }

    #[test]
    fn rejects_invites_and_invalid_addresses() {
        for raw in [
            "https://t.me/+abc123",
            "http://t.me/+abc123",
            "https://t.me/joinchat/abc123",
            "https://telegram.me/+abc123",
            "https://telegram.me/joinchat/abc123",
        ] {
            assert_eq!(
                parse_address(raw),
                Err(UnresolvedReason::InviteNotAllowed),
                "expected InviteNotAllowed for {raw}"
            );
        }

        for raw in [
            "",
            "   ",
            "@",
            "0",
            "-1",
            "-1000",
            "-100",
            "msg:42",
            "channel:0",
            "channel:-100",
            "123invalid",
            "https://t.me/fixture_domain_channel_jh?q=%23rust",
            "https://t.me/fixture_domain_channel_jh#top",
            "https://t.me/fixture_domain_channel_jh/a/b",
            "https://example.com/fixture_domain_channel_jh",
            "../foo",
            "@a\nb",
            "@this_username_is_definitely_longer_than_32_chars",
        ] {
            assert_eq!(
                parse_address(raw),
                Err(UnresolvedReason::InvalidAddress),
                "expected InvalidAddress for {raw}"
            );
        }
    }

    #[test]
    fn resolved_channel_matches_canonical_and_collectible_usernames() {
        let Some(cid) = ChannelId::new(1001) else {
            panic!("expected valid channel id");
        };
        let Some(main_u) = Username::parse("MainName") else {
            panic!("expected valid username");
        };
        let Some(alias_u) = Username::parse("alias_name") else {
            panic!("expected valid username");
        };
        let Some(other_u) = Username::parse("other_name") else {
            panic!("expected valid username");
        };
        let channel = ResolvedChannel {
            channel_id: cid,
            title: Some("Test".into()),
            canonical_username: Some(main_u.clone()),
            active_usernames: vec![alias_u.clone()],
        };
        assert!(channel.matches_username(&main_u));
        assert!(channel.matches_username(&alias_u));
        assert!(!channel.matches_username(&other_u));
    }

    #[test]
    fn manifest_preserves_original_addresses_and_nullable_source_id() {
        let Some(cid) = ChannelId::new(1001) else {
            panic!("expected valid channel id");
        };
        let registry = ResolvedRegistry {
            version: "v1".into(),
            entries: vec![
                ResolvedEntry {
                    original_address: "@MixedCase".into(),
                    target: Username::parse("MixedCase").map(AddressTarget::Username),
                    bound_channel_id: Some(cid),
                    outcome: EntryOutcome::Resolved {
                        channel_id: cid,
                        resolved_via: ResolvedVia::Username,
                        current_username: Username::parse("MixedCase"),
                        renamed_from_input: false,
                    },
                },
                ResolvedEntry {
                    original_address: "https://t.me/+invite".into(),
                    target: None,
                    bound_channel_id: None,
                    outcome: EntryOutcome::Unresolved {
                        reason: UnresolvedReason::InviteNotAllowed,
                    },
                },
            ],
            channels: Vec::new(),
            unresolved: Vec::new(),
            summary: ResolutionSummary {
                total_inputs: 2,
                resolved_inputs: 1,
                unique_channels: 1,
                alias_inputs: 0,
                unresolved_inputs: 1,
            },
        };
        let manifest = registry.to_source_manifest();
        assert_eq!(manifest.version, "v1");
        assert_eq!(
            manifest.entries,
            vec![
                SourceManifestEntry {
                    platform: "telegram",
                    address: "@MixedCase".into(),
                    source: Some("1001".into()),
                },
                SourceManifestEntry {
                    platform: "telegram",
                    address: "https://t.me/+invite".into(),
                    source: None,
                },
            ]
        );
    }

    #[test]
    fn manifest_preserves_bound_channel_id_on_unresolved_and_keeps_unknown_or_malformed_null() {
        let Some(cid_1001) = ChannelId::new(1001) else {
            panic!("expected valid channel id");
        };
        let Some(cid_1004) = ChannelId::new(1004) else {
            panic!("expected valid channel id");
        };
        let Some(cid_1005) = ChannelId::new(1005) else {
            panic!("expected valid channel id");
        };
        let Some(cid_2004) = ChannelId::new(2004) else {
            panic!("expected valid channel id");
        };
        let registry = ResolvedRegistry {
            version: "v2".into(),
            entries: vec![
                ResolvedEntry {
                    original_address: "@Resolved".into(),
                    target: Username::parse("Resolved").map(AddressTarget::Username),
                    bound_channel_id: Some(cid_1001),
                    outcome: EntryOutcome::Resolved {
                        channel_id: cid_1001,
                        resolved_via: ResolvedVia::Username,
                        current_username: Username::parse("Resolved"),
                        renamed_from_input: false,
                    },
                },
                ResolvedEntry {
                    original_address: "@Reclaimed".into(),
                    target: Username::parse("Reclaimed").map(AddressTarget::Username),
                    bound_channel_id: Some(cid_1004),
                    outcome: EntryOutcome::Unresolved {
                        reason: UnresolvedReason::OwnershipChanged {
                            expected: cid_1004,
                            actual: cid_2004,
                        },
                    },
                },
                ResolvedEntry {
                    original_address: "@LostAccess".into(),
                    target: Username::parse("LostAccess").map(AddressTarget::Username),
                    bound_channel_id: Some(cid_1005),
                    outcome: EntryOutcome::Unresolved {
                        reason: UnresolvedReason::AccessDenied,
                    },
                },
                ResolvedEntry {
                    original_address: "@Unknown".into(),
                    target: Username::parse("Unknown").map(AddressTarget::Username),
                    bound_channel_id: None,
                    outcome: EntryOutcome::Unresolved {
                        reason: UnresolvedReason::NotFound,
                    },
                },
                ResolvedEntry {
                    original_address: "https://t.me/+invite".into(),
                    target: None,
                    bound_channel_id: None,
                    outcome: EntryOutcome::Unresolved {
                        reason: UnresolvedReason::InviteNotAllowed,
                    },
                },
            ],
            channels: Vec::new(),
            unresolved: Vec::new(),
            summary: ResolutionSummary {
                total_inputs: 5,
                resolved_inputs: 1,
                unique_channels: 1,
                alias_inputs: 0,
                unresolved_inputs: 4,
            },
        };
        let manifest = registry.to_source_manifest();
        assert_eq!(
            manifest.entries,
            vec![
                SourceManifestEntry {
                    platform: "telegram",
                    address: "@Resolved".into(),
                    source: Some("1001".into()),
                },
                SourceManifestEntry {
                    platform: "telegram",
                    address: "@Reclaimed".into(),
                    source: Some("1004".into()),
                },
                SourceManifestEntry {
                    platform: "telegram",
                    address: "@LostAccess".into(),
                    source: Some("1005".into()),
                },
                SourceManifestEntry {
                    platform: "telegram",
                    address: "@Unknown".into(),
                    source: None,
                },
                SourceManifestEntry {
                    platform: "telegram",
                    address: "https://t.me/+invite".into(),
                    source: None,
                },
            ]
        );
    }
}
