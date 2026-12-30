//! Формат локального checkpoint. access_hash остаётся в SqliteSession.
use serde::{Deserialize, Serialize};
use telegram_application::{Error, registry::LookupResult};
use telegram_domain::registry::{AddressTarget, ChannelId, ResolvedChannel, Username};

pub(super) fn key(target: &AddressTarget) -> String {
    match target {
        AddressTarget::Username(name) => format!("username:{}", name.as_str()),
        AddressTarget::ChannelId(id) => format!("channel:{}", id.as_source_id()),
    }
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Stored {
    Channel {
        id: i64,
        title: Option<String>,
        canonical_username: Option<String>,
        active_usernames: Vec<String>,
    },
    NotFound,
    NotBroadcastChannel,
    AccessDenied,
    AccessHashUnavailable,
}

pub(super) fn encode(value: &LookupResult) -> Result<String, Error> {
    let stored = match value {
        LookupResult::Channel(channel) => Stored::Channel {
            id: channel.channel_id.as_i64(),
            title: channel.title.clone(),
            canonical_username: channel.canonical_username.as_ref().map(ToString::to_string),
            active_usernames: channel
                .active_usernames
                .iter()
                .map(ToString::to_string)
                .collect(),
        },
        LookupResult::NotFound => Stored::NotFound,
        LookupResult::NotBroadcastChannel => Stored::NotBroadcastChannel,
        LookupResult::AccessDenied => Stored::AccessDenied,
        LookupResult::AccessHashUnavailable => Stored::AccessHashUnavailable,
    };
    serde_json::to_string(&stored).map_err(|_| Error::Storage)
}

pub(super) fn decode(raw: &str) -> Result<LookupResult, Error> {
    let stored: Stored = serde_json::from_str(raw).map_err(|_| Error::Storage)?;
    let parse = |name: String| Username::parse(&name).ok_or(Error::Storage);
    Ok(match stored {
        Stored::Channel {
            id,
            title,
            canonical_username,
            active_usernames,
        } => LookupResult::Channel(ResolvedChannel {
            channel_id: ChannelId::new(id).ok_or(Error::Storage)?,
            title,
            canonical_username: canonical_username.map(parse).transpose()?,
            active_usernames: active_usernames
                .into_iter()
                .map(parse)
                .collect::<Result<_, _>>()?,
        }),
        Stored::NotFound => LookupResult::NotFound,
        Stored::NotBroadcastChannel => LookupResult::NotBroadcastChannel,
        Stored::AccessDenied => LookupResult::AccessDenied,
        Stored::AccessHashUnavailable => LookupResult::AccessHashUnavailable,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_invalid_cached_channel_id_and_username() {
        for raw in [
            r#"{"kind":"channel","id":0,"title":null,"canonical_username":null,"active_usernames":[]}"#,
            r#"{"kind":"channel","id":42,"title":null,"canonical_username":"bad-name","active_usernames":[]}"#,
        ] {
            assert_eq!(decode(raw), Err(Error::Storage));
        }
    }

    #[test]
    fn encodes_only_peer_description_without_auth_hash() -> Result<(), Error> {
        let channel = LookupResult::Channel(ResolvedChannel {
            channel_id: ChannelId::new(42).ok_or(Error::Input)?,
            title: None,
            canonical_username: Username::parse("synthetic"),
            active_usernames: vec![Username::parse("synthetic_alias").ok_or(Error::Input)?],
        });
        let raw = encode(&channel)?;
        assert!(!raw.contains("access_hash"));
        assert_eq!(decode(&raw)?, channel);
        for outcome in [
            LookupResult::NotFound,
            LookupResult::NotBroadcastChannel,
            LookupResult::AccessDenied,
            LookupResult::AccessHashUnavailable,
        ] {
            assert_eq!(decode(&encode(&outcome)?)?, outcome);
        }
        Ok(())
    }
}
