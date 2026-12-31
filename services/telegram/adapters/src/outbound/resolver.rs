use super::metrics::Stage;
use grammers_client::{Client, InvocationError, tl};
use grammers_session::{
    Session as _,
    storages::SqliteSession,
    types::{ChannelKind, PeerAuth, PeerId, PeerInfo},
};
use std::sync::Arc;
use telegram_application::{
    Error,
    load::{Attachment, CHUNK, HistoryEntry, Message, Reader, Source},
    registry::{ChannelResolver, LookupResult},
};
use telegram_domain::{
    load::Document,
    registry::{ChannelId, ResolvedChannel, Username},
};

pub struct GrammersResolver {
    client: Client,
    session: Arc<SqliteSession>,
}

impl GrammersResolver {
    pub fn new(client: Client, session: Arc<SqliteSession>) -> Self {
        Self { client, session }
    }
}

pub fn map_resolve_rpc_error(error: InvocationError) -> Result<LookupResult, Error> {
    match error {
        InvocationError::Rpc(r)
            if matches!(
                r.name.as_str(),
                "USERNAME_NOT_OCCUPIED" | "USERNAME_INVALID"
            ) =>
        {
            Ok(LookupResult::NotFound)
        }
        InvocationError::Rpc(r)
            if matches!(
                r.name.as_str(),
                "CHANNEL_PRIVATE" | "CHANNEL_INVALID" | "CHAT_FORBIDDEN"
            ) =>
        {
            Ok(LookupResult::AccessDenied)
        }
        InvocationError::Rpc(r) if r.code == 420 => Err(Error::FloodWait(r.value)),
        InvocationError::Rpc(r)
            if r.code == 401
                || matches!(
                    r.name.as_str(),
                    "AUTH_KEY_DUPLICATED" | "SESSION_REVOKED" | "SESSION_EXPIRED"
                ) =>
        {
            Err(Error::SessionInvalid)
        }
        _ => Err(Error::Rpc),
    }
}

fn classify_chat(chat: &tl::enums::Chat) -> Result<(LookupResult, Option<PeerInfo>), Error> {
    match chat {
        tl::enums::Chat::Channel(ch) => {
            if !ch.broadcast || ch.megagroup || ch.gigagroup {
                return Ok((LookupResult::NotBroadcastChannel, None));
            }
            if ch.restricted {
                return Ok((LookupResult::AccessDenied, None));
            }
            let channel_id = ChannelId::new(ch.id).ok_or(Error::Rpc)?;
            let canonical_username = ch.username.as_deref().and_then(Username::parse);
            let mut active_usernames = Vec::new();
            if let Some(ref usernames) = ch.usernames {
                for item in usernames {
                    let tl::enums::Username::Username(u) = item;
                    if u.active
                        && !u.expired
                        && let Some(parsed) = Username::parse(&u.username)
                        && canonical_username.as_ref() != Some(&parsed)
                        && !active_usernames.contains(&parsed)
                    {
                        active_usernames.push(parsed);
                    }
                }
            }
            let peer_info = PeerInfo::Channel {
                id: ch.id,
                auth: ch.access_hash.filter(|_| !ch.min).map(PeerAuth::from_hash),
                kind: Some(ChannelKind::Broadcast),
            };
            Ok((
                LookupResult::Channel(ResolvedChannel {
                    channel_id,
                    title: Some(ch.title.clone()),
                    canonical_username,
                    active_usernames,
                }),
                Some(peer_info),
            ))
        }
        tl::enums::Chat::ChannelForbidden(_) | tl::enums::Chat::Forbidden(_) => {
            Ok((LookupResult::AccessDenied, None))
        }
        tl::enums::Chat::Empty(_)
        | tl::enums::Chat::Chat(_)
        | tl::enums::Chat::Community(_)
        | tl::enums::Chat::CommunityForbidden(_) => Ok((LookupResult::NotBroadcastChannel, None)),
    }
}

pub fn classify_resolved_peer(
    resolved: &tl::types::contacts::ResolvedPeer,
) -> Result<(LookupResult, Option<PeerInfo>), Error> {
    let tl::enums::Peer::Channel(peer_channel) = &resolved.peer else {
        return Ok((LookupResult::NotBroadcastChannel, None));
    };
    classify_channel_chats(peer_channel.channel_id, &resolved.chats)
}

pub fn classify_channel_chats(
    expected_channel_id: i64,
    chats: &[tl::enums::Chat],
) -> Result<(LookupResult, Option<PeerInfo>), Error> {
    let Some(chat) = chats.iter().find(|c| c.id() == expected_channel_id) else {
        return Ok((LookupResult::NotFound, None));
    };
    classify_chat(chat)
}

impl ChannelResolver for GrammersResolver {
    async fn resolve_username(&self, username: &Username) -> Result<LookupResult, Error> {
        let response = match Stage::Username
            .time(
                self.client
                    .invoke(&tl::functions::contacts::ResolveUsername {
                        username: username.as_str().to_owned(),
                        referer: None,
                    }),
            )
            .await
        {
            Ok(tl::enums::contacts::ResolvedPeer::Peer(peer)) => peer,
            Err(err) => return map_resolve_rpc_error(err),
        };
        let (result, info) = classify_resolved_peer(&response)?;
        if let Some(peer_info) = info
            && peer_info.auth().is_some()
        {
            self.session
                .cache_peer(peer_info)
                .await
                .map_err(|_| Error::Storage)?;
        }
        Ok(result)
    }

    async fn resolve_channel_id(&self, channel_id: ChannelId) -> Result<LookupResult, Error> {
        let Some(peer_id) = PeerId::channel(channel_id.as_i64()) else {
            return Ok(LookupResult::NotFound);
        };
        let Some(peer_ref) = self
            .session
            .peer_ref(peer_id)
            .await
            .map_err(|_| Error::Storage)?
        else {
            return Ok(LookupResult::AccessHashUnavailable);
        };
        let chats = match Stage::Channel
            .time(self.client.invoke(&tl::functions::channels::GetChannels {
                id: vec![tl::enums::InputChannel::Channel(tl::types::InputChannel {
                    channel_id: channel_id.as_i64(),
                    access_hash: peer_ref.auth.hash(),
                })],
            }))
            .await
        {
            Ok(tl::enums::messages::Chats::Chats(c)) => c.chats,
            Ok(tl::enums::messages::Chats::Slice(c)) => c.chats,
            Err(err) => return map_resolve_rpc_error(err),
        };
        let (result, info) = classify_channel_chats(channel_id.as_i64(), &chats)?;
        if let Some(peer_info) = info
            && peer_info.auth().is_some()
        {
            self.session
                .cache_peer(peer_info)
                .await
                .map_err(|_| Error::Storage)?;
        }
        Ok(result)
    }
}

fn document_metadata(media: &tl::types::MessageMediaDocument) -> Option<Document> {
    use tl::enums::DocumentAttribute as Attribute;
    let tl::enums::Document::Document(doc) = media.document.as_ref()? else {
        return None;
    };
    if media.video
        || media.round
        || media.voice
        || doc
            .attributes
            .iter()
            .any(|a| !matches!(a, Attribute::Filename(_) | Attribute::HasStickers))
    {
        return None;
    }
    let name = doc.attributes.iter().find_map(|a| match a {
        Attribute::Filename(a) => Some(a.file_name.clone()),
        _ => None,
    })?;
    Some(Document {
        id: doc.id,
        name,
        mime: doc.mime_type.clone(),
        size: doc.size.try_into().ok()?,
    })
}

fn attachment(
    raw: &tl::enums::Message,
    reader: impl FnOnce(&tl::types::MessageMediaDocument) -> Reader,
) -> Option<Attachment> {
    let tl::enums::Message::Message(m) = raw else {
        return None;
    };
    let media = match m.media.as_ref()? {
        tl::enums::MessageMedia::Empty => return None,
        tl::enums::MessageMedia::Document(media) => media,
        _ => return Some(Attachment::Filtered),
    };
    let Some(document) = document_metadata(media) else {
        return Some(Attachment::Filtered);
    };
    Some(Attachment::File {
        document,
        read: reader(media),
    })
}

fn download(client: &Client, media: &tl::types::MessageMediaDocument) -> Reader {
    let media = grammers_client::media::Document::from_raw_media(media.clone());
    let client = client.clone();
    Box::new(move |index| {
        // Новый итератор на тот же чанк при FLOOD_WAIT или сетевом сбое.
        let mut stream = client
            .iter_download(&media)
            .chunk_size(CHUNK as i32)
            .skip_chunks(index);
        Box::pin(async move {
            match Stage::File.time(stream.next()).await {
                Ok(data) => Ok(data.unwrap_or_default()),
                Err(InvocationError::Rpc(e)) if e.code == 400 => Err(Error::Input),
                Err(error) => Err(super::rpc(error)),
            }
        })
    })
}

fn original(channel: ChannelId, raw: &tl::enums::Message) -> Result<HistoryEntry, Error> {
    let peer = match raw {
        tl::enums::Message::Message(m) => Some(&m.peer_id),
        tl::enums::Message::Service(m) => Some(&m.peer_id),
        tl::enums::Message::Empty(m) => m.peer_id.as_ref(),
    };
    if let Some(peer) = peer
        && !matches!(peer, tl::enums::Peer::Channel(p) if p.channel_id == channel.as_i64())
    {
        return Err(Error::Input);
    }
    #[derive(serde::Serialize)]
    struct Body<'a> {
        format_version: u8,
        message: &'a tl::enums::Message,
    }
    let (date, edit_date, body) = match raw {
        tl::enums::Message::Message(m) => (
            m.date,
            m.edit_date,
            Some(
                serde_json::to_vec(&Body {
                    format_version: 1,
                    message: raw,
                })
                .map_err(|_| Error::Input)?,
            ),
        ),
        tl::enums::Message::Service(m) => (m.date, None, None),
        tl::enums::Message::Empty(m) => return Ok(HistoryEntry::Empty(m.id)),
    };
    Ok(HistoryEntry::Present(Message {
        attachment: None,
        id: raw.id(),
        date: i64::from(date),
        edit_date: edit_date.map(i64::from),
        body,
    }))
}

impl Source for GrammersResolver {
    async fn has_peer(&self, id: ChannelId) -> Result<bool, Error> {
        let Some(peer_id) = PeerId::channel(id.as_i64()) else {
            return Ok(false);
        };
        self.session
            .peer_ref(peer_id)
            .await
            .map(|peer| peer.is_some())
            .map_err(|_| Error::Storage)
    }

    fn now(&self) -> i64 {
        chrono::Utc::now().timestamp()
    }
    async fn page(
        &self,
        id: ChannelId,
        before: Option<i64>,
        lower: Option<i32>,
    ) -> Result<Vec<HistoryEntry>, Error> {
        use tl::enums::messages::Messages;
        let peer = self
            .session
            .peer_ref(PeerId::channel(id.as_i64()).ok_or(Error::ChannelUnavailable)?)
            .await
            .map_err(|_| Error::Storage)?
            .ok_or(Error::ChannelUnavailable)?;
        let request = tl::functions::messages::GetHistory {
            peer: tl::enums::InputPeer::Channel(tl::types::InputPeerChannel {
                channel_id: id.as_i64(),
                access_hash: peer.auth.hash(),
            }),
            offset_id: before.and_then(|b| i32::try_from(b).ok()).unwrap_or(0),
            offset_date: 0,
            add_offset: 0,
            limit: 100,
            max_id: 0,
            min_id: lower.unwrap_or(0),
            hash: 0,
        };
        let rows = match Stage::History
            .time(self.client.invoke(&request))
            .await
            .map_err(super::rpc)?
        {
            Messages::Messages(v) => v.messages,
            Messages::Slice(v) => v.messages,
            Messages::ChannelMessages(v) => v.messages,
            Messages::NotModified(_) => return Err(Error::Rpc),
        };
        rows.iter()
            .map(|raw| {
                let mut entry = original(id, raw)?;
                if let HistoryEntry::Present(row) = &mut entry {
                    row.attachment = attachment(raw, |media| download(&self.client, media));
                }
                Ok(entry)
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use grammers_client::sender::RpcError;
    use grammers_session::types::{ChannelKind, PeerAuth};
    use telegram_domain::registry::ResolvedChannel;

    fn sample_channel(
        id: i64,
        broadcast: bool,
        megagroup: bool,
        restricted: bool,
    ) -> tl::types::Channel {
        tl::types::Channel {
            creator: false,
            left: false,
            broadcast,
            verified: false,
            megagroup,
            restricted,
            signatures: false,
            min: false,
            scam: false,
            has_link: false,
            has_geo: false,
            slowmode_enabled: false,
            call_active: false,
            call_not_empty: false,
            fake: false,
            gigagroup: false,
            noforwards: false,
            join_request: false,
            forum: false,
            stories_hidden: false,
            stories_hidden_min: false,
            stories_unavailable: true,
            signature_profiles: false,
            autotranslation: false,
            broadcast_messages_allowed: false,
            monoforum: false,
            join_to_send: false,
            id,
            access_hash: Some(777),
            title: "Synthetic Channel".into(),
            username: Some("SynthMain".into()),
            photo: tl::enums::ChatPhoto::Empty,
            date: 1_700_000_000,
            restriction_reason: None,
            admin_rights: None,
            banned_rights: None,
            default_banned_rights: None,
            participants_count: None,
            usernames: Some(vec![
                tl::enums::Username::Username(tl::types::Username {
                    editable: false,
                    active: true,
                    deletable: false,
                    expired: false,
                    username: "SynthAlias".into(),
                }),
                tl::enums::Username::Username(tl::types::Username {
                    editable: false,
                    active: false,
                    deletable: false,
                    expired: false,
                    username: "InactiveAlias".into(),
                }),
                tl::enums::Username::Username(tl::types::Username {
                    editable: false,
                    active: true,
                    deletable: false,
                    expired: true,
                    username: "ExpiredAlias".into(),
                }),
            ]),
            stories_max_id: None,
            color: None,
            profile_color: None,
            emoji_status: None,
            level: None,
            subscription_until_date: None,
            bot_verification_icon: None,
            send_paid_messages_stars: None,
            forum_tabs: false,
            in_news: false,
            forum_sidebar: false,
            linked_monoforum_id: None,
            linked_community_id: None,
            pinned_msg_id: None,
        }
    }

    fn rpc_err(code: i32, message: &str) -> InvocationError {
        InvocationError::Rpc(RpcError::from(tl::types::RpcError {
            error_code: code,
            error_message: message.into(),
        }))
    }

    #[test]
    fn maps_rpc_errors_without_retrying_or_hiding_flood_wait() {
        for name in ["USERNAME_NOT_OCCUPIED", "USERNAME_INVALID"] {
            assert_eq!(
                map_resolve_rpc_error(rpc_err(400, name)),
                Ok(LookupResult::NotFound)
            );
        }
        for name in ["CHANNEL_PRIVATE", "CHANNEL_INVALID", "CHAT_FORBIDDEN"] {
            assert_eq!(
                map_resolve_rpc_error(rpc_err(400, name)),
                Ok(LookupResult::AccessDenied)
            );
        }
        assert_eq!(
            map_resolve_rpc_error(rpc_err(420, "FLOOD_WAIT_60")),
            Err(Error::FloodWait(Some(60)))
        );
        for name in ["SESSION_REVOKED", "SESSION_EXPIRED", "AUTH_KEY_DUPLICATED"] {
            assert_eq!(
                map_resolve_rpc_error(rpc_err(401, name)),
                Err(Error::SessionInvalid)
            );
        }
    }

    #[test]
    fn classifies_broadcast_megagroup_forbidden_and_non_channel_peers() {
        let broadcast = sample_channel(1001, true, false, false);
        let resolved_ok = tl::types::contacts::ResolvedPeer {
            peer: tl::enums::Peer::Channel(tl::types::PeerChannel { channel_id: 1001 }),
            chats: vec![tl::enums::Chat::Channel(broadcast)],
            users: vec![],
        };
        let (result, info) = match classify_resolved_peer(&resolved_ok) {
            Ok(v) => v,
            Err(e) => panic!("unexpected err: {e:?}"),
        };
        let Some(expected_id) = ChannelId::new(1001) else {
            panic!("bad cid");
        };
        let Some(main_u) = Username::parse("SynthMain") else {
            panic!("bad username");
        };
        let Some(alias_u) = Username::parse("SynthAlias") else {
            panic!("bad alias");
        };
        assert_eq!(
            result,
            LookupResult::Channel(ResolvedChannel {
                channel_id: expected_id,
                title: Some("Synthetic Channel".into()),
                canonical_username: Some(main_u),
                active_usernames: vec![alias_u],
            })
        );
        assert!(matches!(
            info,
            Some(PeerInfo::Channel {
                id: 1001,
                auth: Some(_),
                kind: Some(ChannelKind::Broadcast),
            })
        ));

        let megagroup = tl::types::contacts::ResolvedPeer {
            peer: tl::enums::Peer::Channel(tl::types::PeerChannel { channel_id: 1002 }),
            chats: vec![tl::enums::Chat::Channel(sample_channel(
                1002, false, true, false,
            ))],
            users: vec![],
        };
        assert_eq!(
            classify_resolved_peer(&megagroup).map(|(r, _)| r),
            Ok(LookupResult::NotBroadcastChannel)
        );

        let restricted = tl::types::contacts::ResolvedPeer {
            peer: tl::enums::Peer::Channel(tl::types::PeerChannel { channel_id: 1003 }),
            chats: vec![tl::enums::Chat::Channel(sample_channel(
                1003, true, false, true,
            ))],
            users: vec![],
        };
        assert_eq!(
            classify_resolved_peer(&restricted).map(|(r, _)| r),
            Ok(LookupResult::AccessDenied)
        );

        let forbidden = tl::types::contacts::ResolvedPeer {
            peer: tl::enums::Peer::Channel(tl::types::PeerChannel { channel_id: 1004 }),
            chats: vec![tl::enums::Chat::ChannelForbidden(
                tl::types::ChannelForbidden {
                    broadcast: true,
                    megagroup: false,
                    monoforum: false,
                    id: 1004,
                    access_hash: 888,
                    title: "Private".into(),
                    until_date: None,
                },
            )],
            users: vec![],
        };
        assert_eq!(
            classify_resolved_peer(&forbidden).map(|(r, _)| r),
            Ok(LookupResult::AccessDenied)
        );

        let user_peer = tl::types::contacts::ResolvedPeer {
            peer: tl::enums::Peer::User(tl::types::PeerUser { user_id: 42 }),
            chats: vec![],
            users: vec![],
        };
        assert_eq!(
            classify_resolved_peer(&user_peer).map(|(r, _)| r),
            Ok(LookupResult::NotBroadcastChannel)
        );

        let mismatched = classify_channel_chats(
            1001,
            &[tl::enums::Chat::Channel(sample_channel(
                2002, true, false, false,
            ))],
        );
        assert_eq!(mismatched.map(|(r, _)| r), Ok(LookupResult::NotFound));
    }

    #[tokio::test]
    async fn sqlite_session_caches_peer_ref_by_channel_id() -> Result<(), Box<dyn std::error::Error>>
    {
        struct TempDir(std::path::PathBuf);
        impl Drop for TempDir {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }

        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let dir = TempDir(
            std::env::temp_dir().join(format!("tg57-session-{}-{nanos}", std::process::id())),
        );
        std::fs::create_dir(&dir.0)?;
        let db = dir.0.join("test.session");
        let session = SqliteSession::open(&db).await?;
        let Some(known_peer) = PeerId::channel(1001) else {
            panic!("bad peer id");
        };
        let Some(missing_peer) = PeerId::channel(9999) else {
            panic!("bad peer id");
        };
        session
            .cache_peer(PeerInfo::Channel {
                id: 1001,
                auth: Some(PeerAuth::from_hash(777)),
                kind: Some(ChannelKind::Broadcast),
            })
            .await?;
        assert_eq!(
            session.peer_ref(known_peer).await?.map(|r| r.auth.hash()),
            Some(777)
        );
        assert!(session.peer_ref(missing_peer).await?.is_none());
        drop(session);
        Ok(())
    }
}

#[cfg(test)]
mod history_tests {
    use super::*;
    use tl::{Deserializable, Serializable};
    fn sample_document() -> tl::types::MessageMediaDocument {
        tl::types::MessageMediaDocument {
            nopremium: false,
            spoiler: false,
            video: false,
            round: false,
            voice: false,
            document: Some(tl::enums::Document::Document(tl::types::Document {
                id: 17,
                access_hash: 1,
                file_reference: vec![],
                date: 1,
                mime_type: "text/plain".into(),
                size: 3,
                thumbs: None,
                video_thumbs: None,
                dc_id: 1,
                attributes: vec![tl::enums::DocumentAttribute::Filename(
                    tl::types::DocumentAttributeFilename {
                        file_name: "notes.txt".into(),
                    },
                )],
            })),
            alt_documents: None,
            video_cover: None,
            video_timestamp: None,
            ttl_seconds: None,
        }
    }

    #[test]
    fn extract_document_without_network() -> Result<(), Error> {
        let mut media = sample_document();
        let doc = document_metadata(&media).ok_or(Error::Input)?;
        assert_eq!(
            (doc.id, doc.size, doc.name.as_str(), doc.mime.as_str()),
            (17, 3, "notes.txt", "text/plain")
        );
        media.video = true;
        assert!(document_metadata(&media).is_none());
        Ok(())
    }

    #[test]
    fn empty_id_accepts_absent_or_matching_peer_only() -> Result<(), Error> {
        let channel = ChannelId::new(1001).ok_or(Error::Input)?;
        let empty =
            |peer_id| tl::enums::Message::Empty(tl::types::MessageEmpty { id: 41, peer_id });
        let peer = |channel_id| {
            Some(tl::enums::Peer::Channel(tl::types::PeerChannel {
                channel_id,
            }))
        };
        for raw in [empty(None), empty(peer(1001))] {
            assert!(matches!(original(channel, &raw)?, HistoryEntry::Empty(41)));
        }
        assert!(matches!(
            original(channel, &empty(peer(2002))),
            Err(Error::Input)
        ));
        Ok(())
    }
    fn sample_message() -> Result<tl::types::Message, Error> {
        let mut bytes = Vec::new();
        for value in [16384i32, 0, 42] {
            value.serialize(&mut |part| bytes.extend_from_slice(part));
        }
        tl::enums::Peer::Channel(tl::types::PeerChannel { channel_id: 1001 })
            .serialize(&mut |part| bytes.extend_from_slice(part));
        123i32.serialize(&mut |part| bytes.extend_from_slice(part));
        "  Текст\n"
            .to_string()
            .serialize(&mut |part| bytes.extend_from_slice(part));
        tl::types::Message::from_bytes(&bytes).map_err(|_| Error::Input)
    }

    #[test]
    fn distinguishes_filtered_media_from_absent_without_downloading() -> Result<(), Error> {
        use tl::enums::MessageMedia as Media;
        let channel = ChannelId::new(1001).ok_or(Error::Input)?;
        let photo = Media::Photo(tl::types::MessageMediaPhoto {
            spoiler: false,
            live_photo: false,
            photo: Some(tl::enums::Photo::Empty(tl::types::PhotoEmpty { id: 99 })),
            ttl_seconds: None,
            video: None,
        });
        let mut voice = sample_document();
        voice.voice = true;
        let mut video = sample_document();
        video.video = true;
        for (media, present, eligible) in [
            (None, false, false),
            (Some(Media::Empty), false, false),
            (Some(photo), true, false),
            (Some(Media::Document(voice)), true, false),
            (Some(Media::Document(video)), true, false),
            (Some(Media::Document(sample_document())), true, true),
        ] {
            let mut message = sample_message()?;
            message.media = media;
            let raw = tl::enums::Message::Message(message);
            let mut reader_created = false;
            let file = attachment(&raw, |_| {
                reader_created = true;
                Box::new(|_| unreachable!())
            });
            assert_eq!(file.is_some(), present);
            assert_eq!(reader_created, eligible);
            assert_eq!(
                matches!(file, Some(Attachment::Filtered)),
                present && !eligible
            );
            let HistoryEntry::Present(row) = original(channel, &raw)? else {
                return Err(Error::Input);
            };
            let json: serde_json::Value =
                serde_json::from_slice(&row.body.ok_or(Error::Input)?).map_err(|_| Error::Input)?;
            assert_eq!(
                json["message"],
                serde_json::to_value(&raw).map_err(|_| Error::Input)?
            );
        }
        Ok(())
    }

    #[test]
    fn full_message_is_stable_and_bound_to_the_requested_peer() -> Result<(), Error> {
        let mut message = sample_message()?;
        message.grouped_id = Some(987);
        message.edit_date = Some(456);
        message.views = Some(0);
        message.entities = Some(vec![tl::enums::MessageEntity::Bold(
            tl::types::MessageEntityBold {
                offset: 2,
                length: 5,
            },
        )]);
        message.media = Some(tl::enums::MessageMedia::Empty);
        let raw = tl::enums::Message::Message(message);
        let channel = ChannelId::new(1001).ok_or(Error::Input)?;
        let HistoryEntry::Present(row) = original(channel, &raw)? else {
            return Err(Error::Input);
        };
        let HistoryEntry::Present(repeated) = original(channel, &raw)? else {
            return Err(Error::Input);
        };
        assert_eq!((row.id, row.date, row.edit_date), (42, 123, Some(456)));
        let body = row.body.ok_or(Error::Input)?;
        assert_eq!(Some(&body), repeated.body.as_ref());
        let mut v: serde_json::Value = serde_json::from_slice(&body).map_err(|_| Error::Input)?;
        assert_eq!(v["format_version"], 1);
        let restored: tl::enums::Message =
            serde_json::from_value(v["message"].take()).map_err(|_| Error::Input)?;
        assert_eq!(restored, raw);
        assert!(matches!(
            original(ChannelId::new(2002).ok_or(Error::Input)?, &raw),
            Err(Error::Input)
        ));
        Ok(())
    }
}
