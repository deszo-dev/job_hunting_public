//! Управляемые страницы стенда. Нет клиента Telegram или доступа к сессии.
use super::metrics::Stage;
use serde::Deserialize;
use std::{cell::Cell, collections::BTreeMap};
use telegram_application::{
    Error,
    load::{Attachment, CHUNK, HistoryEntry, Message, Source},
    registry::{ChannelResolver, LookupResult},
};
use telegram_domain::{
    load::Document,
    registry::{ChannelId, ResolvedChannel, Username},
};

#[derive(Deserialize)]
struct Sample {
    id: i64,
    name: String,
    #[serde(default)]
    mime: String,
    size: u64,
    actual: Option<u64>,
}
impl Sample {
    fn attachment(&self) -> Attachment {
        let actual = self.actual.unwrap_or(self.size);
        Attachment::File {
            document: Document {
                id: self.id,
                name: self.name.clone(),
                mime: self.mime.clone(),
                size: self.size,
            },
            read: Box::new(move |index| {
                Box::pin(async move {
                    let _timer = Stage::File.start();
                    let remaining = actual.saturating_sub(index as u64 * CHUNK as u64);
                    Ok(vec![42; remaining.min(CHUNK as u64) as usize])
                })
            }),
        }
    }
}

type FixtureRow = (i32, Option<i64>, Option<String>);

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Fixture {
    names: BTreeMap<String, Option<i64>>,
    channels: BTreeMap<i64, Vec<FixtureRow>>,
    documents: BTreeMap<i64, BTreeMap<i32, Sample>>,
    denied: Vec<i64>,
    pause_before: Option<i64>,
    #[serde(skip)]
    fault: Cell<Option<Error>>,
}
impl Fixture {
    pub fn new(scenario: &str, data: Option<&str>) -> Result<Self, Error> {
        let fixture: Self =
            serde_json::from_str(data.unwrap_or("{}")).map_err(|_| Error::Configuration)?;
        fixture.fault.set(match scenario {
            "normal" => None,
            "flood" => Some(Error::FloodWait(Some(60))),
            "network" => Some(Error::Rpc),
            "revoked" => Some(Error::SessionInvalid),
            _ => return Err(Error::Configuration),
        });
        Ok(fixture)
    }
}
impl ChannelResolver for Fixture {
    async fn resolve_username(&self, name: &Username) -> Result<LookupResult, Error> {
        let _timer = Stage::Username.start();
        match self
            .names
            .get(name.as_str())
            .copied()
            .flatten()
            .and_then(ChannelId::new)
        {
            Some(id) => Ok(channel(id)),
            None => Ok(LookupResult::NotFound),
        }
    }
    async fn resolve_channel_id(&self, channel_id: ChannelId) -> Result<LookupResult, Error> {
        let _timer = Stage::Channel.start();
        Ok(channel(channel_id))
    }
}
fn channel(channel_id: ChannelId) -> LookupResult {
    LookupResult::Channel(ResolvedChannel {
        channel_id,
        title: None,
        canonical_username: None,
        active_usernames: vec![],
    })
}
impl Source for Fixture {
    async fn has_peer(&self, _: ChannelId) -> Result<bool, Error> {
        Ok(true)
    }
    fn now(&self) -> i64 {
        2_000_000_000
    }
    async fn page(
        &self,
        id: ChannelId,
        before: Option<i64>,
        lower: Option<i32>,
    ) -> Result<Vec<HistoryEntry>, Error> {
        let _timer = Stage::History.start();
        if let Some(err) = self.fault.get() {
            if matches!(err, Error::FloodWait(_)) {
                self.fault.set(None)
            }
            return Err(err);
        }
        if self.denied.contains(&id.as_i64()) {
            return Err(Error::ChannelUnavailable);
        }
        if before.is_some() && before == self.pause_before {
            std::future::pending::<()>().await
        }
        let rows = self.channels.get(&id.as_i64()).into_iter().flatten();
        let range = rows.filter(|(mid, _, _)| {
            before.is_none_or(|b| i64::from(*mid) < b) && lower.is_none_or(|l| *mid > l)
        });
        range
            .take(100)
            .map(|(mid, date, text)| {
                let Some(date) = date else {
                    return match text {
                        None => Ok(HistoryEntry::Empty(*mid)),
                        Some(_) => Err(Error::Input),
                    };
                };
                let sample = self
                    .documents
                    .get(&id.as_i64())
                    .and_then(|docs| docs.get(mid));
                let body = text.as_ref().map(|text| {
                    let _json_timer = Stage::SyntheticJson.start();
                    let mut value = serde_json::json!({
                        "format_version":1,
                        "message":{"id":mid,"text":text,"date":date}
                    });
                    if let Some(doc) = sample {
                        value["message"]["document"] = serde_json::json!({
                            "id":doc.id, "name":doc.name, "mime":doc.mime, "size":doc.size
                        });
                    }
                    value.to_string().into_bytes()
                });
                Ok(HistoryEntry::Present(Message {
                    attachment: sample.map(Sample::attachment),
                    id: *mid,
                    date: *date,
                    edit_date: None,
                    body,
                }))
            })
            .collect()
    }
}
