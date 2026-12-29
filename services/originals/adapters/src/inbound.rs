use async_nats::{Client, Message};
use chrono::{DateTime, Utc};
use contracts::{
    common::v1::{Error, ErrorCode},
    originals::v1::*,
};
use futures_util::{StreamExt, stream};
use originals_application::attachments::{self, Attachments, Confirmation, Link, Links};
use originals_application::summary::Summarize;
use originals_application::{self as app, Failure, Storage};
use originals_domain::{AttachmentId, OriginalId};
use originals_domain::{Key, Original, Outcome};

fn key(raw: Option<OriginalKey>) -> Result<Key, Failure> {
    let k = raw.ok_or(Failure::Invalid)?;
    let key = Key::new(
        &k.platform,
        &k.source,
        k.external_id.as_deref(),
        k.url.as_deref(),
    )
    .ok_or(Failure::Invalid)?;
    if let Some(s) = &key.url {
        let u = url::Url::parse(s).map_err(|_| Failure::Invalid)?;
        if !matches!(u.scheme(), "http" | "https")
            || !u.username().is_empty()
            || u.password().is_some()
        {
            return Err(Failure::Invalid);
        }
    }
    Ok(key)
}
fn date(raw: prost_types::Timestamp) -> Result<DateTime<Utc>, Failure> {
    if !(-62135596800..=253402300799).contains(&raw.seconds)
        || !(0..1_000_000_000).contains(&raw.nanos)
    {
        return Err(Failure::Invalid);
    }
    DateTime::from_timestamp(raw.seconds, raw.nanos as u32).ok_or(Failure::Invalid)
}
fn error(f: Failure) -> Error {
    let code = match f {
        Failure::Invalid => ErrorCode::InvalidArgument,
        Failure::Missing => ErrorCode::NotFound,
        Failure::Conflict => ErrorCode::AlreadyExists,
        Failure::Unavailable => ErrorCode::Unavailable,
    };
    Error {
        code: code as i32,
        message: code.as_str_name().into(),
    }
}
fn valid(msg: &Message) -> Result<&[u8], Failure> {
    messaging::MessageId::from_headers(msg.headers.as_ref()).map_err(|_| Failure::Invalid)?;
    Ok(&msg.payload)
}
async fn put(store: &impl Storage, msg: &Message) -> Result<PutResponse, Failure> {
    let p: PutRequest = messaging::decode(valid(msg)?).map_err(|_| Failure::Invalid)?;
    let key = key(p.key)?;
    if key.platform == "telegram" {
        let json: serde_json::Value =
            serde_json::from_slice(&p.content).map_err(|_| Failure::Invalid)?;
        if p.r#type != "message"
            || p.content_type != "application/json"
            || json["format_version"].as_u64().unwrap_or(0) == 0
        {
            return Err(Failure::Invalid);
        }
    }
    let (id, status) = app::put(
        store,
        Original {
            key,
            kind: p.r#type,
            content_type: p.content_type,
            content: p.content,
            published_at: p.published_at.map(date).transpose()?,
            source_updated_at: p.source_updated_at.map(date).transpose()?,
        },
    )
    .await?;
    let outcome = match status {
        Outcome::Created => PutOutcome::Created,
        Outcome::Unchanged => PutOutcome::Unchanged,
        Outcome::Updated => PutOutcome::Updated,
    };
    Ok(PutResponse {
        original_id: id.0.to_string(),
        outcome: outcome as i32,
        error: None,
    })
}
async fn check(store: &impl Storage, msg: &Message) -> Result<CheckResponse, Failure> {
    let p: CheckRequest = messaging::decode(valid(msg)?).map_err(|_| Failure::Invalid)?;
    let (id, hash_matches) = app::check(store, key(p.key)?, p.sha256).await?;
    Ok(CheckResponse {
        original_id: id.0.to_string(),
        hash_matches,
        error: None,
    })
}
async fn summary(store: &impl Summarize, msg: &Message) -> Result<GetSummaryResponse, Failure> {
    let _: GetSummaryRequest = messaging::decode(valid(msg)?).map_err(|_| Failure::Invalid)?;
    let totals = store.summary().await?;
    Ok(GetSummaryResponse {
        sources: totals.sources,
        originals: totals.originals,
        content_bytes: totals.content_bytes,
        updates: totals.updates,
        attachments: totals.attachments,
        attachment_bytes: totals.attachment_bytes,
        error: None,
    })
}
fn signed(link: Link) -> SignedLink {
    SignedLink {
        url: link.url,
        headers: link.headers,
        expires_at: Some(prost_types::Timestamp {
            seconds: link.expires_at.timestamp(),
            nanos: 0,
        }),
    }
}

fn uuid(id: &str) -> Result<uuid::Uuid, Failure> {
    id.parse().map_err(|_| Failure::Invalid)
}

async fn prepare(
    store: &impl Attachments,
    files: Option<&impl Links>,
    msg: &Message,
) -> Result<PrepareUploadResponse, Failure> {
    let req: PrepareUploadRequest = messaging::decode(valid(msg)?).map_err(|_| Failure::Invalid)?;
    let owner = OriginalId(uuid(&req.original_id)?);
    let (file_id, link) =
        attachments::prepare(store, files.ok_or(Failure::Unavailable)?, owner).await?;
    Ok(PrepareUploadResponse {
        file_id,
        put: Some(signed(link)),
        error: None,
    })
}

async fn confirm(
    store: &impl Attachments,
    msg: &Message,
) -> Result<ConfirmAttachmentResponse, Failure> {
    let req: ConfirmAttachmentRequest =
        messaging::decode(valid(msg)?).map_err(|_| Failure::Invalid)?;
    let item = Confirmation::new(
        OriginalId(uuid(&req.original_id)?),
        &req.file_id,
        req.size,
        req.sha256,
        req.filename,
        req.content_type,
    )?;
    let id = store.confirm(item).await?;
    Ok(ConfirmAttachmentResponse {
        attachment_id: id.0.to_string(),
        error: None,
    })
}

async fn attachment(
    store: &impl Attachments,
    files: Option<&impl Links>,
    msg: &Message,
) -> Result<GetAttachmentResponse, Failure> {
    let req: GetAttachmentRequest = messaging::decode(valid(msg)?).map_err(|_| Failure::Invalid)?;
    let id = AttachmentId(uuid(&req.attachment_id)?);
    let link = attachments::get(store, files.ok_or(Failure::Unavailable)?, id).await?;
    Ok(GetAttachmentResponse {
        get: Some(signed(link)),
        error: None,
    })
}

const PREPARE: &str = "rpc.originals.v1.prepare_upload";
const CONFIRM: &str = "rpc.originals.v1.confirm_attachment";
const GET: &str = "rpc.originals.v1.get_attachment";
const SUMMARY: &str = "rpc.originals.v1.get_summary";
const PUT: &str = "rpc.originals.v1.put";
const CHECK: &str = "rpc.originals.v1.check";
pub async fn serve(
    client: &Client,
    store: &(impl Storage + Summarize + Attachments),
    files: Option<&impl Links>,
    stop: impl Future<Output = ()>,
) -> Result<(), messaging::Error> {
    let mut inputs = Vec::new();
    for subject in [PUT, CHECK, SUMMARY, PREPARE, CONFIRM, GET] {
        inputs.push(
            client
                .queue_subscribe(subject, "originals".into())
                .await
                .map_err(|_| messaging::Error::Transport("subscribe"))?,
        );
    }
    stream::select_all(inputs)
        .take_until(stop)
        .for_each_concurrent(16, |msg| async move {
            let Some(reply) = msg.reply.clone() else {
                return;
            };
            let sent = match msg.subject.as_str() {
                PUT => {
                    let response = put(store, &msg).await.unwrap_or_else(|f| PutResponse {
                        error: Some(error(f)),
                        ..Default::default()
                    });
                    messaging::reply(client, reply, &response).await
                }
                CHECK => {
                    let response = check(store, &msg).await.unwrap_or_else(|f| CheckResponse {
                        error: Some(error(f)),
                        ..Default::default()
                    });
                    messaging::reply(client, reply, &response).await
                }
                SUMMARY => {
                    let response =
                        summary(store, &msg)
                            .await
                            .unwrap_or_else(|f| GetSummaryResponse {
                                error: Some(error(f)),
                                ..Default::default()
                            });
                    messaging::reply(client, reply, &response).await
                }
                PREPARE => {
                    let response = prepare(store, files, &msg).await.unwrap_or_else(|f| {
                        PrepareUploadResponse {
                            error: Some(error(f)),
                            ..Default::default()
                        }
                    });
                    messaging::reply(client, reply, &response).await
                }
                CONFIRM => {
                    let response =
                        confirm(store, &msg)
                            .await
                            .unwrap_or_else(|f| ConfirmAttachmentResponse {
                                error: Some(error(f)),
                                ..Default::default()
                            });
                    messaging::reply(client, reply, &response).await
                }
                GET => {
                    let response = attachment(store, files, &msg).await.unwrap_or_else(|f| {
                        GetAttachmentResponse {
                            error: Some(error(f)),
                            ..Default::default()
                        }
                    });
                    messaging::reply(client, reply, &response).await
                }
                _ => return,
            };
            if sent.is_err() {
                tracing::warn!("originals_reply_failed")
            }
        })
        .await;
    Ok(())
}
