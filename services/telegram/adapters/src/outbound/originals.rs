use super::metrics::Stage;
use super::read_rpc;
use async_nats::Client;
use contracts::{common::v1::ErrorCode, originals::v1::*};
use prost_types::Timestamp;
use sha2::{Digest, Sha256};
use telegram_application::load::Message;
use telegram_domain::{load::Write, registry::ChannelId};
use uuid::Uuid;

pub(super) fn valid(id: &str) -> bool {
    Uuid::parse_str(id).is_ok_and(|v| !v.is_nil() && v.to_string() == id)
}

pub(super) async fn put(client: &Client, id: ChannelId, row: &Message) -> (Write, Option<String>) {
    let Some(body) = &row.body else {
        return (Write::Service, None);
    };
    let key = OriginalKey {
        platform: "telegram".into(),
        source: id.as_source_id(),
        external_id: Some(row.id.to_string()),
        url: None,
    };
    let stamp = |seconds| Timestamp { seconds, nanos: 0 };
    let request = PutRequest {
        key: Some(key),
        r#type: "message".into(),
        content_type: "application/json".into(),
        published_at: Some(stamp(row.date)),
        source_updated_at: row.edit_date.map(stamp),
        content: body.clone(),
    };
    let put_timer = Stage::Put.start();
    let timer = Stage::Nats.start();
    read_rpc::wait_connected(client).await;
    let reply: Result<PutResponse, _> =
        messaging::request(client, "rpc.originals.v1.put", &request, None).await;
    drop(timer);
    drop(put_timer);
    match reply {
        Ok(r) if r.error.is_some() => match r.error.map(|e| e.code()) {
            Some(ErrorCode::InvalidArgument | ErrorCode::AlreadyExists) => {
                return (Write::Rejected, None);
            }
            Some(ErrorCode::DeadlineExceeded) => {}
            _ => return (Write::Unavailable, None),
        },
        Ok(r) if valid(&r.original_id) => match r.outcome() {
            PutOutcome::Created => return (Write::Created, Some(r.original_id)),
            PutOutcome::Updated => return (Write::Updated, Some(r.original_id)),
            PutOutcome::Unchanged => return (Write::Unchanged, Some(r.original_id)),
            PutOutcome::Unspecified => {}
        },
        Err(messaging::Error::NoResponders) => return (Write::Unavailable, None),
        _ => {}
    }
    // Ответ потерян или непригоден. Сверка доказывает наличие, а не тип записи.
    let _check_timer = Stage::Check.start();
    let check = CheckRequest {
        key: request.key,
        sha256: Sha256::digest(&request.content).to_vec(),
    };
    let reply: Result<CheckResponse, _> =
        read_rpc::request(client, "rpc.originals.v1.check", &check).await;
    match reply {
        Ok(r) if r.error.is_none() && r.hash_matches && valid(&r.original_id) => {
            (Write::Verified, Some(r.original_id))
        }
        Ok(r)
            if r.error.as_ref().is_some_and(|e| {
                matches!(e.code(), ErrorCode::Unavailable | ErrorCode::Internal)
            }) =>
        {
            (Write::Unavailable, None)
        }
        Err(messaging::Error::NoResponders | messaging::Error::Transport(_)) => {
            (Write::Unavailable, None)
        }
        _ => (Write::Unconfirmed, None),
    }
}
