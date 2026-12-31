//! Подпись живёт только в памяти на время PUT. Ошибки HTTP не форматируем.
use super::metrics::Stage;
use super::{originals::valid, postgres::Store, read_rpc::wait_connected};
use async_nats::Client;
use contracts::{common::v1::ErrorCode, originals::v1::*};
use prost::Message;
use sha2::{Digest, Sha256};
use std::time::{Duration, SystemTime};
use telegram_application::load::{FileError, Transfer, Upload};
use telegram_domain::{load::Document, registry::ChannelId};
use uuid::Uuid;

fn transport(stage: &'static str, error: messaging::Error) -> FileError {
    match error {
        messaging::Error::NoResponders => FileError::StorageUnavailable,
        _ => FileError::Unknown(stage),
    }
}
fn response(
    stage: &'static str,
    error: Option<contracts::common::v1::Error>,
) -> Result<(), FileError> {
    match error.map(|e| e.code()) {
        None => Ok(()),
        Some(ErrorCode::Unavailable | ErrorCode::Internal) => Err(FileError::StorageUnavailable),
        Some(ErrorCode::DeadlineExceeded) => Err(FileError::Unknown(stage)),
        _ => Err(FileError::Rejected(stage)),
    }
}

pub(super) async fn upload(client: &Client, owner: &str, data: &[u8]) -> Result<Upload, FileError> {
    let prepare_timer = Stage::Prepare.start();
    let timer = Stage::Nats.start();
    wait_connected(client).await;
    let reply: PrepareUploadResponse = messaging::request(
        client,
        "rpc.originals.v1.prepare_upload",
        &PrepareUploadRequest {
            original_id: owner.into(),
        },
        None,
    )
    .await
    .map_err(|e| transport("prepare", e))?;
    drop(timer);
    drop(prepare_timer);
    response("prepare", reply.error)?;
    let invalid = FileError::Rejected("prepare");
    let link = reply.put.ok_or(invalid)?;
    if reply.file_id.is_empty()
        || !link
            .headers
            .iter()
            .any(|(k, v)| k.eq_ignore_ascii_case("if-none-match") && v == "*")
    {
        return Err(invalid);
    }
    let deadline = SystemTime::try_from(link.expires_at.ok_or(invalid)?).map_err(|_| invalid)?;
    if deadline <= SystemTime::now() {
        return Err(FileError::Expired);
    }
    let http = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()
        .map_err(|_| FileError::S3Unavailable)?;
    let mut request = http.put(link.url);
    for (name, value) in link.headers {
        request = request.header(name, value);
    }
    let status = Stage::S3
        .time(request.body(data.to_vec()).send())
        .await
        .map_err(|e| {
            if e.is_timeout() {
                FileError::Unknown("upload")
            } else if e.is_connect() {
                FileError::S3Unavailable
            } else if e.is_builder() {
                invalid
            } else {
                FileError::Unknown("upload")
            }
        })?
        .status();
    if file_storage::check_put(status.as_u16()).is_err() {
        return Err(match status.as_u16() {
            403 if SystemTime::now() >= deadline => FileError::Expired,
            500..=599 => FileError::S3Unavailable,
            _ => FileError::Rejected("upload"),
        });
    }
    Ok(Upload {
        file_id: reply.file_id,
        sha256: Sha256::digest(data).to_vec(),
        size: data.len() as u64,
    })
}

async fn send_confirmation(
    client: &Client,
    db: &mut Store,
    id: Uuid,
    document: i64,
    request: &ConfirmAttachmentRequest,
) -> Result<(), FileError> {
    // ST-05: повторяем только ConfirmAttachment с тем же file_id и теми же метаданными.
    let result = match confirm_once(client, request).await {
        Err(FileError::Unknown(_)) => confirm_once(client, request).await,
        other => other,
    };
    if matches!(result, Ok(()) | Err(FileError::Rejected(_))) {
        db.finish_file(id, document, result.is_ok())
            .await
            .map_err(|_| FileError::LocalStorage)?;
    }
    result
}

async fn confirm_once(
    client: &Client,
    request: &ConfirmAttachmentRequest,
) -> Result<(), FileError> {
    let _confirm_timer = Stage::Confirm.start();
    let _timer = Stage::Nats.start();
    wait_connected(client).await;
    let reply: ConfirmAttachmentResponse =
        messaging::request(client, "rpc.originals.v1.confirm_attachment", request, None)
            .await
            .map_err(|e| transport("confirm", e))?;
    response("confirm", reply.error)?;
    if !valid(&reply.attachment_id) {
        return Err(FileError::Unknown("confirm"));
    }
    Ok(())
}

pub(super) async fn resume(
    client: &Client,
    db: &mut Store,
    owner: &str,
    document: i64,
) -> Result<Transfer, FileError> {
    let id = Uuid::parse_str(owner).map_err(|_| FileError::LocalStorage)?;
    let Some(record) = db
        .file(id, document)
        .await
        .map_err(|_| FileError::LocalStorage)?
    else {
        return Ok(Transfer::New);
    };
    let Some(bytes) = record.pending_confirmation else {
        return Ok(Transfer::Confirmed);
    };
    let request =
        ConfirmAttachmentRequest::decode(bytes.as_slice()).map_err(|_| FileError::LocalStorage)?;
    send_confirmation(client, db, id, document, &request).await?;
    Ok(Transfer::Recovered(request.size))
}

pub(super) async fn confirm(
    client: &Client,
    db: &mut Store,
    owner: &str,
    origin: (ChannelId, i32),
    doc: &Document,
    upload: Upload,
) -> Result<(), FileError> {
    let id = Uuid::parse_str(owner).map_err(|_| FileError::LocalStorage)?;
    let request = ConfirmAttachmentRequest {
        original_id: owner.into(),
        file_id: upload.file_id,
        size: upload.size,
        sha256: upload.sha256,
        filename: Some(doc.name.clone()),
        content_type: (!doc.mime.is_empty()).then(|| doc.mime.clone()),
    };
    db.remember_file(id, doc.id, origin, request.encode_to_vec())
        .await
        .map_err(|_| FileError::LocalStorage)?;
    send_confirmation(client, db, id, doc.id, &request).await
}
