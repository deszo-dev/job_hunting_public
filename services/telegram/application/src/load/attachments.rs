use super::*;
use std::pin::Pin;
use telegram_domain::load::{Document, MAX_BYTES, allowed};

pub const CHUNK: usize = 512 * 1024;
type Chunk = Pin<Box<dyn Future<Output = Result<Vec<u8>, Error>>>>;

pub type Reader = Box<dyn Fn(i32) -> Chunk>;

/// Не сохраняем указатель на медиа ни в журнале, ни в сообщениях RPC.
pub enum Attachment {
    Filtered,
    File { document: Document, read: Reader },
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum FileError {
    Expired,
    Rejected(&'static str),
    Unknown(&'static str),
    StorageUnavailable,
    S3Unavailable,
    LocalStorage,
}

pub struct PendingFile {
    pub owner: String,
    pub document: i64,
    pub mid: i32,
}

pub struct Upload {
    pub file_id: String,
    pub sha256: Vec<u8>,
    pub size: u64,
}

pub enum Transfer {
    New,
    Confirmed,
    Recovered(u64),
}

pub(super) async fn refresh_expired<T>(
    attempt: impl AsyncFn() -> Result<T, FileError>,
) -> Result<T, FileError> {
    match attempt().await {
        Err(FileError::Expired) => attempt().await,
        other => other,
    }
}

impl<P: Executor> Job<'_, P> {
    // Позиция канала может быть уже за сообщением с потерянным ответом.
    pub(super) async fn reconcile(&mut self, index: usize) -> Result<(), Error> {
        let source = self.progress.units[index].source.ok_or(Error::Input)?;
        for file in self.port.pending_files(source).await? {
            self.tick().await?;
            let result = match self.port.resume_file(&file.owner, file.document).await {
                Ok(Transfer::Recovered(size)) => Ok(size),
                Ok(Transfer::Confirmed) => continue,
                Ok(Transfer::New) => return Err(Error::Storage),
                Err(error) => Err(error),
            };
            // При прерывании до записи позиции та же страница придёт ещё раз.
            self.reconciled.insert((file.owner, file.document));
            self.record_file(index, file.mid, result)?;
            self.changed = true;
        }
        Ok(())
    }

    pub(super) async fn attach(
        &mut self,
        index: usize,
        mid: i32,
        owner: &str,
        file: Attachment,
    ) -> Result<(), Error> {
        let (doc, read) = match file {
            Attachment::File { document, read }
                if allowed(&document.name, &document.mime, document.size) =>
            {
                (document, read)
            }
            _ => {
                self.progress.units[index].counts.attachments_filtered += 1;
                return Ok(());
            }
        };
        if self.attachments_mode == AttachmentsMode::Skip {
            self.progress.units[index].counts.attachments_skipped += 1;
            return Ok(());
        }
        if self.reconciled.contains(&(owner.to_owned(), doc.id)) {
            return Ok(());
        }
        let origin = (self.progress.units[index].source.ok_or(Error::Input)?, mid);
        let result = match self.port.resume_file(owner, doc.id).await {
            Ok(Transfer::Confirmed) => return Ok(()),
            Ok(Transfer::Recovered(size)) => Ok(size),
            Ok(Transfer::New) => {
                let mut data = Vec::with_capacity(doc.size as usize);
                let mut part = 0;
                loop {
                    let chunk = match self.telegram(async || read(part).await).await {
                        Ok(chunk) => chunk,
                        Err(Error::Input | Error::ChannelUnavailable) => {
                            break Err(FileError::Rejected("download"));
                        }
                        Err(e) => return Err(e),
                    };
                    if data.len() + chunk.len() > MAX_BYTES {
                        self.progress.units[index].counts.attachments_filtered += 1;
                        return Ok(());
                    }
                    data.extend_from_slice(&chunk);
                    if chunk.len() < CHUNK {
                        if data.len() as u64 != doc.size {
                            break Err(FileError::Rejected("download"));
                        }
                        self.tick().await?;
                        let receipt =
                            refresh_expired(async || self.port.upload(owner, &data).await).await;
                        break match receipt {
                            Ok(upload) => self
                                .port
                                .confirm_file(owner, origin, &doc, upload)
                                .await
                                .map(|()| data.len() as u64),
                            Err(e) => Err(e),
                        };
                    }
                    part += 1;
                }
            }
            Err(e) => Err(e),
        };
        self.record_file(index, mid, result)
    }

    fn record_file(
        &mut self,
        index: usize,
        mid: i32,
        result: Result<u64, FileError>,
    ) -> Result<(), Error> {
        let unit = &mut self.progress.units[index];
        let (stage, reason) = match result {
            Ok(bytes) => {
                unit.counts.attachments_saved += 1;
                unit.counts.attachments_bytes += bytes;
                return Ok(());
            }
            Err(FileError::Expired) => ("upload", "link_expired"),
            Err(FileError::Rejected(stage)) => (stage, "rejected"),
            Err(FileError::Unknown(stage)) => (stage, "unknown"),
            Err(FileError::StorageUnavailable) => ("storage", "storage_unavailable"),
            Err(FileError::S3Unavailable) => ("upload", "s3_unavailable"),
            Err(FileError::LocalStorage) => return Err(Error::Storage),
        };
        unit.file_gaps.push((mid, stage, reason));
        if matches!(
            result,
            Err(FileError::S3Unavailable | FileError::StorageUnavailable)
        ) {
            self.progress.failure = Some(reason);
            return Err(Error::Rpc);
        }
        Ok(())
    }
}
