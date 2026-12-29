/// Текущие записи всех площадок, независимо от операций загрузчика.
pub struct Summary {
    pub sources: u64,
    pub originals: u64,
    pub content_bytes: u64,
    pub updates: u64,
    pub attachments: u64,
    pub attachment_bytes: u64,
}

pub trait Summarize: Sync {
    fn summary(&self) -> impl Future<Output = Result<Summary, crate::Failure>> + Send;
}
