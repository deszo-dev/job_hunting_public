use crate::Failure;
use originals_domain::{AttachmentId, FileId, OriginalId, Timestamp};
use std::collections::HashMap;

pub struct Link {
    pub url: String,
    pub headers: HashMap<String, String>,
    pub expires_at: Timestamp,
}

pub struct Confirmation {
    pub file: FileId,
    pub size: i64,
    pub hash: [u8; 32],
    pub filename: Option<String>,
    pub content_type: Option<String>,
}

impl Confirmation {
    pub fn new(
        owner: OriginalId,
        key: &str,
        size: u64,
        hash: Vec<u8>,
        filename: Option<String>,
        content_type: Option<String>,
    ) -> Result<Self, Failure> {
        let file = FileId::parse(key).ok_or(Failure::Invalid)?;
        if file.owner != owner {
            return Err(Failure::Conflict);
        }
        if [&filename, &content_type]
            .into_iter()
            .flatten()
            .any(|v| v.contains('\0'))
        {
            return Err(Failure::Invalid);
        }
        Ok(Self {
            file,
            size: size.try_into().map_err(|_| Failure::Invalid)?,
            hash: hash.try_into().map_err(|_| Failure::Invalid)?,
            filename,
            content_type,
        })
    }
}

pub trait Attachments: Sync {
    fn require_owner(&self, id: OriginalId) -> impl Future<Output = Result<(), Failure>> + Send;
    /// Атомарно создать связь либо сверить владельца, размер и хеш при повторе.
    fn confirm(
        &self,
        item: Confirmation,
    ) -> impl Future<Output = Result<AttachmentId, Failure>> + Send;
    fn confirmed_key(
        &self,
        id: AttachmentId,
    ) -> impl Future<Output = Result<String, Failure>> + Send;
}

pub trait Links: Sync {
    fn put(&self, key: &str) -> impl Future<Output = Result<Link, Failure>> + Send;
    fn get(&self, key: &str) -> impl Future<Output = Result<Link, Failure>> + Send;
}

pub async fn prepare(
    store: &impl Attachments,
    links: &impl Links,
    owner: OriginalId,
) -> Result<(String, Link), Failure> {
    store.require_owner(owner).await?;
    let key = FileId::new(owner).to_string();
    let put = links.put(&key).await?;
    Ok((key, put))
}

pub async fn get(
    store: &impl Attachments,
    links: &impl Links,
    id: AttachmentId,
) -> Result<Link, Failure> {
    let key = store.confirmed_key(id).await?;
    links.get(&key).await
}

#[test]
fn validate_confirmation() {
    let owner = OriginalId(uuid::Uuid::new_v4());
    let key = FileId::new(owner).to_string();
    let confirm = |id, size, hash, name| Confirmation::new(id, &key, size, hash, name, None);
    assert!(confirm(owner, 0, vec![1; 32], None).is_ok());
    assert!(matches!(
        confirm(owner, u64::MAX, vec![1; 32], None),
        Err(Failure::Invalid)
    ));
    assert!(matches!(
        confirm(owner, 0, vec![1; 31], None),
        Err(Failure::Invalid)
    ));
    assert!(matches!(
        confirm(owner, 0, vec![1; 32], Some("a\0b".into())),
        Err(Failure::Invalid)
    ));
    assert!(matches!(
        confirm(OriginalId(uuid::Uuid::new_v4()), 0, vec![1; 32], None),
        Err(Failure::Conflict)
    ));
}
