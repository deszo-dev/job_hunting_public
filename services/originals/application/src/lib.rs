use originals_domain::*;
use sha2::{Digest, Sha256};
#[derive(Debug)]
pub enum Failure {
    Invalid,
    Missing,
    Conflict,
    Unavailable,
}
impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for Failure {}
pub mod attachments;
pub mod delete;
pub mod read;
pub mod stats;
pub mod summary;
pub type Saved = (OriginalId, Outcome);
pub trait Storage: Sync {
    fn save(
        &self,
        item: Original,
        hash: [u8; 32],
    ) -> impl Future<Output = Result<Saved, Failure>> + Send;
    fn find(&self, key: Key)
    -> impl Future<Output = Result<(OriginalId, Vec<u8>), Failure>> + Send;
}
pub async fn put(store: &impl Storage, item: Original) -> Result<Saved, Failure> {
    if [&item.kind, &item.content_type]
        .into_iter()
        .any(|v| v.trim().is_empty() || v.contains('\0'))
    {
        return Err(Failure::Invalid);
    }
    let hash = Sha256::digest(&item.content).into();
    store.save(item, hash).await
}
pub async fn check(
    store: &impl Storage,
    key: Key,
    hash: Vec<u8>,
) -> Result<(OriginalId, bool), Failure> {
    if hash.len() != 32 {
        return Err(Failure::Invalid);
    }
    let (id, current) = store.find(key).await?;
    Ok((id, current == hash))
}

pub fn body_changed(previous: &[u8], current: &[u8; 32]) -> bool {
    previous != current
}

#[cfg(test)]
mod tests {
    use super::*;
    struct ReadOnly;
    impl Storage for ReadOnly {
        async fn find(&self, _: Key) -> Result<(OriginalId, Vec<u8>), Failure> {
            Ok((OriginalId(uuid::Uuid::nil()), vec![5; 32]))
        }
        async fn save(&self, _: Original, _: [u8; 32]) -> Result<Saved, Failure> {
            Err(Failure::Unavailable)
        }
    }
    #[tokio::test]
    async fn compare_without_mutating() -> Result<(), &'static str> {
        let key = || Key::new("web", "source", Some("42"), None).ok_or("key");
        assert!(matches!(
            check(&ReadOnly, key()?, vec![5; 32]).await,
            Ok((_, true))
        ));
        assert!(matches!(
            check(&ReadOnly, key()?, vec![4; 32]).await,
            Ok((_, false))
        ));
        assert!(matches!(
            check(&ReadOnly, key()?, vec![4; 31]).await,
            Err(Failure::Invalid)
        ));
        let item = Original {
            key: key()?,
            kind: "project".into(),
            content_type: "text/plain".into(),
            content: vec![0],
            published_at: None,
            source_updated_at: None,
        };
        assert!(matches!(
            put(&ReadOnly, item).await,
            Err(Failure::Unavailable)
        ));
        Ok(())
    }
}
