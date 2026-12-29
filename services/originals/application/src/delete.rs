use crate::{Failure, read::Filter};
use originals_domain::{Key, OriginalId};

pub enum Target {
    Id(OriginalId),
    Key(Key),
    Batch(Vec<OriginalId>),
    ByFilter { filter: Filter, expected: u64 },
}

pub struct Committed {
    pub originals: usize,
    pub keys: Vec<String>,
}

pub trait Delete: Sync {
    /// Ключи доступны только после COMMIT.
    fn remove(&self, target: Target) -> impl Future<Output = Result<Committed, Failure>> + Send;
}

pub trait Cleanup: Sync {
    fn delete(&self, key: &str) -> impl Future<Output = Result<(), Failure>> + Send;
}

pub struct Report {
    pub originals: usize,
    pub failed_keys: Vec<String>,
}

pub async fn delete(
    store: &impl Delete,
    files: &impl Cleanup,
    target: Target,
) -> Result<Report, Failure> {
    let committed = store.remove(target).await?;
    let mut failed_keys = Vec::new();
    for key in committed.keys {
        if files.delete(&key).await.is_err() {
            failed_keys.push(key)
        }
    }
    Ok(Report {
        originals: committed.originals,
        failed_keys,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    struct Db(bool);
    impl Delete for Db {
        async fn remove(&self, _: Target) -> Result<Committed, Failure> {
            if !self.0 {
                return Err(Failure::Unavailable);
            }
            Ok(Committed {
                originals: 1,
                keys: vec!["a".into(), "b".into()],
            })
        }
    }
    struct Objects(Mutex<Vec<String>>);
    impl Cleanup for Objects {
        async fn delete(&self, key: &str) -> Result<(), Failure> {
            self.0
                .lock()
                .map_err(|_| Failure::Unavailable)?
                .push(key.into());
            if key == "a" {
                Err(Failure::Unavailable)
            } else {
                Ok(())
            }
        }
    }
    #[tokio::test]
    async fn cleanup_after_commit_continues_after_failure() -> Result<(), Failure> {
        let files = Objects(Mutex::default());
        let target = || Target::Id(OriginalId(uuid::Uuid::nil()));
        assert!(delete(&Db(false), &files, target()).await.is_err());
        let report = delete(&Db(true), &files, target()).await?;
        assert_eq!(report.failed_keys, ["a"]);
        assert_eq!(
            files.0.into_inner().map_err(|_| Failure::Unavailable)?,
            ["a", "b"]
        );
        Ok(())
    }
}
