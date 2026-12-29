use sources_domain::{Entry, Platform, Version};

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    #[error("invalid registry")]
    Invalid,
    #[error("registry version not found")]
    NotFound,
    #[error("registry version already has different content")]
    Conflict,
    #[error("registry storage unavailable")]
    Storage,
}

pub trait Repository: Send + Sync {
    /// Атомарно записывает версию, возвращает false при существующем ключе.
    fn insert(
        &self,
        key: &Version,
        entries: &[Entry],
    ) -> impl Future<Output = Result<bool, Error>> + Send;
    fn read(&self, key: &Version) -> impl Future<Output = Result<Vec<Entry>, Error>> + Send;
    fn latest(&self) -> impl Future<Output = Result<Version, Error>> + Send;
    fn read_for_platform(
        &self,
        key: &Version,
        platform: &Platform,
    ) -> impl Future<Output = Result<Vec<Entry>, Error>> + Send;
    fn latest_for_platform(
        &self,
        platform: &Platform,
    ) -> impl Future<Output = Result<Version, Error>> + Send;
}

pub struct Registry<R>(R);
impl<R: Repository> Registry<R> {
    pub fn new(repo: R) -> Self {
        Self(repo)
    }
    pub async fn publish(&self, key: &Version, entries: &[Entry]) -> Result<(), Error> {
        if !key.valid() || entries.is_empty() || !entries.iter().all(Entry::valid) {
            return Err(Error::Invalid);
        }
        if !self.0.insert(key, entries).await? && self.read(key).await? != entries {
            return Err(Error::Conflict);
        }
        Ok(())
    }
    pub async fn read(&self, key: &Version) -> Result<Vec<Entry>, Error> {
        self.0.read(key).await
    }
    pub async fn latest(&self) -> Result<Version, Error> {
        self.0.latest().await
    }
    pub async fn read_for_platform(
        &self,
        key: &Version,
        platform: &Platform,
    ) -> Result<Vec<Entry>, Error> {
        if !key.valid() || !platform.valid() {
            return Err(Error::Invalid);
        }
        self.0.read_for_platform(key, platform).await
    }
    pub async fn latest_for_platform(&self, platform: &Platform) -> Result<Version, Error> {
        if !platform.valid() {
            return Err(Error::Invalid);
        }
        self.0.latest_for_platform(platform).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sources_domain::{Platform, SourceId};
    use std::sync::{Arc, Mutex};
    use std::task::{Context, Poll, Waker};

    fn block_on<F: Future>(future: F) -> F::Output {
        // Минимальный poll-исполнитель без добавления tokio в dev-dependencies application.
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        let mut future = std::pin::pin!(future);
        loop {
            match future.as_mut().poll(&mut cx) {
                Poll::Ready(out) => return out,
                Poll::Pending => std::thread::yield_now(),
            }
        }
    }

    type StoredVersions = Vec<(Version, Vec<Entry>)>;

    #[derive(Clone, Default)]
    struct FakeRepo(Arc<Mutex<StoredVersions>>);

    impl Repository for FakeRepo {
        async fn insert(&self, key: &Version, entries: &[Entry]) -> Result<bool, Error> {
            let mut guard = self.0.lock().map_err(|_| Error::Storage)?;
            if guard.iter().any(|(v, _)| v == key) {
                return Ok(false);
            }
            guard.push((key.clone(), entries.to_vec()));
            Ok(true)
        }

        async fn read(&self, key: &Version) -> Result<Vec<Entry>, Error> {
            let guard = self.0.lock().map_err(|_| Error::Storage)?;
            guard
                .iter()
                .find(|(v, _)| v == key)
                .map(|(_, entries)| entries.clone())
                .ok_or(Error::NotFound)
        }

        async fn latest(&self) -> Result<Version, Error> {
            let guard = self.0.lock().map_err(|_| Error::Storage)?;
            guard.last().map(|(v, _)| v.clone()).ok_or(Error::NotFound)
        }

        async fn read_for_platform(
            &self,
            key: &Version,
            platform: &Platform,
        ) -> Result<Vec<Entry>, Error> {
            let guard = self.0.lock().map_err(|_| Error::Storage)?;
            let Some((_, entries)) = guard.iter().find(|(v, _)| v == key) else {
                return Err(Error::NotFound);
            };
            let filtered: Vec<Entry> = entries
                .iter()
                .filter(|e| &e.platform == platform)
                .cloned()
                .collect();
            if filtered.is_empty() {
                return Err(Error::NotFound);
            }
            Ok(filtered)
        }

        async fn latest_for_platform(&self, platform: &Platform) -> Result<Version, Error> {
            let guard = self.0.lock().map_err(|_| Error::Storage)?;
            guard
                .iter()
                .rev()
                .find(|(_, entries)| entries.iter().any(|e| &e.platform == platform))
                .map(|(v, _)| v.clone())
                .ok_or(Error::NotFound)
        }
    }

    fn entry(platform: &str, address: &str, source: Option<&str>) -> Entry {
        Entry {
            platform: Platform(platform.into()),
            address: address.into(),
            source: source.map(|s| SourceId(s.into())),
        }
    }

    #[test]
    fn publish_is_idempotent_and_rejects_conflicting_or_invalid_inputs() {
        block_on(async {
            let reg = Registry::new(FakeRepo::default());
            let a = Version("A".into());
            let entries = vec![
                entry("telegram", "@Alpha", Some("1")),
                entry("telegram", "alias", Some("1")),
                entry("telegram", "@Unknown", None),
            ];
            assert_eq!(
                reg.publish(&Version(" ".into()), &entries).await,
                Err(Error::Invalid)
            );
            assert_eq!(reg.publish(&a, &[]).await, Err(Error::Invalid));
            assert_eq!(reg.publish(&a, &entries).await, Ok(()));
            assert_eq!(reg.publish(&a, &entries).await, Ok(()));

            let reordered = vec![entries[1].clone(), entries[0].clone(), entries[2].clone()];
            assert_eq!(reg.publish(&a, &reordered).await, Err(Error::Conflict));

            let recased = vec![
                entry("telegram", "@alpha", Some("1")),
                entries[1].clone(),
                entries[2].clone(),
            ];
            assert_eq!(reg.publish(&a, &recased).await, Err(Error::Conflict));

            let rebound = vec![
                entry("telegram", "@Alpha", Some("2")),
                entries[1].clone(),
                entries[2].clone(),
            ];
            assert_eq!(reg.publish(&a, &rebound).await, Err(Error::Conflict));
        });
    }

    #[test]
    fn read_for_platform_preserves_order_aliases_duplicates_and_excludes_other_platforms() {
        block_on(async {
            let reg = Registry::new(FakeRepo::default());
            let a = Version("A".into());
            let other_only = Version("other-only".into());
            let tg = Platform("telegram".into());
            let other = Platform("other".into());

            let mixed = vec![
                entry("other", "https://other.example/1", Some("o1")),
                entry("telegram", "@Alpha", Some("1")),
                entry("telegram", "https://t.me/alpha_alias", Some("1")),
                entry("telegram", "@Alpha", Some("1")),
                entry("other", "https://other.example/2", Some("o2")),
                entry("telegram", "@Unresolved", None),
            ];
            assert_eq!(reg.publish(&a, &mixed).await, Ok(()));
            assert_eq!(
                reg.publish(
                    &other_only,
                    &[entry("other", "https://other.example/3", Some("o3"))]
                )
                .await,
                Ok(())
            );

            assert_eq!(
                reg.read_for_platform(&Version(" ".into()), &tg).await,
                Err(Error::Invalid)
            );
            assert_eq!(
                reg.read_for_platform(&a, &Platform(" ".into())).await,
                Err(Error::Invalid)
            );
            assert_eq!(
                reg.read_for_platform(&Version("missing".into()), &tg).await,
                Err(Error::NotFound)
            );
            assert_eq!(
                reg.read_for_platform(&other_only, &tg).await,
                Err(Error::NotFound)
            );

            let got = reg.read_for_platform(&a, &tg).await;
            assert_eq!(
                got,
                Ok(vec![
                    entry("telegram", "@Alpha", Some("1")),
                    entry("telegram", "https://t.me/alpha_alias", Some("1")),
                    entry("telegram", "@Alpha", Some("1")),
                    entry("telegram", "@Unresolved", None),
                ])
            );
            assert_eq!(
                reg.read_for_platform(&a, &other).await,
                Ok(vec![
                    entry("other", "https://other.example/1", Some("o1")),
                    entry("other", "https://other.example/2", Some("o2")),
                ])
            );
        });
    }

    #[test]
    fn latest_for_platform_ignores_unrelated_platform_publications() {
        block_on(async {
            let reg = Registry::new(FakeRepo::default());
            let tg = Platform("telegram".into());
            let other = Platform("other".into());
            let a = Version("A".into());
            let x = Version("X".into());
            let b = Version("B".into());

            assert_eq!(
                reg.latest_for_platform(&Platform(" ".into())).await,
                Err(Error::Invalid)
            );
            assert_eq!(reg.latest_for_platform(&tg).await, Err(Error::NotFound));

            assert_eq!(
                reg.publish(&x, &[entry("other", "https://other.example/1", Some("o1"))])
                    .await,
                Ok(())
            );
            assert_eq!(reg.latest_for_platform(&tg).await, Err(Error::NotFound));
            assert_eq!(reg.latest_for_platform(&other).await, Ok(x.clone()));

            assert_eq!(
                reg.publish(&a, &[entry("telegram", "@Alpha", Some("1"))])
                    .await,
                Ok(())
            );
            assert_eq!(reg.latest_for_platform(&tg).await, Ok(a.clone()));

            let x2 = Version("X2".into());
            assert_eq!(
                reg.publish(
                    &x2,
                    &[entry("other", "https://other.example/2", Some("o2"))]
                )
                .await,
                Ok(())
            );
            assert_eq!(reg.latest_for_platform(&tg).await, Ok(a));
            assert_eq!(reg.latest_for_platform(&other).await, Ok(x2));

            assert_eq!(
                reg.publish(&b, &[entry("telegram", "@Beta", Some("2"))])
                    .await,
                Ok(())
            );
            assert_eq!(reg.latest_for_platform(&tg).await, Ok(b));
        });
    }
}
