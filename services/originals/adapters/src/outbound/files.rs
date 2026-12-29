use chrono::{NaiveDateTime, TimeDelta};
use file_storage::{Error, FileStorage, SignedRequest};
use originals_application::{
    Failure,
    attachments::{Link, Links},
    delete::Cleanup,
};
use originals_domain::FileId;

pub struct Files {
    storage: FileStorage,
    ttl: u32,
}
impl Files {
    pub fn new(
        endpoint: &str,
        bucket: &str,
        access: &str,
        secret: &str,
        ttl: u32,
    ) -> Result<Self, file_storage::Error> {
        if !(1..=604800).contains(&ttl) {
            return Err(file_storage::Error::Ttl);
        }
        Ok(Self {
            storage: FileStorage::new(endpoint, bucket, access, secret)?,
            ttl,
        })
    }

    fn link(&self, signed: SignedRequest) -> Result<Link, Failure> {
        // Срок отсчитывается от времени в подписи с точностью до секунды.
        let url = url::Url::parse(&signed.url).map_err(|_| Failure::Unavailable)?;
        let start = url
            .query_pairs()
            .find(|(name, _)| name.eq_ignore_ascii_case("X-Amz-Date"))
            .and_then(|(_, date)| NaiveDateTime::parse_from_str(&date, "%Y%m%dT%H%M%SZ").ok())
            .ok_or(Failure::Unavailable)?;
        let expires_at = start.and_utc() + TimeDelta::seconds(i64::from(self.ttl));
        let mut headers = std::collections::HashMap::new();
        for (k, v) in &signed.headers {
            headers.insert(
                k.to_string(),
                v.to_str().map_err(|_| Failure::Unavailable)?.to_owned(),
            );
        }
        Ok(Link {
            url: signed.url,
            headers,
            expires_at,
        })
    }
}

impl Links for Files {
    async fn put(&self, key: &str) -> Result<Link, Failure> {
        self.link(
            self.storage
                .presign_put(key, self.ttl)
                .await
                .map_err(|_| Failure::Unavailable)?,
        )
    }
    async fn get(&self, key: &str) -> Result<Link, Failure> {
        self.link(
            self.storage
                .presign_get(key, self.ttl)
                .await
                .map_err(|_| Failure::Unavailable)?,
        )
    }
}

impl Cleanup for Files {
    async fn delete(&self, key: &str) -> Result<(), Failure> {
        self.storage.delete(key).await.map_err(|error| {
            // Общий JSON-лог допускает идентификаторы без '/'. Для запроса
            // DELETE используем обратимое представление канонического ключа.
            let request_id = FileId::parse(key).map(|file| file.to_string().replace('/', "."));
            let code = match error {
                Error::Transport => "S3_TRANSPORT",
                Error::Http(_) => "S3_HTTP",
                Error::Key => "S3_KEY",
                Error::Configuration => "S3_CONFIGURATION",
                Error::Ttl => "S3_TTL",
                Error::Signing => "S3_SIGNING",
                Error::PreconditionFailed => "S3_PRECONDITION",
            };
            tracing::warn!(
                event = "originals_cleanup_failed",
                request_id = request_id.as_deref(),
                error_code = code
            );
            Failure::Unavailable
        })
    }
}
