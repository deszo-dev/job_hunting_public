//! Подписанные запросы для локального S3. Ключ назначает владелец объекта.
use http::{HeaderMap, HeaderValue, header::IF_NONE_MATCH};
use s3::{Bucket, Region, creds::Credentials};
use url::Url;

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum Error {
    #[error("некорректная конфигурация S3")]
    Configuration,
    #[error("недопустимый ключ объекта")]
    Key,
    #[error("срок действия вне диапазона 1..=604800 секунд")]
    Ttl,
    #[error("не удалось подписать запрос")]
    Signing,
    #[error("нет ответа S3")]
    Transport,
    #[error("условие записи не выполнено, запись не подтверждена")]
    PreconditionFailed,
    #[error("S3 вернул HTTP {0}")]
    Http(u16),
}

/// URL даёт доступ к объекту. Не журналировать и не менять адрес после подписи.
pub struct SignedRequest {
    pub url: String,
    pub headers: HeaderMap,
}

impl std::fmt::Debug for SignedRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SignedRequest([redacted])")
    }
}

/// Проверка ответа на PUT. Потеря ответа и 412 не подтверждают передачу.
pub fn check_put(status: u16) -> Result<(), Error> {
    match status {
        200..=299 => Ok(()),
        412 => Err(Error::PreconditionFailed),
        other => Err(Error::Http(other)),
    }
}

pub struct FileStorage {
    bucket: Box<Bucket>,
}

fn validate_key(key: &str) -> Result<(), Error> {
    if key.len() > 1024 || key.split('/').any(|part| matches!(part, "" | "." | "..")) {
        return Err(Error::Key);
    }
    Ok(())
}

fn validate(key: &str, ttl_secs: u32) -> Result<(), Error> {
    validate_key(key)?;
    if !(1..=604800).contains(&ttl_secs) {
        return Err(Error::Ttl);
    }
    Ok(())
}

impl FileStorage {
    /// Передайте адрес из сети потребителя ссылки. Бакет уже должен существовать.
    pub fn new(endpoint: &str, bucket: &str, access: &str, secret: &str) -> Result<Self, Error> {
        let url = Url::parse(endpoint).map_err(|_| Error::Configuration)?;
        if !matches!(url.scheme(), "http" | "https")
            || url.origin().ascii_serialization() != endpoint.trim_end_matches('/')
            || !(3..=63).contains(&bucket.len())
            || !bucket
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'.'))
            || bucket.contains("..")
            || access.trim().is_empty()
            || secret.trim().is_empty()
        {
            return Err(Error::Configuration);
        }
        let credentials = Credentials::new(Some(access), Some(secret), None, None, None)
            .map_err(|_| Error::Configuration)?;
        let region = Region::Custom {
            region: "us-east-1".into(),
            endpoint: url.origin().ascii_serialization(),
        };
        let bucket = Bucket::new(bucket, region, credentials)
            .map_err(|_| Error::Configuration)?
            .with_path_style();
        Ok(Self { bucket })
    }

    pub async fn presign_put(&self, key: &str, ttl_secs: u32) -> Result<SignedRequest, Error> {
        validate(key, ttl_secs)?;
        let mut headers = HeaderMap::new();
        headers.insert(IF_NONE_MATCH, HeaderValue::from_static("*"));
        let url = self
            .bucket
            .presign_put(key, ttl_secs, Some(headers.clone()), None)
            .await
            .map_err(|_| Error::Signing)?;
        Ok(SignedRequest { url, headers })
    }

    pub async fn presign_get(&self, key: &str, ttl_secs: u32) -> Result<SignedRequest, Error> {
        validate(key, ttl_secs)?;
        let url = self
            .bucket
            .presign_get(key, ttl_secs, None)
            .await
            .map_err(|_| Error::Signing)?;
        Ok(SignedRequest {
            url,
            headers: HeaderMap::new(),
        })
    }

    pub async fn delete(&self, key: &str) -> Result<(), Error> {
        validate_key(key)?;
        let response = self
            .bucket
            .delete_object(key)
            .await
            .map_err(|_| Error::Transport)?;
        match response.status_code() {
            200..=299 => Ok(()),
            status => Err(Error::Http(status)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn signs_locally_for_each_network() -> Result<(), Error> {
        for endpoint in ["http://127.0.0.1:9000", "http://rustfs:9000"] {
            let storage = FileStorage::new(endpoint, "test-30", "sample", "synthetic")?;
            let put = storage.presign_put("a/b", 60).await?;
            assert!(put.url.starts_with(&format!("{endpoint}/test-30/a/b?")));
            assert!(put.url.to_lowercase().contains("if-none-match"));
            assert_eq!(put.headers[IF_NONE_MATCH], "*");
            assert_eq!(format!("{put:?}"), "SignedRequest([redacted])");
            let get = storage.presign_get("a/b", 15).await?;
            assert!(get.headers.is_empty());
            assert!(get.url.contains("X-Amz-Expires=15"));
            assert_eq!(storage.presign_get("a", 0).await.err(), Some(Error::Ttl));
            assert_eq!(
                storage.presign_put("a", 604801).await.err(),
                Some(Error::Ttl)
            );
            for key in ["", "../a", "/a", "a/./b", "a//b"] {
                assert_eq!(storage.delete(key).await, Err(Error::Key));
            }
        }
        Ok(())
    }

    #[test]
    fn only_success_confirms_upload() {
        assert_eq!(check_put(200), Ok(()));
        assert_eq!(check_put(412), Err(Error::PreconditionFailed));
        assert_eq!(check_put(403), Err(Error::Http(403)));
    }
}
