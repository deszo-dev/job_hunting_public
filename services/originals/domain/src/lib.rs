use chrono::{DateTime, Utc};
#[derive(Debug, PartialEq, Eq)]
pub struct Key {
    pub platform: String,
    pub source: String,
    pub external_id: Option<String>,
    pub url: Option<String>,
}
impl Key {
    pub fn new(platform: &str, source: &str, id: Option<&str>, url: Option<&str>) -> Option<Self> {
        let external_id = id.filter(|v| !v.trim().is_empty());
        let url = url.filter(|v| !v.trim().is_empty());
        if [Some(platform), Some(source), external_id, url]
            .into_iter()
            .flatten()
            .any(|v| v.contains('\0'))
            || platform.trim().is_empty()
            || source.trim().is_empty()
            || (external_id.is_none() && (platform == "telegram" || url.is_none()))
        {
            return None;
        }
        Some(Self {
            platform: platform.into(),
            source: source.into(),
            external_id: external_id.map(String::from),
            url: url.map(String::from),
        })
    }
}
pub type Timestamp = DateTime<Utc>;
pub struct Original {
    pub key: Key,
    pub kind: String,
    pub content_type: String,
    pub content: Vec<u8>,
    pub published_at: Option<Timestamp>,
    pub source_updated_at: Option<Timestamp>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OriginalId(pub uuid::Uuid);
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AttachmentId(pub uuid::Uuid);

/// Одно неизменяемое вложение. Пространство ключей разделено по владельцам.
#[derive(Debug, PartialEq, Eq)]
pub struct FileId {
    pub owner: OriginalId,
    copy: uuid::Uuid,
}

impl FileId {
    pub fn new(owner: OriginalId) -> Self {
        Self {
            owner,
            copy: uuid::Uuid::new_v4(),
        }
    }

    pub fn parse(key: &str) -> Option<Self> {
        let (owner, copy) = key.strip_prefix("originals/")?.split_once('/')?;
        let file = Self {
            owner: OriginalId(owner.parse().ok()?),
            copy: copy.parse().ok()?,
        };
        (file.copy.get_version_num() == 4 && file.to_string() == key).then_some(file)
    }
}

impl std::fmt::Display for FileId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "originals/{}/{}", self.owner.0, self.copy)
    }
}

#[test]
fn separate_copies() {
    let owner = OriginalId(uuid::Uuid::new_v4());
    let file = FileId::new(owner);
    assert_ne!(file, FileId::new(owner));
    assert_eq!(FileId::parse(&file.to_string()).as_ref(), Some(&file));
    assert!(FileId::parse(&format!("{file}/..")).is_none());
    assert!(FileId::parse(&file.to_string().to_uppercase()).is_none());
}

pub enum Outcome {
    Created,
    Updated,
    Unchanged,
}
#[test]
fn identity() {
    assert!(Key::new("telegram", "1001", None, Some("https://example.org")).is_none());
    assert_eq!(
        Key::new("web", "a", Some(" "), Some("x")),
        Key::new("web", "a", None, Some("x"))
    );
    assert!(Key::new("web", "a", None, None).is_none());
}
