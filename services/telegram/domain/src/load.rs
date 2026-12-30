use crate::registry::{ChannelId, EntryOutcome, RegistryInputEntry, ResolvedEntry};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    Running,
    Completed,
    Partial,
    Failed,
    Interrupted,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Position {
    pub latest: Option<i32>,
    // Исключающая граница. Для первого целиком старого среза нужна H + 1.
    pub before: Option<i64>,
}
impl Position {
    pub fn fresh(previous: Option<Self>, upper: Option<i32>, first_old: Option<i32>) -> Self {
        match previous {
            Some(p) => Self {
                latest: p.latest.max(upper),
                ..p
            },
            None => Self {
                latest: upper,
                before: first_old.map(|id| i64::from(id) + 1),
            },
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Write {
    Created,
    Updated,
    Unchanged,
    Rejected,
    Verified,
    Unconfirmed,
    Unavailable,
    Service,
    Placeholder,
}
impl Write {
    pub fn code(self) -> &'static str {
        match self {
            Self::Created => "created",
            Self::Updated => "updated",
            Self::Unchanged => "unchanged",
            Self::Rejected => "item_rejected",
            Self::Verified => "verified_unknown",
            Self::Unconfirmed => "unconfirmed",
            Self::Unavailable => "storage_unavailable",
            Self::Service => "service",
            Self::Placeholder => "placeholder",
        }
    }
}

pub const MAX_BYTES: usize = 20_000_000;

pub struct Document {
    pub id: i64,
    pub name: String,
    pub mime: String,
    pub size: u64,
}

pub fn allowed(name: &str, mime: &str, size: u64) -> bool {
    let Some((_, ext)) = name.rsplit_once('.') else {
        return false;
    };
    let mime = mime
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    size <= MAX_BYTES as u64
        && [
            "pdf", "doc", "docx", "xls", "xlsx", "txt", "rtf", "csv", "md",
        ]
        .iter()
        .any(|s| ext.eq_ignore_ascii_case(s))
        && !["image/", "audio/", "video/"]
            .iter()
            .any(|s| mime.starts_with(s))
        && !matches!(
            mime.as_str(),
            "application/zip"
                | "application/x-zip-compressed"
                | "application/x-rar-compressed"
                | "application/vnd.rar"
                | "application/x-7z-compressed"
                | "application/gzip"
                | "application/x-tar"
                | "application/vnd.ms-powerpoint"
                | "application/vnd.openxmlformats-officedocument.presentationml.presentation"
        )
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum AttachmentsMode {
    #[default]
    Enabled,
    Skip,
}
impl AttachmentsMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Enabled => "enabled",
            Self::Skip => "skip",
        }
    }
}

#[derive(Debug, Default)]
pub struct Counts {
    pub attachments_saved: u64,
    pub attachments_bytes: u64,
    pub attachments_filtered: u64,
    pub attachments_skipped: u64,
    pub placeholders: u64,
    pub received: u64,
    pub created: u64,
    pub updated: u64,
    pub unchanged: u64,
    pub unknown: u64,
    pub failed: u64,
    pub bytes: u64,
    pub earliest: Option<i64>,
    pub latest: Option<i64>,
}
impl Counts {
    fn add(&mut self, result: Write, date: i64, bytes: usize) {
        match result {
            Write::Created => self.created += 1,
            Write::Updated => self.updated += 1,
            Write::Unchanged => self.unchanged += 1,
            Write::Verified => self.unknown += 1,
            Write::Rejected => self.failed += 1,
            Write::Unavailable | Write::Unconfirmed => {}
            Write::Service | Write::Placeholder => return,
        }
        self.received += 1;
        self.bytes += bytes as u64;
        self.earliest = Some(self.earliest.unwrap_or(date).min(date));
        self.latest = self.latest.max(Some(date));
    }
}

#[derive(Default)]
pub struct Pass {
    pub start: Option<i64>,
    pub end: Option<i64>,
    pub before: Option<i64>,
    pub pages: u64,
}

#[derive(Default)]
pub struct Unit {
    pub source: Option<ChannelId>,
    pub entries: Vec<ResolvedEntry>,
    pub position: Option<Position>,
    pub lower: Option<i32>,
    pub upper: Option<i32>,
    pub fresh: Pass,
    pub history: Pass,
    pub counts: Counts,
    pub file_gaps: Vec<(i32, &'static str, &'static str)>,
    pub gaps: Vec<(i32, Write)>,
    pub reason: Option<&'static str>,
    pub finished: bool,
}
impl Unit {
    pub fn observe(&mut self, id: i32, outcome: Write, date: i64, bytes: usize) {
        self.counts.add(outcome, date, bytes);
        if matches!(
            outcome,
            Write::Rejected | Write::Unconfirmed | Write::Unavailable
        ) {
            self.gaps.push((id, outcome));
        }
    }
    pub fn outcome(&self) -> &'static str {
        if !self.finished {
            "unfinished"
        } else if self.source.is_none() || (self.reason.is_some() && self.counts.received == 0) {
            "failed"
        } else if self.reason.is_some() || !self.gaps.is_empty() || !self.file_gaps.is_empty() {
            "partial"
        } else if self.counts.received == 0 && self.counts.placeholders == 0 {
            "empty"
        } else {
            "completed"
        }
    }
}
pub fn plan(entries: Vec<ResolvedEntry>) -> Vec<Unit> {
    let mut units = Vec::<Unit>::new();
    let mut index = BTreeMap::new();
    for entry in entries {
        let i = match entry.outcome {
            EntryOutcome::Resolved { channel_id, .. } => {
                *index.entry(channel_id).or_insert_with(|| {
                    units.push(Unit {
                        source: Some(channel_id),
                        ..Unit::default()
                    });
                    units.len() - 1
                })
            }
            EntryOutcome::Unresolved { .. } => {
                units.push(Unit {
                    finished: true,
                    ..Unit::default()
                });
                units.len() - 1
            }
        };
        units[i].entries.push(entry);
    }
    units
}

#[derive(Default)]
pub struct Progress {
    // До завершения T3 знаменатель неизвестен. При системном отказе
    // исходные адреса всё равно должны остаться в отчёте.
    pub resolving: Vec<RegistryInputEntry>,
    pub failure: Option<&'static str>,
    pub attachments_mode: AttachmentsMode,
    pub units: Vec<Unit>,
    pub retries: u32,
    pub waited: u64,
}
impl Progress {
    pub fn processed(&self) -> u64 {
        self.units.iter().filter(|u| u.finished).count() as u64
    }
    pub fn finish(&self) -> Status {
        if self
            .units
            .iter()
            .all(|u| matches!(u.outcome(), "empty" | "completed"))
        {
            Status::Completed
        } else {
            Status::Partial
        }
    }
}
pub fn heartbeat_seconds(changed: bool) -> u64 {
    if changed { 5 } else { 30 }
}

pub fn due(elapsed_seconds: u64, changed: bool) -> bool {
    elapsed_seconds >= heartbeat_seconds(changed)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn allowed_documents_only() {
        for ext in [
            "PDF", "Doc", "dOcX", "xls", "XLSX", "TXT", "rtf", "csv", "md",
        ] {
            assert!(allowed(
                &format!("Файл.{ext}"),
                "application/octet-stream",
                20_000_000
            ));
        }
        for (name, mime, size) in [
            ("x.pdf", "", 20_000_001),
            ("x.jpg", "", 1),
            ("x.pdf.exe", "", 1),
            ("x.csv", "image/png", 10),
            ("x.txt", "audio/mp3", 4),
            ("x.doc", "application/zip", 1),
            ("x.pdf", "video/mp4", 0),
            ("x.pptx", "", 1),
            ("md", "", 1),
        ] {
            assert!(!allowed(name, mime, size));
        }
    }

    #[test]
    fn updates_after_change_or_silence() {
        assert!(!due(4, true));
        assert!(due(5, true));
        assert!(!due(29, false));
        assert!(due(30, false));
    }
    #[test]
    fn new_high_watermark_never_moves_old_cursor() {
        let p = Position::fresh(None, Some(100), Some(95));
        assert_eq!(p.before, Some(96));
        assert_eq!(Position::fresh(Some(p), Some(101), None).before, Some(96));
        assert_eq!(Position::fresh(Some(p), None, None), p);
        assert_eq!(Position::fresh(None, None, None), Position::default());
    }
}
