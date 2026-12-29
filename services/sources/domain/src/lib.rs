#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Platform(pub String);
impl Platform {
    pub fn valid(&self) -> bool {
        !self.0.trim().is_empty()
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceId(pub String);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Version(pub String);
impl Version {
    pub fn valid(&self) -> bool {
        !self.0.trim().is_empty()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub platform: Platform,
    pub address: String,
    /// Локальный ключ внутри площадки. Внешний ID определяет исполнитель.
    pub source: Option<SourceId>,
}
impl Entry {
    pub fn valid(&self) -> bool {
        self.platform.valid()
            && !self.address.trim().is_empty()
            && self
                .source
                .as_ref()
                .is_none_or(|id| !id.0.trim().is_empty())
    }
}

#[test]
fn rejects_incomplete_snapshot() {
    let entry = Entry {
        platform: Platform("test".into()),
        source: None,
        address: " ".into(),
    };
    assert!(!entry.valid());
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_platform_and_version() {
        assert!(!Platform("".into()).valid());
        assert!(!Platform("   ".into()).valid());
        assert!(Platform("telegram".into()).valid());
        assert!(!Version("".into()).valid());
        assert!(!Version(" \t ".into()).valid());
        assert!(Version("A".into()).valid());
    }

    #[test]
    fn rejects_blank_platform_or_source_id_and_accepts_alias_or_unresolved() {
        let blank_platform = Entry {
            platform: Platform(" ".into()),
            address: "@Alpha".into(),
            source: Some(SourceId("1".into())),
        };
        let blank_source = Entry {
            platform: Platform("telegram".into()),
            address: "@Alpha".into(),
            source: Some(SourceId("  ".into())),
        };
        let alias = Entry {
            platform: Platform("telegram".into()),
            address: "https://t.me/Alpha".into(),
            source: Some(SourceId("1".into())),
        };
        let unresolved = Entry {
            platform: Platform("telegram".into()),
            address: "@Unknown".into(),
            source: None,
        };
        assert!(!blank_platform.valid());
        assert!(!blank_source.valid());
        assert!(alias.valid());
        assert!(unresolved.valid());
    }
}
