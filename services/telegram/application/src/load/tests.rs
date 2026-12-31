use super::attachments::refresh_expired;
use super::*;
use std::cell::RefCell;
use telegram_domain::registry::ResolvedChannel;
use tokio::time::advance;

#[tokio::test]
async fn expired_link_is_renewed_once_but_other_failures_are_not_retried() {
    use std::cell::Cell;
    for (first, second, want) in [
        (FileError::Expired, Ok(3), Ok(3)),
        (
            FileError::Expired,
            Err(FileError::Expired),
            Err(FileError::Expired),
        ),
        (
            FileError::Rejected("put"),
            Ok(3),
            Err(FileError::Rejected("put")),
        ),
        (
            FileError::Unknown("confirm"),
            Ok(3),
            Err(FileError::Unknown("confirm")),
        ),
    ] {
        let calls = Cell::new(0);
        let result = refresh_expired(async || {
            calls.set(calls.get() + 1);
            if calls.get() == 1 { Err(first) } else { second }
        })
        .await;
        assert_eq!(result, want);
        assert_eq!(calls.get(), if first == FileError::Expired { 2 } else { 1 });
    }
}

struct Fake {
    start: Instant,
    retry_not_before: Instant,
    next_rpc_not_before: Instant,
    rpc_interval: Duration,
    lookup_cache: std::collections::BTreeMap<(String, AddressTarget), LookupResult>,
    lookup_bindings: std::collections::BTreeMap<(String, AddressTarget), ChannelId>,
    reuse_lookup: bool,
    expected_id: Option<ChannelId>,
    duplicate: Option<RegistryInputEntry>,
    numeric_first: bool,
    flood: Duration,
    pacing: Duration,
    position: Option<Position>,
    snapshots: Vec<(u64, Status, u64)>,
}
impl Fake {
    fn new(start: Instant) -> Self {
        Self {
            start,
            retry_not_before: start,
            next_rpc_not_before: start,
            rpc_interval: Duration::ZERO,
            lookup_cache: Default::default(),
            lookup_bindings: Default::default(),
            reuse_lookup: true,
            expected_id: ChannelId::new(42),
            duplicate: None,
            numeric_first: false,
            flood: Duration::ZERO,
            pacing: Duration::ZERO,
            position: None,
            snapshots: vec![],
        }
    }
}
impl Executor for Fake {
    async fn registry(&self, version: &str) -> Result<Vec<RegistryInputEntry>, Error> {
        assert_eq!(version, "pinned");
        let mut entries = vec![RegistryInputEntry {
            original_address: "@old".into(),
            expected_channel_id: self.expected_id,
        }];
        entries.extend(self.duplicate.clone());
        if self.numeric_first {
            entries.reverse();
        }
        Ok(entries)
    }
    async fn position(&mut self, _: ChannelId) -> Result<Option<Position>, Error> {
        Ok(self.position)
    }
    async fn pending_files(&mut self, _: ChannelId) -> Result<Vec<PendingFile>, Error> {
        Ok(vec![])
    }
    async fn resume_file(&mut self, _: &str, _: i64) -> Result<Transfer, FileError> {
        unreachable!()
    }
    async fn upload(&self, _: &str, _: &[u8]) -> Result<Upload, FileError> {
        unreachable!()
    }
    async fn confirm_file(
        &mut self,
        _: &str,
        _: (ChannelId, i32),
        _: &Document,
        _: Upload,
    ) -> Result<(), FileError> {
        unreachable!()
    }
    async fn put(&self, _: ChannelId, _: &Message) -> (Write, Option<String>) {
        panic!("empty channel")
    }
    async fn defer_account(&mut self, seconds: Option<u32>) -> Result<(), Error> {
        self.retry_not_before = self
            .retry_not_before
            .max(Instant::now() + Duration::from_secs(u64::from(seconds.ok_or(Error::Input)?)));
        Ok(())
    }
    async fn try_begin_telegram_rpc(&mut self) -> Result<Option<WaitReason>, Error> {
        let now = Instant::now();
        if now < self.retry_not_before {
            return Ok(Some(WaitReason::Flood));
        }
        if now < self.next_rpc_not_before {
            return Ok(Some(WaitReason::Pacing));
        }
        self.next_rpc_not_before = now + self.rpc_interval;
        Ok(None)
    }
    fn observe_wait(&mut self, reason: WaitReason, elapsed: Duration) {
        match reason {
            WaitReason::Flood => self.flood += elapsed,
            WaitReason::Pacing => self.pacing += elapsed,
            _ => {}
        }
    }
    async fn resolution_lookup(
        &mut self,
        version: &str,
        target: &AddressTarget,
    ) -> Result<Option<CachedLookup>, Error> {
        let key = (version.to_owned(), target.clone());
        Ok(self.lookup_cache.get(&key).map(|result| CachedLookup {
            result: result.clone(),
            bound_channel_id: self.lookup_bindings.get(&key).copied().or(match result {
                LookupResult::Channel(channel) => Some(channel.channel_id),
                _ => None,
            }),
            reusable: self.reuse_lookup,
        }))
    }
    async fn remember_resolution(
        &mut self,
        version: &str,
        target: &AddressTarget,
        result: &LookupResult,
        origin: LookupOrigin,
    ) -> Result<(), Error> {
        let key = (version.to_owned(), target.clone());
        if let Some(id) = origin.expected() {
            self.lookup_bindings.insert(key.clone(), id);
        } else if let LookupResult::Channel(channel) = result {
            self.lookup_bindings
                .entry(key.clone())
                .or_insert(channel.channel_id);
        }
        self.lookup_cache.insert(key, result.clone());
        Ok(())
    }
    async fn record(
        &mut self,
        status: Status,
        p: &Progress,
        page: Option<&Page>,
    ) -> Result<(), Error> {
        if let Some(checkpoint) = page.and_then(|p| p.checkpoint) {
            self.position = Some(checkpoint);
        }
        self.snapshots
            .push((self.start.elapsed().as_secs(), status, p.processed()));
        Ok(())
    }
}

#[tokio::test]
async fn filtered_media_only_increments_filtered_count() -> Result<(), Error> {
    let now = Instant::now();
    let mut port = Fake::new(now);
    let mut job = Job {
        resolved_ids: Default::default(),
        port: &mut port,
        progress: Progress::default(),
        attachments_mode: AttachmentsMode::Enabled,
        reconciled: Default::default(),
        last: now,
        changed: false,
        page: None,
    };
    job.progress.units.push(Default::default());
    job.attach(0, 42, "owner", Attachment::Filtered).await?;
    let unit = &job.progress.units[0];
    assert_eq!(unit.counts.attachments_filtered, 1);
    assert_eq!(
        (unit.counts.attachments_saved, unit.counts.attachments_bytes),
        (0, 0)
    );
    assert!(unit.file_gaps.is_empty());
    Ok(())
}

struct AttachmentScript {
    doc_calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    pages_served: std::cell::Cell<bool>,
}
impl ChannelResolver for AttachmentScript {
    async fn resolve_username(&self, _: &Username) -> Result<LookupResult, Error> {
        Ok(LookupResult::Channel(ResolvedChannel {
            channel_id: ChannelId::new(1001).ok_or(Error::Input)?,
            title: None,
            canonical_username: None,
            active_usernames: vec![],
        }))
    }
    async fn resolve_channel_id(&self, channel_id: ChannelId) -> Result<LookupResult, Error> {
        Ok(LookupResult::Channel(ResolvedChannel {
            channel_id,
            title: None,
            canonical_username: None,
            active_usernames: vec![],
        }))
    }
}
impl Source for AttachmentScript {
    async fn has_peer(&self, _: ChannelId) -> Result<bool, Error> {
        Ok(true)
    }
    fn now(&self) -> i64 {
        2_000_000_000
    }
    async fn page(
        &self,
        _: ChannelId,
        _: Option<i64>,
        _: Option<i32>,
    ) -> Result<Vec<HistoryEntry>, Error> {
        if self.pages_served.replace(true) {
            return Ok(vec![]);
        }
        let calls = std::sync::Arc::clone(&self.doc_calls);
        let eligible_body = br#"{"format_version":1,"message":{"id":10,"document":{"name":"notes.pdf","mime":"application/pdf","size":3}}}"#.to_vec();
        let filtered_body = br#"{"format_version":1,"message":{"id":9,"media":"photo"}}"#.to_vec();
        Ok(vec![
            HistoryEntry::Present(Message {
                attachment: Some(Attachment::File {
                    document: Document {
                        id: 77,
                        name: "notes.pdf".into(),
                        mime: "application/pdf".into(),
                        size: 3,
                    },
                    read: Box::new(move |_| {
                        calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        Box::pin(async { Ok(vec![42; 3]) })
                    }),
                }),
                id: 10,
                date: 2_000_000_000,
                edit_date: None,
                body: Some(eligible_body),
            }),
            HistoryEntry::Present(Message {
                attachment: Some(Attachment::Filtered),
                id: 9,
                date: 1_999_999_999,
                edit_date: None,
                body: Some(filtered_body),
            }),
        ])
    }
}

struct AttachmentFake {
    skip_mode: bool,
    stored_bodies: RefCell<Vec<Vec<u8>>>,
    upload_calls: std::cell::Cell<usize>,
    confirm_calls: std::cell::Cell<usize>,
    last_status: Option<Status>,
    last_mode: Option<AttachmentsMode>,
    last_counts: Option<(u64, u64, u64, u64, usize)>,
}
impl AttachmentFake {
    fn new(skip_mode: bool) -> Self {
        Self {
            skip_mode,
            stored_bodies: RefCell::default(),
            upload_calls: std::cell::Cell::new(0),
            confirm_calls: std::cell::Cell::new(0),
            last_status: None,
            last_mode: None,
            last_counts: None,
        }
    }
}
impl Executor for AttachmentFake {
    async fn registry(&self, version: &str) -> Result<Vec<RegistryInputEntry>, Error> {
        assert_eq!(version, "pinned");
        Ok(vec![RegistryInputEntry {
            original_address: "@chan".into(),
            expected_channel_id: ChannelId::new(1001),
        }])
    }
    async fn position(&mut self, _: ChannelId) -> Result<Option<Position>, Error> {
        Ok(None)
    }
    async fn put(&self, _: ChannelId, message: &Message) -> (Write, Option<String>) {
        if let Some(body) = &message.body {
            self.stored_bodies.borrow_mut().push(body.clone());
        }
        (
            Write::Created,
            Some("00000000-0000-4000-8000-000000000001".into()),
        )
    }
    async fn pending_files(&mut self, _: ChannelId) -> Result<Vec<PendingFile>, Error> {
        if self.skip_mode {
            unreachable!("pending_files must not be called in skip mode");
        }
        Ok(vec![])
    }
    async fn resume_file(&mut self, _: &str, _: i64) -> Result<Transfer, FileError> {
        if self.skip_mode {
            unreachable!("resume_file must not be called in skip mode");
        }
        Ok(Transfer::New)
    }
    async fn upload(&self, _: &str, data: &[u8]) -> Result<Upload, FileError> {
        if self.skip_mode {
            unreachable!("upload must not be called in skip mode");
        }
        self.upload_calls.set(self.upload_calls.get() + 1);
        Ok(Upload {
            file_id: "originals/test/1".into(),
            sha256: vec![1; 32],
            size: data.len() as u64,
        })
    }
    async fn confirm_file(
        &mut self,
        _: &str,
        _: (ChannelId, i32),
        _: &Document,
        _: Upload,
    ) -> Result<(), FileError> {
        if self.skip_mode {
            unreachable!("confirm_file must not be called in skip mode");
        }
        self.confirm_calls.set(self.confirm_calls.get() + 1);
        Ok(())
    }
    async fn defer_account(&mut self, _: Option<u32>) -> Result<(), Error> {
        Ok(())
    }
    async fn try_begin_telegram_rpc(&mut self) -> Result<Option<WaitReason>, Error> {
        Ok(None)
    }
    async fn resolution_lookup(
        &mut self,
        _: &str,
        _: &AddressTarget,
    ) -> Result<Option<CachedLookup>, Error> {
        Ok(None)
    }
    async fn remember_resolution(
        &mut self,
        _: &str,
        _: &AddressTarget,
        _: &LookupResult,
        _: LookupOrigin,
    ) -> Result<(), Error> {
        Ok(())
    }
    async fn record(
        &mut self,
        status: Status,
        p: &Progress,
        _: Option<&Page>,
    ) -> Result<(), Error> {
        self.last_status = Some(status);
        self.last_mode = Some(p.attachments_mode);
        if let Some(u) = p.units.first() {
            self.last_counts = Some((
                u.counts.attachments_skipped,
                u.counts.attachments_filtered,
                u.counts.attachments_saved,
                u.counts.attachments_bytes,
                u.file_gaps.len(),
            ));
        }
        Ok(())
    }
}

#[tokio::test]
async fn skip_attachments_mode_skips_eligible_documents_without_download_or_upload()
-> Result<(), Error> {
    let download_calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let source = AttachmentScript {
        doc_calls: std::sync::Arc::clone(&download_calls),
        pages_served: std::cell::Cell::new(false),
    };
    let mut port = AttachmentFake::new(true);
    execute_with_mode(&mut port, "pinned", &source, AttachmentsMode::Skip).await?;
    assert_eq!(port.last_status, Some(Status::Completed));
    assert_eq!(port.last_mode, Some(AttachmentsMode::Skip));
    assert_eq!(download_calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert_eq!(port.upload_calls.get(), 0);
    assert_eq!(port.confirm_calls.get(), 0);
    assert_eq!(port.last_counts, Some((1, 1, 0, 0, 0)));
    let bodies = port.stored_bodies.borrow();
    assert_eq!(bodies.len(), 2);
    assert!(
        std::str::from_utf8(&bodies[0])
            .ok()
            .is_some_and(|s| s.contains("notes.pdf"))
    );
    Ok(())
}

#[tokio::test]
async fn default_attachments_mode_downloads_and_confirms_eligible_document() -> Result<(), Error> {
    let download_calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let source = AttachmentScript {
        doc_calls: std::sync::Arc::clone(&download_calls),
        pages_served: std::cell::Cell::new(false),
    };
    let mut port = AttachmentFake::new(false);
    execute(&mut port, "pinned", &source).await?;
    assert_eq!(port.last_status, Some(Status::Completed));
    assert_eq!(port.last_mode, Some(AttachmentsMode::Enabled));
    assert_eq!(download_calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(port.upload_calls.get(), 1);
    assert_eq!(port.confirm_calls.get(), 1);
    assert_eq!(port.last_counts, Some((0, 1, 1, 3, 0)));
    Ok(())
}

struct Script {
    start: Instant,
    calls: RefCell<Vec<(&'static str, u64)>>,
    failure: Option<Error>,
    pages: RefCell<std::collections::VecDeque<Vec<i32>>>,
}
impl Script {
    fn new(start: Instant, failure: Option<Error>) -> Self {
        Self {
            start,
            calls: RefCell::default(),
            failure,
            pages: RefCell::default(),
        }
    }
    fn request(&self, name: &'static str) -> Result<(), Error> {
        let mut calls = self.calls.borrow_mut();
        calls.push((name, self.start.elapsed().as_secs()));
        if let Some(error) = self.failure
            && (calls.len() == 1 || error == Error::Rpc)
        {
            return Err(error);
        }
        Ok(())
    }
}
impl ChannelResolver for Script {
    async fn resolve_username(&self, _: &Username) -> Result<LookupResult, Error> {
        if self.failure == Some(Error::Runner) {
            std::future::pending::<()>().await;
        }
        self.request("username")?;
        Ok(LookupResult::NotFound)
    }
    async fn resolve_channel_id(&self, channel_id: ChannelId) -> Result<LookupResult, Error> {
        if self.failure == Some(Error::Runner) {
            std::future::pending::<()>().await;
        }
        self.request("id")?;
        Ok(LookupResult::Channel(ResolvedChannel {
            channel_id,
            title: None,
            canonical_username: None,
            active_usernames: vec![],
        }))
    }
}
impl Source for Script {
    async fn has_peer(&self, _: ChannelId) -> Result<bool, Error> {
        Ok(true)
    }
    fn now(&self) -> i64 {
        2_000_000_000
    }
    async fn page(
        &self,
        _: ChannelId,
        _: Option<i64>,
        _: Option<i32>,
    ) -> Result<Vec<HistoryEntry>, Error> {
        self.request("page")?;
        Ok(self
            .pages
            .borrow_mut()
            .pop_front()
            .unwrap_or_default()
            .into_iter()
            .map(HistoryEntry::Empty)
            .collect())
    }
}

#[tokio::test(start_paused = true)]
async fn crash_before_first_sleep_preserves_account_deadline() -> Result<(), Error> {
    let start = Instant::now();
    let mut first = Fake::new(start);
    let flood = Script::new(start, Some(Error::FloodWait(Some(60))));
    tokio::select! {
        biased;
        result=execute(&mut first,"pinned",&flood)=>panic!("{result:?}"),
        ()=std::future::ready(())=>{}
    }
    assert!(first.snapshots.is_empty());
    assert_eq!(first.retry_not_before, start + Duration::from_secs(60));
    advance(Duration::from_secs(17)).await;
    let mut next = Fake {
        retry_not_before: first.retry_not_before,
        ..Fake::new(start)
    };
    let normal = Script::new(start, None);
    execute(&mut next, "pinned", &normal).await?;
    assert_eq!(next.flood, Duration::from_secs(43));
    assert_eq!(
        *normal.calls.borrow(),
        [("id", 60), ("username", 60), ("page", 60)]
    );
    // До снятия паузы total неизвестен. В 60 с публикуется план и сразу итог.
    assert_eq!(
        next.snapshots,
        [
            (47, Status::Running, 0),
            (60, Status::Running, 0),
            (60, Status::Completed, 1)
        ]
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn flood_then_success_and_failure_budget() -> Result<(), Error> {
    let start = Instant::now();
    let mut port = Fake::new(start);
    let flood = Script::new(start, Some(Error::FloodWait(Some(60))));
    execute(&mut port, "pinned", &flood).await?;
    assert_eq!(
        *flood.calls.borrow(),
        [("id", 0), ("id", 60), ("username", 60), ("page", 60)]
    );
    assert_eq!(port.snapshots.last(), Some(&(60, Status::Completed, 1)));
    for (err, n) in [(Error::SessionInvalid, 1), (Error::Rpc, 3)] {
        let start = Instant::now();
        let mut port = Fake::new(start);
        let source = Script::new(start, Some(err));
        execute(&mut port, "pinned", &source).await?;
        assert_eq!(source.calls.borrow().len(), n);
        assert_eq!(port.snapshots, [(n as u64 - 1, Status::Failed, 0)]);
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn stalled_resolution_still_publishes_a_heartbeat() -> Result<(), Error> {
    let start = Instant::now();
    let mut port = Fake::new(start);
    execute(
        &mut port,
        "pinned",
        &Script::new(start, Some(Error::Runner)),
    )
    .await?;
    assert_eq!(
        port.snapshots,
        [(30, Status::Running, 0), (32, Status::Failed, 0)]
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn successful_telegram_requests_are_paced() -> Result<(), Error> {
    let now = Instant::now();
    let mut port = Fake::new(now);
    port.rpc_interval = Duration::from_secs(1);
    let mut job = Job {
        resolved_ids: Default::default(),
        port: &mut port,
        progress: Progress::default(),
        attachments_mode: AttachmentsMode::Enabled,
        reconciled: Default::default(),
        last: now,
        changed: false,
        page: None,
    };
    let first = job.telegram(async || Ok(Instant::now())).await?;
    let second = job.telegram(async || Ok(Instant::now())).await?;
    assert!(second.duration_since(first) >= Duration::from_secs(1));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn incomplete_registry_reuses_recorded_lookup_after_restart() -> Result<(), Error> {
    use telegram_domain::registry::AddressTarget;
    let start = Instant::now();
    let name = Username::parse("old").ok_or(Error::Input)?;
    let mut port = Fake::new(start);
    port.lookup_cache.insert(
        ("pinned".into(), AddressTarget::Username(name)),
        LookupResult::NotFound,
    );
    let source = Script::new(start, None);
    execute(&mut port, "pinned", &source).await?;
    assert_eq!(*source.calls.borrow(), [("id", 0), ("page", 0)]);
    assert!(port.lookup_cache.contains_key(&(
        "pinned".into(),
        AddressTarget::ChannelId(ChannelId::new(42).ok_or(Error::Input)?)
    )));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn pacing_deadline_survives_worker_recreation() -> Result<(), Error> {
    let start = Instant::now();
    let mut port = Fake::new(start);
    port.rpc_interval = Duration::from_secs(2);
    {
        let mut job = Job {
            resolved_ids: Default::default(),
            port: &mut port,
            progress: Progress::default(),
            attachments_mode: AttachmentsMode::Enabled,
            reconciled: Default::default(),
            last: start,
            changed: false,
            page: None,
        };
        job.telegram(async || Ok(())).await?;
    }
    let mut restarted = Fake {
        next_rpc_not_before: port.next_rpc_not_before,
        rpc_interval: port.rpc_interval,
        ..Fake::new(start)
    };
    let mut job = Job {
        resolved_ids: Default::default(),
        port: &mut restarted,
        progress: Progress::default(),
        attachments_mode: AttachmentsMode::Enabled,
        reconciled: Default::default(),
        last: Instant::now(),
        changed: false,
        page: None,
    };
    let actual = job.telegram(async || Ok(Instant::now())).await?;
    assert_eq!(actual.duration_since(start), Duration::from_secs(2));
    Ok(())
}

struct Revalidation {
    name_for_id: &'static str,
    owner_of_name: i64,
    calls: RefCell<Vec<&'static str>>,
}
fn channel(id: i64, name: &str) -> Result<LookupResult, Error> {
    Ok(LookupResult::Channel(ResolvedChannel {
        channel_id: ChannelId::new(id).ok_or(Error::Input)?,
        title: None,
        canonical_username: Username::parse(name),
        active_usernames: vec![],
    }))
}
impl ChannelResolver for Revalidation {
    async fn resolve_username(&self, _: &Username) -> Result<LookupResult, Error> {
        self.calls.borrow_mut().push("username");
        channel(self.owner_of_name, "old")
    }
    async fn resolve_channel_id(&self, id: ChannelId) -> Result<LookupResult, Error> {
        self.calls.borrow_mut().push("id");
        channel(id.as_i64(), self.name_for_id)
    }
}
impl Source for Revalidation {
    async fn has_peer(&self, _: ChannelId) -> Result<bool, Error> {
        Ok(true)
    }
    fn now(&self) -> i64 {
        2_000_000_000
    }
    async fn page(
        &self,
        _: ChannelId,
        _: Option<i64>,
        _: Option<i32>,
    ) -> Result<Vec<HistoryEntry>, Error> {
        self.calls.borrow_mut().push("page");
        Ok(vec![])
    }
}

#[tokio::test(start_paused = true)]
async fn stale_name_is_revalidated_by_stable_id_without_username_rpc() -> Result<(), Error> {
    let start = Instant::now();
    let mut port = Fake::new(start);
    port.reuse_lookup = false;
    port.expected_id = None;
    let target = AddressTarget::Username(Username::parse("old").ok_or(Error::Input)?);
    port.lookup_cache
        .insert(("pinned".into(), target), channel(42, "old")?);
    let source = Revalidation {
        name_for_id: "old",
        owner_of_name: 42,
        calls: RefCell::default(),
    };
    execute(&mut port, "pinned", &source).await?;
    assert_eq!(*source.calls.borrow(), ["id", "page"]);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn cached_binding_rejects_new_owner_even_without_source_id_in_registry() -> Result<(), Error>
{
    use telegram_domain::registry::{EntryOutcome, UnresolvedReason};
    let start = Instant::now();
    let mut port = Fake::new(start);
    port.reuse_lookup = false;
    port.expected_id = None;
    let target = AddressTarget::Username(Username::parse("old").ok_or(Error::Input)?);
    port.lookup_cache
        .insert(("pinned".into(), target.clone()), channel(42, "old")?);
    // In DB the first stable binding is immutable even when the address is reassigned.
    port.lookup_bindings.insert(
        ("pinned".into(), target.clone()),
        ChannelId::new(42).ok_or(Error::Input)?,
    );
    let source = Revalidation {
        name_for_id: "renamed",
        owner_of_name: 99,
        calls: RefCell::default(),
    };
    let mut job = Job {
        resolved_ids: Default::default(),
        port: &mut port,
        progress: Progress::default(),
        attachments_mode: AttachmentsMode::Enabled,
        reconciled: Default::default(),
        last: start,
        changed: false,
        page: None,
    };
    job.collect("pinned", &source).await?;
    assert_eq!(*source.calls.borrow(), ["id", "username"]);
    assert!(
        matches!(job.progress.units[0].entries[0].outcome, EntryOutcome::Unresolved {
        reason: UnresolvedReason::OwnershipChanged{expected,actual}
    } if expected.as_i64()==42 && actual.as_i64()==99)
    );
    assert_eq!(
        port.lookup_bindings[&("pinned".into(), target)].as_i64(),
        42
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn explicit_registry_id_uses_peer_cache_without_resolving_username_again() -> Result<(), Error>
{
    let start = Instant::now();
    let mut port = Fake::new(start);
    let source = Revalidation {
        name_for_id: "old",
        owner_of_name: 42,
        calls: RefCell::default(),
    };
    execute(&mut port, "pinned", &source).await?;
    assert_eq!(*source.calls.borrow(), ["id", "page"]);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn review_duplicate_keeps_registry_binding_across_owner_change() -> Result<(), Error> {
    use telegram_domain::registry::{EntryOutcome, UnresolvedReason};
    let mut port = Fake::new(Instant::now());
    port.duplicate = Some(RegistryInputEntry {
        original_address: "OLD".into(),
        expected_channel_id: None,
    });
    port.reuse_lookup = false;
    let mut source = Revalidation {
        name_for_id: "renamed",
        owner_of_name: 99,
        calls: RefCell::default(),
    };
    for pass in 0..2 {
        if pass == 1 {
            // Имитируем ошибочную привязку из старого checkpoint.
            port.lookup_bindings.insert(
                (
                    "pinned".into(),
                    AddressTarget::Username(Username::parse("old").ok_or(Error::Input)?),
                ),
                ChannelId::new(99).ok_or(Error::Input)?,
            );
        }
        let mut job = Job {
            resolved_ids: Default::default(),
            port: &mut port,
            progress: Progress::default(),
            attachments_mode: AttachmentsMode::Enabled,
            reconciled: Default::default(),
            last: Instant::now(),
            changed: false,
            page: None,
        };
        job.collect("pinned", &source).await?;
        assert_eq!(job.progress.units.len(), 2);
        for unit in &job.progress.units {
            let entry = &unit.entries[0];
            assert_eq!(entry.source_id().as_deref(), Some("42"));
            assert_eq!(
                entry.outcome,
                EntryOutcome::Unresolved {
                    reason: UnresolvedReason::OwnershipChanged {
                        expected: ChannelId::new(42).ok_or(Error::Input)?,
                        actual: ChannelId::new(99).ok_or(Error::Input)?
                    }
                }
            );
        }
    }
    source.name_for_id = "old";
    source.owner_of_name = 42;
    execute(&mut port, "pinned", &source).await?;
    assert_eq!(port.snapshots.last(), Some(&(0, Status::Completed, 1)));
    Ok(())
}

#[derive(Default)]
struct ColdSession {
    peer: std::cell::Cell<bool>,
    denied: bool,
    id_error: Option<LookupResult>,
    id_calls: std::cell::Cell<u32>,
}
impl ChannelResolver for ColdSession {
    async fn resolve_username(&self, _: &Username) -> Result<LookupResult, Error> {
        if self.denied {
            return Ok(LookupResult::NotFound);
        }
        self.peer.set(true);
        channel(42, "old")
    }
    async fn resolve_channel_id(&self, _: ChannelId) -> Result<LookupResult, Error> {
        self.id_calls.set(self.id_calls.get() + 1);
        if self.peer.get() {
            return channel(42, "old");
        }
        if let Some(error) = &self.id_error {
            return Ok(error.clone());
        }
        Ok(if self.denied {
            LookupResult::AccessDenied
        } else {
            LookupResult::AccessHashUnavailable
        })
    }
}
impl Source for ColdSession {
    async fn has_peer(&self, _: ChannelId) -> Result<bool, Error> {
        Ok(self.peer.get())
    }
    fn now(&self) -> i64 {
        2_000_000_000
    }
    async fn page(
        &self,
        _: ChannelId,
        _: Option<i64>,
        _: Option<i32>,
    ) -> Result<Vec<HistoryEntry>, Error> {
        if self.peer.get() {
            Ok(vec![])
        } else {
            Err(Error::ChannelUnavailable)
        }
    }
}

#[tokio::test(start_paused = true)]
async fn review_missing_session_peer_recovers_by_username() -> Result<(), Error> {
    let mut port = Fake::new(Instant::now());
    for target in [
        AddressTarget::Username(Username::parse("old").ok_or(Error::Input)?),
        AddressTarget::ChannelId(ChannelId::new(42).ok_or(Error::Input)?),
    ] {
        port.lookup_cache
            .insert(("pinned".into(), target), channel(42, "old")?);
    }
    execute(&mut port, "pinned", &ColdSession::default()).await?;
    assert_eq!(port.snapshots.last(), Some(&(0, Status::Completed, 1)));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn review_denied_id_is_queried_once_per_pass() -> Result<(), Error> {
    let mut port = Fake::new(Instant::now());
    port.reuse_lookup = false;
    let source = ColdSession {
        denied: true,
        ..Default::default()
    };
    for calls in 1..=2 {
        execute(&mut port, "pinned", &source).await?;
        assert_eq!(source.id_calls.get(), calls);
        assert_eq!(port.snapshots.last(), Some(&(0, Status::Partial, 1)));
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn latest_of_server_and_preventive_deadlines_controls_retries() -> Result<(), Error> {
    for (pause, first_retry) in [(1, 3), (5, 5)] {
        let start = Instant::now();
        let mut port = Fake::new(start);
        port.rpc_interval = Duration::from_secs(3);
        let source = Script::new(start, Some(Error::FloodWait(Some(pause))));
        execute(&mut port, "pinned", &source).await?;
        assert_eq!(port.flood, Duration::from_secs(u64::from(pause)));
        assert_eq!(
            port.pacing + port.flood,
            Duration::from_secs(first_retry + 6)
        );
        assert_eq!(
            *source.calls.borrow(),
            [
                ("id", 0),
                ("id", first_retry),
                ("username", first_retry + 3),
                ("page", first_retry + 6)
            ]
        );
    }
    Ok(())
}

fn cold_registry(numeric_first: bool) -> Fake {
    let mut port = Fake::new(Instant::now());
    port.numeric_first = numeric_first;
    port.duplicate = Some(RegistryInputEntry {
        original_address: "42".into(),
        expected_channel_id: None,
    });
    port
}

#[tokio::test(start_paused = true)]
async fn cold_session_username_restores_following_numeric_address() -> Result<(), Error> {
    for error in [
        LookupResult::AccessHashUnavailable,
        LookupResult::AccessDenied,
        LookupResult::NotFound,
    ] {
        let mut port = cold_registry(false);
        let source = ColdSession {
            id_error: Some(error.clone()),
            ..Default::default()
        };
        execute(&mut port, "pinned", &source).await?;
        assert_eq!(
            port.snapshots.last(),
            Some(&(0, Status::Completed, 1)),
            "{error:?}"
        );
        assert_eq!(source.id_calls.get(), 1);
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn cold_session_numeric_first_keeps_its_original_outcome() -> Result<(), Error> {
    let mut port = cold_registry(true);
    let source = ColdSession::default();
    execute(&mut port, "pinned", &source).await?;
    assert_eq!(port.snapshots.last(), Some(&(0, Status::Partial, 2)));
    assert!(source.peer.get());
    assert_eq!(source.id_calls.get(), 1);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn cold_session_new_owner_does_not_restore_expected_id() -> Result<(), Error> {
    let mut port = cold_registry(false);
    let id = ChannelId::new(42).ok_or(Error::Input)?;
    port.lookup_cache.insert(
        ("pinned".into(), AddressTarget::ChannelId(id)),
        LookupResult::NotFound,
    );
    let source = Revalidation {
        name_for_id: "renamed",
        owner_of_name: 99,
        calls: RefCell::default(),
    };
    execute(&mut port, "pinned", &source).await?;
    assert_eq!(*source.calls.borrow(), ["username"]);
    assert_eq!(port.snapshots.last(), Some(&(0, Status::Partial, 2)));
    let old = AddressTarget::Username(Username::parse("old").ok_or(Error::Input)?);
    assert_eq!(port.lookup_bindings[&("pinned".into(), old)], id);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn history_stops_only_after_validating_the_entire_last_page() -> Result<(), Error> {
    let checkpoint = |latest, before| {
        Some(Position {
            latest: Some(latest),
            before,
        })
    };
    for (initial, pages, calls, expected) in [
        // Короткий ответ с пропуском ID не доказывает конец.
        (None, vec![vec![3], vec![1]], 2, checkpoint(3, None)),
        (None, vec![vec![3]], 2, checkpoint(3, None)),
        // Нижняя граница инкремента не равна нулю.
        (
            checkpoint(40, None),
            vec![vec![42, 41]],
            1,
            checkpoint(42, None),
        ),
        (
            checkpoint(40, None),
            vec![vec![42]],
            2,
            checkpoint(42, None),
        ),
        // После рестарта старый курсор независим от нового.
        (
            checkpoint(40, Some(4)),
            vec![vec![41], vec![3, 1]],
            2,
            checkpoint(41, None),
        ),
        // Нельзя выходить из цикла по первому ID 1 и скрывать ошибку хвоста.
        (None, vec![vec![1, 1]], 1, None),
    ] {
        let mut port = Fake::new(Instant::now());
        port.position = initial;
        let source = Script::new(port.start, None);
        *source.pages.borrow_mut() = pages.into();
        execute(&mut port, "pinned", &source).await?;
        assert_eq!(port.position, expected);
        assert_eq!(
            source
                .calls
                .borrow()
                .iter()
                .filter(|(k, _)| *k == "page")
                .count(),
            calls
        );
    }
    Ok(())
}
