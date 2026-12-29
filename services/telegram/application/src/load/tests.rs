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
    snapshots: Vec<(u64, Status, u64)>,
}
impl Fake {
    fn new(start: Instant) -> Self {
        Self {
            start,
            retry_not_before: start,
            snapshots: vec![],
        }
    }
}
impl Executor for Fake {
    async fn registry(&self, version: &str) -> Result<Vec<RegistryInputEntry>, Error> {
        assert_eq!(version, "pinned");
        Ok(vec![RegistryInputEntry {
            original_address: "@old".into(),
            expected_channel_id: ChannelId::new(42),
        }])
    }
    async fn position(&mut self, _: ChannelId) -> Result<Option<Position>, Error> {
        Ok(None)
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
    async fn account_paused(&mut self) -> Result<bool, Error> {
        Ok(self.retry_not_before > Instant::now())
    }
    async fn record(
        &mut self,
        status: Status,
        p: &Progress,
        _: Option<&Page>,
    ) -> Result<(), Error> {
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
        port: &mut port,
        progress: Progress::default(),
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

struct Script {
    start: Instant,
    calls: RefCell<Vec<(&'static str, u64)>>,
    failure: Option<Error>,
}
impl Script {
    fn new(start: Instant, failure: Option<Error>) -> Self {
        Self {
            start,
            calls: RefCell::default(),
            failure,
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
        Ok(vec![])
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
    assert_eq!(
        *normal.calls.borrow(),
        [("username", 60), ("id", 60), ("page", 60)]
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
        [("username", 0), ("username", 60), ("id", 60), ("page", 60)]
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
