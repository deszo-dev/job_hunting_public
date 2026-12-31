mod attachments;
pub(crate) mod load;
mod metrics;
mod originals;
pub(crate) mod postgres;
mod read_rpc;
mod resolution_cache;
pub mod resolver;
pub mod synthetic;

use grammers_client::{
    Client, InvocationError, SenderPool, SignInError,
    client::{LoginToken, PasswordToken},
    sender::{ConnectionParams, NoRetries},
};
use grammers_session::storages::SqliteSession;
use std::{
    fs::{self, File},
    path::Path,
    sync::Arc,
};
use telegram_application::{
    Command, Error, Input, Telegram, authorize, registry::resolve_registry,
};
use telegram_domain::{
    Session,
    registry::{RegistryInputEntry, ResolvedRegistry},
};

pub(crate) fn rpc(error: InvocationError) -> Error {
    match error {
        InvocationError::Rpc(r) if r.code == 420 => Error::FloodWait(r.value),
        InvocationError::Rpc(r)
            if r.code == 401
                || matches!(
                    r.name.as_str(),
                    "AUTH_KEY_DUPLICATED" | "SESSION_REVOKED" | "SESSION_EXPIRED"
                ) =>
        {
            Error::SessionInvalid
        }
        InvocationError::Rpc(r)
            if matches!(
                r.name.as_str(),
                "CHANNEL_PRIVATE"
                    | "CHANNEL_INVALID"
                    | "USERNAME_INVALID"
                    | "USERNAME_NOT_OCCUPIED"
                    | "CHAT_FORBIDDEN"
            ) =>
        {
            Error::ChannelUnavailable
        }
        _ => Error::Rpc,
    }
}

fn auth(e: SignInError) -> Error {
    match e {
        SignInError::Other(e) => rpc(e),
        SignInError::InvalidCode => Error::InvalidCode,
        SignInError::InvalidPassword(_) => Error::InvalidPassword,
        _ => Error::LoginFailed,
    }
}

struct Gateway<'a> {
    client: Client,
    hash: &'a str,
}

impl Telegram for Gateway<'_> {
    type Token = LoginToken;
    type Challenge = PasswordToken;
    async fn authorized(&self) -> Result<bool, Error> {
        self.client.is_authorized().await.map_err(rpc)
    }
    async fn request(&self, phone: &str) -> Result<LoginToken, Error> {
        self.client
            .request_login_code(phone, self.hash)
            .await
            .map_err(rpc)
    }
    async fn sign_in(&self, token: LoginToken, code: &str) -> Result<Option<PasswordToken>, Error> {
        match self.client.sign_in(&token, code).await {
            Ok(_) => Ok(None),
            Err(SignInError::PasswordRequired(t)) => Ok(Some(t)),
            Err(e) => Err(auth(e)),
        }
    }
    async fn password(&self, t: PasswordToken, password: String) -> Result<(), Error> {
        self.client
            .check_password(t, password)
            .await
            .map(|_| ())
            .map_err(auth)
    }
}

fn lock(dir: &Path) -> Result<File, Error> {
    #[cfg_attr(not(unix), allow(unused_mut))]
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    if let Err(e) = builder.create(dir)
        && e.kind() != std::io::ErrorKind::AlreadyExists
    {
        return Err(Error::Storage);
    }
    let meta = dir.symlink_metadata().map_err(|_| Error::Storage)?;
    if !meta.is_dir() {
        return Err(Error::Storage);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if meta.permissions().mode() & 0o077 != 0 {
            return Err(Error::Storage);
        }
    }
    let file = File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(dir.join("access.lock"))
        .map_err(|_| Error::Storage)?;
    file.try_lock().map_err(|e| match e {
        fs::TryLockError::WouldBlock => Error::Busy,
        _ => Error::Storage,
    })?;
    Ok(file)
}

fn params() -> ConnectionParams {
    ConnectionParams {
        retry_policy: Box::new(NoRetries),
        ..Default::default()
    }
}

pub async fn run(
    command: Command,
    input: &impl Input,
    id: i32,
    hash: &str,
) -> Result<Session, Error> {
    let dir = Path::new("/var/lib/telegram-session/private");
    let _guard = lock(dir)?;
    let db = dir.join("telegram.session");
    if db.is_symlink() {
        return Err(Error::Storage);
    }
    if matches!(command, Command::Check) && !db.is_file() {
        return Err(Error::SessionInvalid);
    }
    let session = Arc::new(SqliteSession::open(db).await.map_err(|_| Error::Storage)?);
    let SenderPool { runner, handle, .. } = SenderPool::with_configuration(session, id, params());
    let gateway = Gateway {
        client: Client::new(handle.clone()),
        hash,
    };
    let job = tokio::spawn(runner.run());
    let result = authorize(&gateway, input, command).await;
    handle.quit();
    job.await.map_err(|_| Error::Runner)?;
    result
}

pub async fn serve(id: i32, url: &str, nats: &str, addr: &str) -> Result<(), Error> {
    serve_with_mode(
        id,
        url,
        nats,
        addr,
        telegram_domain::load::AttachmentsMode::Enabled,
        1,
    )
    .await
}

pub async fn serve_with_mode(
    id: i32,
    url: &str,
    nats: &str,
    addr: &str,
    attachments_mode: telegram_domain::load::AttachmentsMode,
    rpc_interval_seconds: u32,
) -> Result<(), Error> {
    let dir = Path::new("/var/lib/telegram-session/private");
    let _guard = lock(dir)?;
    let db = dir.join("telegram.session");
    if db.is_symlink() || !db.is_file() {
        return Err(Error::SessionInvalid);
    }
    let session = Arc::new(SqliteSession::open(db).await.map_err(|_| Error::Storage)?);
    let SenderPool { runner, handle, .. } =
        SenderPool::with_configuration(Arc::clone(&session), id, params());
    let source = resolver::GrammersResolver::new(Client::new(handle.clone()), session);
    let mut job = tokio::spawn(runner.run());
    // Даже первый lookup идёт через устойчивую очередь. Отдельной проверки
    // is_authorized вне этой очереди нет.
    let result = tokio::select! {
        result=crate::inbound::load::serve_with_mode(url,nats,addr,&source,attachments_mode,rpc_interval_seconds)=>result,
        _=&mut job=>return Err(Error::Runner),
    };
    handle.quit();
    job.await.map_err(|_| Error::Runner)?;
    result
}

pub async fn run_resolve(
    id: i32,
    hash: &str,
    version: &str,
    inputs: &[RegistryInputEntry],
) -> Result<ResolvedRegistry, Error> {
    let _ = hash;
    let dir = Path::new("/var/lib/telegram-session/private");
    let _guard = lock(dir)?;
    let db = dir.join("telegram.session");
    if db.is_symlink() {
        return Err(Error::Storage);
    }
    if !db.is_file() {
        return Err(Error::SessionInvalid);
    }
    let session = Arc::new(SqliteSession::open(db).await.map_err(|_| Error::Storage)?);
    let SenderPool { runner, handle, .. } =
        SenderPool::with_configuration(Arc::clone(&session), id, params());
    let client = Client::new(handle.clone());
    let job = tokio::spawn(runner.run());
    let result = async {
        if !client.is_authorized().await.map_err(rpc)? {
            return Err(Error::SessionInvalid);
        }
        let resolver = resolver::GrammersResolver::new(client, session);
        resolve_registry(&resolver, version, inputs).await
    }
    .await;
    handle.quit();
    job.await.map_err(|_| Error::Runner)?;
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use grammers_client::{
        sender::{RetryContext, RpcError},
        tl,
    };
    #[test]
    fn policy_and_mapping() {
        for (code, name, expected) in [
            (420, "FLOOD_WAIT_60", Error::FloodWait(Some(60))),
            (420, "FLOOD_WAIT", Error::FloodWait(None)),
            (401, "SESSION_REVOKED", Error::SessionInvalid),
            (400, "CHANNEL_PRIVATE", Error::ChannelUnavailable),
        ] {
            let ctx = RetryContext {
                fail_count: std::num::NonZeroU32::MIN,
                slept_so_far: std::time::Duration::ZERO,
                error: InvocationError::Rpc(RpcError::from(tl::types::RpcError {
                    error_code: code,
                    error_message: name.into(),
                })),
            };
            assert!(params().retry_policy.should_retry(&ctx).is_break());
            assert_eq!(rpc(ctx.error), expected);
        }
    }
}

#[cfg(test)]
mod process {
    use super::*;
    use grammers_session::Session as _;
    use std::{
        env,
        path::PathBuf,
        process::Command as Process,
        sync::atomic::{AtomicU64, Ordering},
        time::{SystemTime, UNIX_EPOCH},
    };

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(prefix: &str) -> std::io::Result<Self> {
            let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
            let nanos = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0);
            let path =
                env::temp_dir().join(format!("{prefix}-{}-{nanos}-{seq}", std::process::id()));
            fs::create_dir(&path)?;
            Ok(Self(path))
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[tokio::test]
    async fn reopen() -> Result<(), Box<dyn std::error::Error>> {
        const MODE_KEY: &str = "T2_TEST_CHILD";
        const DIR_KEY: &str = "T2_TEST_DIR";
        if let Ok(mode) = env::var(MODE_KEY) {
            let dir = PathBuf::from(env::var_os(DIR_KEY).ok_or("missing T2_TEST_DIR")?);
            if mode == "locked" {
                assert!(matches!(lock(&dir), Err(Error::Busy)));
            } else {
                let Ok(guard) = lock(&dir) else {
                    panic!("lock")
                };
                let db = SqliteSession::open(dir.join("telegram.session")).await?;
                let dc = db.home_dc_id()?;
                drop(db);
                drop(guard);
                assert_eq!(dc, 4);
            }
            return Ok(());
        }
        let temp = TempDir::new("telegram-test")?;
        let dir = temp.0.join("state");
        let child = |mode: &str| -> Result<(), String> {
            let exe = env::current_exe().map_err(|e| format!("current_exe failed: {e}"))?;
            let output = Process::new(exe)
                .env(MODE_KEY, mode)
                .env(DIR_KEY, &dir)
                .args(["--exact", "outbound::process::reopen", "--test-threads=1"])
                .output()
                .map_err(|e| format!("spawn {mode} failed: {e}"))?;
            let stdout = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);
            if output.status.success() && stdout.contains("1 passed") {
                Ok(())
            } else {
                Err(format!(
                    "child({mode}) failed: status={}\nstdout:\n{stdout}\nstderr:\n{stderr}",
                    output.status
                ))
            }
        };
        let guard = match lock(&dir) {
            Ok(guard) => guard,
            Err(err) => return Err(format!("parent lock failed: {err:?}").into()),
        };
        let db = SqliteSession::open(dir.join("telegram.session")).await?;
        db.set_home_dc_id(4).await?;
        child("locked")?;
        drop(db);
        drop(guard);
        child("restored")?;
        Ok(())
    }
}
