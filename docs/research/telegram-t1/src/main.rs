// Одноканальный эксперимент #17. Содержимое публикаций остаётся в памяти.
mod extra;
use grammers_client::{
    Client, InvocationError, SenderPool, SignInError,
    media::Document,
    peer::Peer,
    sender::{ConnectionParams, NoRetries},
};
use grammers_session::{storages::SqliteSession, types::ChannelKind};
use grammers_tl_types as tl;
use std::{
    collections::BTreeSet,
    env, fs,
    path::{Path, PathBuf},
    sync::Arc,
};
type R<T> = Result<T, &'static str>;
const MAX: usize = 20_000_000;

fn username(x: &str) -> Option<&str> {
    let s = x
        .strip_prefix("https://t.me/")
        .or_else(|| x.strip_prefix('@'))
        .unwrap_or(x);
    (!s.is_empty() && s.len() <= 32 && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'))
        .then_some(s)
}
fn allowed(pinned: Option<i64>, actual: i64) -> bool {
    actual > 0 && pinned.is_none_or(|p| p == actual)
}
fn file_ok(name: &str, size: usize) -> bool {
    size <= MAX
        && name.rsplit_once('.').is_some_and(|(_, e)| {
            [
                "pdf", "doc", "docx", "xls", "xlsx", "txt", "rtf", "csv", "md",
            ]
            .contains(&e.to_ascii_lowercase().as_str())
        })
}
fn ask(label: &str) -> R<String> {
    rpassword::prompt_password(label)
        .map_err(|_| "TERMINAL_REQUIRED")
        .and_then(|s| {
            if s.is_empty() {
                Err("EMPTY_INPUT")
            } else {
                Ok(s)
            }
        })
}
fn rpc(e: InvocationError) -> &'static str {
    if let InvocationError::Rpc(r) = e {
        if r.code == 420 {
            if let Some(sec) = r.value {
                eprintln!("wait_seconds={sec}");
            }
            return "FLOOD_WAIT";
        }
        if r.code == 401 {
            return "SESSION_INVALID";
        }
        if matches!(
            r.name.as_str(),
            "CHANNEL_PRIVATE" | "CHANNEL_INVALID" | "USERNAME_INVALID"
        ) {
            return "CHANNEL_UNAVAILABLE";
        }
    }
    "RPC_ERROR"
}
fn auth_error(e: SignInError) -> &'static str {
    match e {
        SignInError::Other(e) => rpc(e),
        SignInError::InvalidCode => "INVALID_CODE",
        SignInError::InvalidPassword(_) => "INVALID_PASSWORD",
        _ => "LOGIN_FAILED",
    }
}
fn state() -> R<PathBuf> {
    let home = env::var_os(if cfg!(windows) {
        "LOCALAPPDATA"
    } else {
        "HOME"
    })
    .ok_or("NO_HOME")?;
    let dir = PathBuf::from(home).join(".job-hunting-t1");
    if !dir.is_absolute() || dir.is_symlink() {
        return Err("UNSAFE_DIRECTORY");
    }
    let builder = fs::DirBuilder::new();
    #[cfg(unix)]
    let mut builder = builder;
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    if !dir.exists() {
        builder.create(&dir).map_err(|_| "CREATE_DIRECTORY")?;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if fs::metadata(&dir)
            .map_err(|_| "STATE")?
            .permissions()
            .mode()
            & 0o077
            != 0
        {
            return Err("UNSAFE_PERMISSIONS");
        }
    }
    Ok(dir)
}
async fn login(c: &Client) -> R<()> {
    let hash = env::var("TG_HASH").or_else(|_| ask("API hash: "))?;
    let phone = ask("Телефон отдельного аккаунта: ")?;
    let token = c
        .request_login_code(phone.trim(), hash.trim())
        .await
        .map_err(rpc)?;
    let code = ask("Код: ")?;
    match c.sign_in(&token, code.trim()).await {
        Err(SignInError::PasswordRequired(t)) => {
            c.check_password(t, ask("2FA: ")?)
                .await
                .map_err(auth_error)?;
        }
        other => {
            other.map_err(auth_error)?;
        }
    }
    Ok(())
}
async fn probe(c: &Client, dir: &Path, files: bool) -> R<()> {
    let input = ask("Один разрешённый @username (ввод скрыт): ")?;
    let name = username(input.trim()).ok_or("BAD_CHANNEL")?;
    let path = dir.join("channel.id");
    let pin = match fs::read_to_string(&path) {
        Ok(s) => Some(s.trim().parse::<i64>().map_err(|_| "BAD_PIN")?),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        _ => return Err("PIN_READ"),
    };
    let Some(Peer::Channel(channel)) = c.resolve_username(name).await.map_err(rpc)? else {
        return Err("CHANNEL_UNAVAILABLE");
    };
    if channel.kind() != Some(ChannelKind::Broadcast) || channel.raw.noforwards {
        return Err("RESTRICTED_OR_NOT_BROADCAST");
    }
    let id = channel.raw.id;
    if !allowed(pin, id) {
        return Err("CHANNEL_ID_CHANGED");
    }
    if pin.is_none() {
        eprintln!("Проверьте разрешённый канал @{name}, ID {id}. История пока не запрошена.");
        if ask("Для привязки введите этот ID: ")?.trim() != id.to_string() {
            return Err("CANCELLED");
        }
        use std::io::Write;
        let mut f = fs::File::create_new(path).map_err(|_| "PIN_CREATE")?;
        write!(f, "{id}").map_err(|_| "PIN_WRITE")?;
        f.sync_all().map_err(|_| "PIN_WRITE")?;
    }
    let peer = channel
        .to_ref()
        .await
        .map_err(|_| "PEER")?
        .ok_or("NO_PEER")?;
    let started = std::time::Instant::now();
    let cutoff = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| "CLOCK")?
        .as_secs() as i64
        - 7 * 86400;
    let mut before = 0;
    let mut keys = BTreeSet::new();
    let (mut fresh, mut old, mut skipped, mut pages) = (0, 0, 0, 0);
    let mut file = None;
    for _ in 0..2 {
        use tl::enums::messages::Messages;
        let response = c
            .invoke(&tl::functions::messages::GetHistory {
                peer: (&peer).into(),
                offset_id: before,
                offset_date: 0,
                add_offset: 0,
                limit: 10,
                max_id: 0,
                min_id: 0,
                hash: 0,
            })
            .await
            .map_err(rpc)?;
        let rows = match response {
            Messages::Messages(v) => v.messages,
            Messages::Slice(v) => v.messages,
            Messages::ChannelMessages(v) => v.messages,
            Messages::NotModified(_) => return Err("NO_PAGE"),
        };
        if rows.is_empty() {
            break;
        }
        if rows.len() > 10 {
            return Err("PAGE_LIMIT");
        }
        pages += 1;
        for raw in rows {
            let mid = raw.id();
            if mid <= 0 || (before != 0 && mid >= before) || !keys.insert(mid) {
                return Err("PAGE_ORDER");
            }
            before = mid;
            let tl::enums::Message::Message(m) = &raw else {
                skipped += 1;
                continue;
            };
            if !matches!(&m.peer_id, tl::enums::Peer::Channel(p) if p.channel_id == id) {
                return Err("WRONG_PEER");
            }
            if m.noforwards || m.ttl_period.is_some() {
                skipped += 1;
                continue;
            }
            let body = serde_json::to_vec(&serde_json::json!({"format_version":1,"message":&raw}))
                .map_err(|_| "JSON")?;
            let mut parsed: serde_json::Value =
                serde_json::from_slice(&body).map_err(|_| "JSON")?;
            let decoded: tl::enums::Message =
                serde_json::from_value(parsed["message"].take()).map_err(|_| "JSON")?;
            if decoded != raw {
                return Err("JSON_MISMATCH");
            }
            if i64::from(m.date) >= cutoff {
                fresh += 1
            } else {
                old += 1
            }
            if files
                && file.is_none()
                && let Some(tl::enums::MessageMedia::Document(d)) = &m.media
                && d.ttl_seconds.is_none()
                && !d.video
                && !d.voice
                && !d.round
                && matches!(d.document, Some(tl::enums::Document::Document(_)))
            {
                let doc = Document::from_raw_media(d.clone());
                if let (Some(name), Some(size)) = (doc.name(), doc.size())
                    && file_ok(name, size)
                {
                    file = Some((doc, size));
                }
            }
        }
    }
    let mut bytes = 0;
    let status = if let Some((doc, size)) = file {
        let mut chunks = c.iter_download(&doc);
        while let Some(chunk) = chunks.next().await.map_err(rpc)? {
            bytes += chunk.len();
            if bytes > MAX || bytes > size {
                return Err("FILE_LIMIT");
            }
        }
        if bytes != size {
            return Err("FILE_SIZE");
        }
        "verified_size"
    } else if files {
        "no_candidate"
    } else {
        "disabled"
    };
    println!(
        "OK pinned=true pages={pages} fresh={fresh} older={old} skipped={skipped} file={status} bytes={bytes} elapsed_ms={}",
        started.elapsed().as_millis()
    );
    Ok(())
}
async fn run() -> R<()> {
    let args: Vec<_> = env::args().skip(1).collect();
    if args.len() != 1
        || !matches!(
            args[0].as_str(),
            "login"
                | "check"
                | "check-file"
                | "pdf-test"
                | "missing-test"
                | "empty-test"
                | "page-test"
        )
    {
        return Err(
            "usage: t1-probe login | check | check-file | pdf-test | missing-test | empty-test | page-test",
        );
    }
    let mode = &args[0];
    let dir = state()?;
    let db = dir.join("test.sqlite");
    if mode != "login" && !db.is_file() {
        return Err("LOGIN_REQUIRED");
    }
    let api_id = env::var("TG_ID")
        .or_else(|_| ask("API ID: "))?
        .trim()
        .parse::<i32>()
        .map_err(|_| "BAD_API_ID")?;
    if api_id <= 0 {
        return Err("BAD_API_ID");
    }
    let s = Arc::new(SqliteSession::open(db).await.map_err(|_| "SESSION_OPEN")?);
    let SenderPool { runner, handle, .. } = SenderPool::with_configuration(
        s,
        api_id,
        ConnectionParams {
            retry_policy: Box::new(NoRetries),
            ..Default::default()
        },
    );
    let c = Client::new(handle.clone());
    let job = tokio::spawn(runner.run());
    let result = async {
        let valid = c.is_authorized().await.map_err(rpc)?;
        if mode == "login" {
            if !valid {
                login(&c).await?;
            }
            println!("OK session={}", if valid { "restored" } else { "created" });
            Ok(())
        } else if !valid {
            Err("LOGIN_REQUIRED")
        } else if mode.ends_with("-test") {
            extra::run(&c, &dir, mode).await
        } else {
            probe(&c, &dir, mode == "check-file").await
        }
    }
    .await;
    handle.quit();
    job.await.map_err(|_| "RUNNER")?;
    result
}
#[tokio::main]
async fn main() -> std::process::ExitCode {
    std::panic::set_hook(Box::new(|_| eprintln!("FAILED INTERNAL")));
    match run().await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("FAILED {e}");
            std::process::ExitCode::FAILURE
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn single_channel() {
        for x in ["abcde", "@abcde", "https://t.me/abcde"] {
            assert_eq!(username(x), Some("abcde"))
        }
        for x in [
            "",
            "@a @b",
            "a,b",
            "https://t.me/abcde/1",
            "https://t.me/+invite",
            "../foo",
            "@a\nb",
        ] {
            assert_eq!(username(x), None)
        }
    }
    #[test]
    fn pin() {
        assert!(allowed(None, 123));
        assert!(allowed(Some(123), 123));
        assert!(!allowed(Some(123), 456));
        assert!(!allowed(None, 0));
    }
    #[test]
    fn files() {
        assert!(file_ok("A.PDF", 20_000_000));
        assert!(!file_ok("a.pdf", 20_000_001));
        assert!(!file_ok("a.pdf.exe", 3));
        assert!(!file_ok("pdf", 3));
    }
    #[tokio::test]
    async fn cached_channel() {
        use grammers_session::{
            Session,
            storages::SqliteSession,
            types::{ChannelKind, PeerAuth, PeerId, PeerInfo},
        };
        let dir = std::env::temp_dir().join(format!("t1-channel-{}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        let db = dir.join("test.sqlite");
        {
            let s = SqliteSession::open(&db).await.unwrap();
            for (id, hash) in [(123, Some(7)), (123, None), (456, Some(9))] {
                s.cache_peer(PeerInfo::Channel {
                    id,
                    auth: hash.map(PeerAuth::from_hash),
                    kind: Some(ChannelKind::Broadcast),
                })
                .await
                .unwrap();
            }
        }
        {
            let s = SqliteSession::open(&db).await.unwrap();
            for (id, hash) in [(123, 7), (456, 9)] {
                let key = PeerId::channel(id).unwrap();
                let p = s.peer(key).await.unwrap().unwrap();
                assert_eq!(p.id(), key);
                assert_eq!(p.auth().unwrap().hash(), hash);
            }
        }
        std::fs::remove_dir_all(dir).unwrap();
    }
}
