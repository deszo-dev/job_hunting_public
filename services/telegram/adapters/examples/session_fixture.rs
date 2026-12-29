//! Офлайн-проверка в одноразовом томе CI. В рабочий образ не входит.
use grammers_session::{Session, storages::SqliteSession};
use std::{env, fs::File, path::Path};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = Path::new("/var/lib/telegram-session/private");
    let guard = File::options().write(true).open(dir.join("access.lock"))?;
    guard.try_lock()?;
    let path = dir.join("telegram.session");
    match env::args().nth(1).as_deref() {
        Some("write") if !path.exists() => {
            SqliteSession::open(path).await?.set_home_dc_id(4).await?;
        }
        Some("read") if path.is_file() => {
            assert_eq!(SqliteSession::open(path).await?.home_dc_id()?, 4);
        }
        Some("hold") => {
            File::create(dir.join("ready"))?;
            std::thread::sleep(std::time::Duration::from_secs(90));
        }
        _ => return Err("unexpected fixture state".into()),
    }
    Ok(())
}
