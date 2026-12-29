use grammers_client::sender::*;
use grammers_session::{Session, storages::SqliteSession};
use grammers_tl_types as tl;
use serde_json::json;
use std::{collections::BTreeSet, ops::ControlFlow, time::Duration};

#[derive(Default)]
struct Window {
    low: i32,
    high: i32,
    before: Option<i32>,
    keys: BTreeSet<i32>,
}
impl Window {
    fn step(&mut self, source: &[i32], acknowledged: bool) {
        let page: Vec<_> = source
            .iter()
            .rev()
            .copied()
            .filter(|&id| id > self.low && id <= self.high && self.before.is_none_or(|p| id < p))
            .take(100)
            .collect();
        if !acknowledged {
            return;
        }
        self.keys.extend(&page);
        self.before = page.last().copied();
        if page.is_empty() {
            self.low = self.high;
        }
    }
}
#[test]
fn interrupted() {
    let ids: Vec<_> = (101..=301).collect();
    let mut w = Window {
        low: 100,
        high: 300,
        ..Default::default()
    };
    w.step(&ids, true);
    assert_eq!(w.keys, (201..=300).collect());
    assert_eq!((w.low, w.before), (100, Some(201)));
    let Window {
        low,
        high,
        before,
        keys,
    } = w;
    let mut resumed = Window {
        low,
        high,
        before,
        keys,
    };
    resumed.step(&ids, false);
    assert_eq!((resumed.low, resumed.before), (100, Some(201)));
    resumed.step(&ids, true);
    assert_eq!(resumed.keys, (101..=300).collect());
    assert_eq!(resumed.low, 100);
    resumed.step(&ids, true);
    assert_eq!(resumed.low, 300);
}

#[tokio::test]
async fn session_reopen() {
    let dir = std::env::temp_dir().join(format!("t1-{}", std::process::id()));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("synthetic.sqlite");
    {
        let session = SqliteSession::open(&path).await.unwrap();
        session.set_home_dc_id(4).await.unwrap();
    }
    {
        let reopened = SqliteSession::open(&path).await.unwrap();
        assert_eq!(reopened.home_dc_id().unwrap(), 4);
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn rpc() {
    let error = |code, msg: &str| {
        InvocationError::Rpc(RpcError::from(tl::types::RpcError {
            error_code: code,
            error_message: msg.into(),
        }))
    };
    let ctx = |error| RetryContext {
        fail_count: 1.try_into().unwrap(),
        slept_so_far: Duration::ZERO,
        error,
    };
    let wait = ctx(error(420, "FLOOD_WAIT_60"));
    assert_eq!(
        AutoSleep::default().should_retry(&wait),
        ControlFlow::Continue(Duration::from_secs(60))
    );
    assert!(NoRetries.should_retry(&wait).is_break());
    assert!(
        AutoSleep::default()
            .should_retry(&ctx(error(400, "CHANNEL_PRIVATE")))
            .is_break()
    );
}

#[test]
fn raw_json() {
    let raw:tl::enums::Message=serde_json::from_value(json!({"Message":{
"out":false,"mentioned":false,"media_unread":false,"silent":false,"post":true,"from_scheduled":false,
"legacy":false,"edit_hide":false,"pinned":false,"noforwards":false,"invert_media":false,"offline":false,
"video_processing_pending":false,"paid_suggested_post_stars":false,"paid_suggested_post_ton":false,
"id":42,"peer_id":{"Channel":{"channel_id":123}},"date":100,"message":"Тест\n 🦀","grouped_id":9007199254740993_i64,
"media":{"Document":{"nopremium":false,"spoiler":false,"video":false,"round":false,"voice":false,
"document":{"Document":{"id":7,"access_hash":0,"file_reference":[1,2],"date":100,"mime_type":"text/plain","size":3,"dc_id":4,"attributes":[]}}}}
}})).unwrap();
    let encode = |m: &tl::enums::Message| {
        serde_json::to_vec(&json!({"format_version":1,"message":m})).unwrap()
    };
    let bytes = encode(&raw);
    let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["format_version"], 1);
    let copy: tl::enums::Message = serde_json::from_value(value["message"].clone()).unwrap();
    assert_eq!(copy, raw);
    assert_eq!(encode(&copy), bytes);
}

// Проверка сигнатур компилятором. Функция не вызывается.
#[allow(dead_code)]
async fn cli(
    c: &grammers_client::Client,
    phone: &str,
    hash: &str,
    code: &str,
    password: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    if !c.is_authorized().await? {
        let token = c.request_login_code(phone, hash).await?;
        match c.sign_in(&token, code).await {
            Err(grammers_client::SignInError::PasswordRequired(t)) => {
                c.check_password(t, password).await?;
            }
            other => {
                other?;
            }
        }
    }
    Ok(())
}

#[test]
fn two_passes() {
    // (ID канала, возраст в секундах, ID сообщения, служебное)
    let week = 7 * 86400;
    let posts = [
        (7, 0, 50, false),
        (7, week, 49, false),
        (7, week + 1, 47, false),
        (8, week * 2, 42, false),
        (7, 0, 51, true),
    ];
    let mut output = vec![];
    let mut seen = BTreeSet::new();
    for fresh in [true, false] {
        for (_name, id) in [("old", 7), ("new", 7), ("old", 8), ("empty", 9)] {
            if !seen.insert((fresh, id)) {
                continue;
            }
            for &(peer, age, msg, service) in &posts {
                if peer == id && !service && (age <= week) == fresh {
                    output.push((id, msg));
                }
            }
        }
    }
    assert_eq!(output, [(7, 50), (7, 49), (7, 47), (8, 42)]);
    assert_eq!(seen.len(), 6);
}

#[test]
fn attachment() {
    fn receive(name: &str, stream: impl std::io::Read) -> std::io::Result<Option<usize>> {
        let Some((_, ext)) = name.rsplit_once('.') else {
            return Ok(None);
        };
        if ![
            "pdf", "doc", "docx", "xls", "xlsx", "txt", "rtf", "csv", "md",
        ]
        .contains(&ext.to_ascii_lowercase().as_str())
        {
            return Ok(None);
        }
        let n = std::io::copy(&mut stream.take(20_000_001), &mut std::io::sink())?;
        Ok((n <= 20_000_000).then_some(n as usize))
    }
    use std::io::{Read, repeat};
    assert_eq!(
        receive("a.PDF", repeat(0).take(20_000_000)).unwrap(),
        Some(20_000_000)
    );
    assert_eq!(receive("a.pdf", repeat(0)).unwrap(), None);
    assert_eq!(receive("a.jpg", repeat(0)).unwrap(), None);
}

#[allow(dead_code)]
async fn api(
    c: &grammers_client::Client,
    peer: tl::enums::InputPeer,
    media: &grammers_client::media::Media,
    path: &std::path::Path,
) -> Result<(), InvocationError> {
    let _page = c
        .invoke(&tl::functions::messages::GetHistory {
            peer,
            offset_id: 201,
            offset_date: 0,
            add_offset: 0,
            limit: 100,
            max_id: 0,
            min_id: 100,
            hash: 0,
        })
        .await?;
    c.download_media(media, path).await
}

#[test]
fn auth_model() {
    fn run(valid: Option<bool>, two_factor: bool) -> Vec<&'static str> {
        match valid {
            Some(true) => vec!["resume"],
            Some(false) => vec!["FAILED"],
            None => {
                let mut flow = vec!["phone", "code"];
                if two_factor {
                    flow.push("2FA")
                }
                flow.push("save");
                flow
            }
        }
    }
    assert_eq!(run(None, true), ["phone", "code", "2FA", "save"]);
    assert_eq!(run(None, false), ["phone", "code", "save"]);
    assert_eq!(run(Some(true), false), ["resume"]);
    assert_eq!(run(Some(false), false), ["FAILED"]);
}
