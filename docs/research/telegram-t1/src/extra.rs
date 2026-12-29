//! Ограниченные сетевые проверки #17. Файлы и тексты сообщений в журнал не выводятся.
use super::*;
use std::io::{self, Write};
use std::time::Instant;

// Параметры разрешённой сетевой проверки задаёт оператор локально.

fn unpack(r: tl::enums::messages::Messages) -> R<Vec<tl::enums::Message>> {
    use tl::enums::messages::Messages::*;
    match r {
        Messages(v) => Ok(v.messages),
        Slice(v) => Ok(v.messages),
        ChannelMessages(v) => Ok(v.messages),
        NotModified(_) => Err("NO_PAGE"),
    }
}

fn verify_pdf(data: &[u8], expected: usize) -> R<()> {
    if data.len() != expected || expected > MAX {
        return Err("FILE_SIZE");
    }
    let tail = &data[data.len().saturating_sub(1024)..];
    if !data.starts_with(b"%PDF-")
        || !tail.trim_ascii_end().ends_with(b"%%EOF")
        || !tail.windows(9).any(|w| w == b"startxref")
    {
        return Err("PDF_MARKERS");
    }
    Ok(())
}

async fn pdf(c: &Client) -> R<()> {
    let pdf_channel = env::var("T1_PDF_CHANNEL").map_err(|_| "CHANNEL_REQUIRED")?;
    let pdf_end = env::var("T1_PDF_END")
        .map_err(|_| "SAMPLE_REQUIRED")?
        .parse::<i32>()
        .map_err(|_| "BAD_OFFSET")?;
    let pdf_bytes = env::var("T1_PDF_BYTES")
        .map_err(|_| "SAMPLE_REQUIRED")?
        .parse::<usize>()
        .map_err(|_| "FILE_SIZE")?;
    if pdf_end <= 0 || pdf_bytes == 0 || pdf_bytes > MAX {
        return Err("BAD_SAMPLE");
    }
    let Some(Peer::Channel(channel)) = c.resolve_username(&pdf_channel).await.map_err(rpc)? else {
        return Err("CHANNEL_UNAVAILABLE");
    };
    if channel.kind() != Some(ChannelKind::Broadcast) || channel.raw.noforwards {
        return Err("RESTRICTED_OR_NOT_BROADCAST");
    }
    let id = channel.raw.id;
    eprintln!("Подтверждаемый ID канала: {id}");
    if ask("Подтвердите ID для проверки одного PDF: ")?.trim() != id.to_string()
    {
        return Err("CANCELLED");
    }
    let peer = channel
        .to_ref()
        .await
        .map_err(|_| "PEER")?
        .ok_or("NO_PEER")?;
    let rows = unpack(
        c.invoke(&tl::functions::messages::Search {
            peer: peer.into(),
            q: String::new(),
            from_id: None,
            saved_peer_id: None,
            saved_reaction: None,
            top_msg_id: None,
            filter: tl::enums::MessagesFilter::InputMessagesFilterDocument,
            min_date: 0,
            max_date: pdf_end,
            offset_id: 0,
            add_offset: 0,
            limit: 20,
            max_id: 0,
            min_id: 0,
            hash: 0,
        })
        .await
        .map_err(rpc)?,
    )?;
    for raw in rows {
        let tl::enums::Message::Message(m) = raw else {
            continue;
        };
        if !matches!(m.peer_id,tl::enums::Peer::Channel(p) if p.channel_id==id) {
            return Err("WRONG_PEER");
        }
        if m.noforwards || m.ttl_period.is_some() || m.date >= pdf_end {
            continue;
        }
        let Some(tl::enums::MessageMedia::Document(d)) = m.media else {
            continue;
        };
        if d.ttl_seconds.is_some()
            || d.video
            || d.voice
            || d.round
            || !matches!(d.document, Some(tl::enums::Document::Document(_)))
        {
            continue;
        }
        let doc = Document::from_raw_media(d);
        if doc.size() != Some(pdf_bytes)
            || !doc
                .name()
                .is_some_and(|s| s.to_ascii_lowercase().ends_with(".pdf"))
            || doc.mime_type() != Some("application/pdf")
        {
            continue;
        }
        let start = Instant::now();
        let mut buf = Vec::with_capacity(pdf_bytes);
        let mut chunks = c.iter_download(&doc);
        let mut n = 0;
        while let Some(chunk) = chunks.next().await.map_err(rpc)? {
            if chunk.len() > pdf_bytes - buf.len() {
                return Err("FILE_LIMIT");
            }
            buf.extend_from_slice(&chunk);
            n += 1;
        }
        verify_pdf(&buf, pdf_bytes)?;
        println!(
            "OK pdf=verified size={} chunks={n} elapsed_ms={}",
            buf.len(),
            start.elapsed().as_millis()
        );
        return Ok(());
    }
    Err("NO_MATCHING_DOCUMENT")
}

pub async fn run(c: &Client, dir: &Path, mode: &str) -> R<()> {
    if mode == "pdf-test" {
        return pdf(c).await;
    }
    if mode == "missing-test" {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| "CLOCK")?
            .as_nanos();
        let name = format!("tprobe{nonce:x}");
        return match c.resolve_username(&name).await.map_err(rpc)? {
            None => Err("CHANNEL_UNAVAILABLE"),
            Some(_) => Err("UNEXPECTED_PEER"),
        };
    }
    let pin = fs::read_to_string(dir.join("channel.id"))
        .map_err(|_| "PIN_REQUIRED")?
        .trim()
        .parse::<i64>()
        .map_err(|_| "BAD_PIN")?;
    let sample_channel = env::var("T1_SAMPLE_CHANNEL").map_err(|_| "CHANNEL_REQUIRED")?;
    let sample_end = if mode == "empty-test" {
        0
    } else {
        let end = env::var("T1_SAMPLE_END")
            .map_err(|_| "SAMPLE_REQUIRED")?
            .parse::<i32>()
            .map_err(|_| "BAD_OFFSET")?;
        if end <= 0 {
            return Err("BAD_OFFSET");
        }
        end
    };
    let Some(Peer::Channel(channel)) = c.resolve_username(&sample_channel).await.map_err(rpc)?
    else {
        return Err("CHANNEL_UNAVAILABLE");
    };
    if channel.raw.id != pin
        || pin <= 0
        || channel.kind() != Some(ChannelKind::Broadcast)
        || channel.raw.noforwards
    {
        return Err("CHANNEL_MISMATCH");
    }
    let peer = channel
        .to_ref()
        .await
        .map_err(|_| "PEER")?
        .ok_or("NO_PEER")?;
    let empty = mode == "empty-test";
    let mut before = if empty {
        0
    } else {
        env::var("T1_BEFORE")
            .map_err(|_| "DRIVER_REQUIRED")?
            .parse::<i32>()
            .map_err(|_| "BAD_OFFSET")?
    };
    if before < 0 {
        return Err("BAD_OFFSET");
    }
    let pages = if empty || before != 0 { 1 } else { 2 };
    for page in 0..pages {
        let rows = unpack(
            c.invoke(&tl::functions::messages::GetHistory {
                peer: (&peer).into(),
                offset_id: before,
                offset_date: if before == 0 && !empty { sample_end } else { 0 },
                add_offset: 0,
                limit: 10,
                max_id: if empty { 2_100_000_002 } else { 0 },
                min_id: if empty { 2_099_999_999 } else { 0 },
                hash: 0,
            })
            .await
            .map_err(rpc)?,
        )?;
        if empty {
            if !rows.is_empty() {
                return Err("EXPECTED_EMPTY");
            }
            println!("OK empty=true");
            return Ok(());
        }
        if rows.len() != 10 {
            return Err("UNEXPECTED_COUNT");
        }
        for raw in rows {
            let tl::enums::Message::Message(m) = raw else {
                return Err("NOT_POST");
            };
            if m.id <= 0
                || before != 0 && m.id >= before
                || m.date >= sample_end
                || m.noforwards
                || m.ttl_period.is_some()
                || !matches!(m.peer_id,tl::enums::Peer::Channel(p) if p.channel_id==pin)
            {
                return Err("INVALID_ROW");
            }
            before = m.id;
            // Только для родительского теста по анонимному каналу. Нет текста и данных доступа.
            println!("ROW {} {}", m.id, m.date);
        }
        println!("PAGE {page}");
        io::stdout().flush().map_err(|_| "PIPE")?;
        let mut ack = String::new();
        io::stdin().read_line(&mut ack).map_err(|_| "PIPE")?;
        if ack.trim() != "ACK" {
            return Err("NO_ACK");
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use grammers_client::sender::{RetryContext, RetryPolicy, RpcError};
    use std::time::Duration;

    fn injected(code: i32, name: &str) -> InvocationError {
        let ctx = RetryContext {
            fail_count: 1.try_into().unwrap(),
            slept_so_far: Duration::ZERO,
            error: InvocationError::Rpc(RpcError::from(tl::types::RpcError {
                error_code: code,
                error_message: name.into(),
            })),
        };
        assert!(NoRetries.should_retry(&ctx).is_break());
        ctx.error
    }

    #[test]
    fn flood_wait_reaches_caller() {
        let err = injected(420, "FLOOD_WAIT_60");
        let InvocationError::Rpc(ref r) = err else {
            panic!("RPC expected")
        };
        assert_eq!(r.name, "FLOOD_WAIT");
        assert_eq!(r.value, Some(60));
        let seconds = u64::from(r.value.unwrap());
        assert_eq!(rpc(err), "FLOOD_WAIT");
        // Виртуальные часы. Модель очереди вне библиотеки сохраняет срок, а не оставшуюся задержку.
        let start = 1_800_000_000u64;
        let persisted = serde_json::to_vec(&(start + seconds)).unwrap();
        let until: u64 = serde_json::from_slice(&persisted).unwrap();
        let schedule = [0, 15, 59, 60, 61]
            .into_iter()
            .map(|dt| start + dt)
            .filter(|&now| now >= until)
            .take(1)
            .collect::<Vec<_>>();
        assert_eq!(schedule, [start + 60]);
    }

    #[test]
    fn unavailable_is_terminal() {
        for name in ["CHANNEL_PRIVATE", "CHANNEL_INVALID", "USERNAME_INVALID"] {
            assert_eq!(rpc(injected(400, name)), "CHANNEL_UNAVAILABLE")
        }
        assert_eq!(rpc(injected(401, "SESSION_REVOKED")), "SESSION_INVALID");
        assert_eq!(rpc(injected(400, "FILE_REFERENCE_EXPIRED")), "RPC_ERROR");
    }

    #[test]
    fn reject_incomplete_pdf() {
        let data = b"%PDF-1.7\nstartxref\n42\n%%EOF\n";
        assert_eq!(verify_pdf(data, data.len()), Ok(()));
        assert_eq!(
            verify_pdf(&data[..data.len() - 1], data.len()),
            Err("FILE_SIZE")
        );
        assert_eq!(verify_pdf(&data[1..], data.len() - 1), Err("PDF_MARKERS"));
        assert_eq!(verify_pdf(&data[..10], 10), Err("PDF_MARKERS"));
        assert_eq!(verify_pdf(&[], data.len()), Err("FILE_SIZE"));
    }
}
