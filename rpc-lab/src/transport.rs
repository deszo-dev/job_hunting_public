use async_nats::{Client, HeaderMap, Message, RequestErrorKind};
use futures_util::{
    StreamExt,
    stream::{BoxStream, SelectAll},
};
use prost::Message as Proto;

const CODE: &str = "Nats-Service-Error-Code";
#[derive(Debug)]
pub enum Fault {
    Invalid,
    Missing,
    NoResponders,
    Timeout,
    DropReply,
    Other(String),
}
pub type Rpc<T> = Result<T, Fault>;

impl std::fmt::Display for Fault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Invalid => "400",
            Self::Missing => "404",
            Self::NoResponders => "NO_RESPONDERS",
            Self::Timeout => "TIMEOUT",
            Self::DropReply => "DROP",
            Self::Other(s) => s,
        })
    }
}

pub async fn call<I: Proto, O: Proto + Default>(
    nc: &Client,
    subject: &'static str,
    input: I,
) -> Rpc<O> {
    let msg = nc
        .request(subject, input.encode_to_vec().into())
        .await
        .map_err(|e| match e.kind() {
            RequestErrorKind::NoResponders => Fault::NoResponders,
            RequestErrorKind::TimedOut => Fault::Timeout,
            _ => Fault::Other(e.to_string()),
        })?;
    if let Some(code) = msg.headers.as_ref().and_then(|h| h.get(CODE)) {
        return Err(match code.as_str() {
            "400" => Fault::Invalid,
            "404" => Fault::Missing,
            s => Fault::Other(s.into()),
        });
    }
    O::decode(msg.payload).map_err(|e| Fault::Other(e.to_string()))
}

type Dispatch<S> = Box<dyn FnOnce(&mut S) -> Rpc<Vec<u8>> + Send>;
pub type Streams<S> = SelectAll<BoxStream<'static, (Message, Dispatch<S>)>>;

pub async fn register<S: 'static, I: Proto + Default + 'static, O: Proto + 'static>(
    streams: &mut Streams<S>,
    nc: &Client,
    subject: &'static str,
    handler: fn(&mut S, I) -> Rpc<O>,
) -> Result<(), async_nats::Error> {
    let sub = nc.queue_subscribe(subject, "lab".into()).await?;
    streams.push(
        sub.map(move |msg| {
            let data = msg.payload.clone();
            let dispatch: Dispatch<S> = Box::new(move |state| {
                let input = I::decode(data).map_err(|_| Fault::Invalid)?;
                handler(state, input).map(|r| r.encode_to_vec())
            });
            (msg, dispatch)
        })
        .boxed(),
    );
    Ok(())
}

pub async fn listen<S>(
    nc: &Client,
    mut state: S,
    mut streams: Streams<S>,
) -> Result<(), async_nats::Error> {
    nc.flush().await?;
    println!("ready");
    let mut stop = tokio::task::spawn_blocking(|| std::io::stdin().read_line(&mut String::new()));
    loop {
        tokio::select! {
            _ = &mut stop => break,
            Some((msg, dispatch)) = streams.next() => {
                let Some(reply) = msg.reply else {continue};
                match dispatch(&mut state) {
                    Ok(data) => nc.publish(reply,data.into()).await?,
                    Err(Fault::DropReply) => continue,
                    Err(e) => {
                        let mut headers = HeaderMap::new();
                        headers.insert(CODE,e.to_string().as_str());
                        nc.publish_with_headers(reply,headers,Default::default()).await?;
                    }
                }
            }
        }
    }
    nc.flush().await?;
    nc.drain().await?;
    Ok(())
}
