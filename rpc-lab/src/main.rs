mod transport;
use std::{collections::HashMap, env, time::Duration};
use transport::*;

include!(concat!(env!("OUT_DIR"), "/jobs.v1.rs"));

#[cfg(feature = "manual")]
include!("manual.rs");

#[derive(Default)]
struct Store(HashMap<String, String>);

impl OperationsService for Store {
    fn create(&mut self, req: CreateRequest) -> Rpc<CreateResponse> {
        let key = req.request_id;
        println!("call {key}");
        if key.trim().is_empty() {
            return Err(Fault::Invalid);
        }
        if let Some(id) = self.0.get(&key) {
            return Ok(CreateResponse {
                operation_id: id.clone(),
            });
        }
        let operation_id = format!("{}-{key}", self.0.len() + 1);
        let drop_reply = key.starts_with("drop-");
        self.0.insert(key, operation_id.clone());
        println!("write {operation_id}");
        if drop_reply {
            return Err(Fault::DropReply);
        }
        Ok(CreateResponse { operation_id })
    }

    fn get(&mut self, req: GetRequest) -> Rpc<GetResponse> {
        if !self.0.values().any(|id| id == &req.operation_id) {
            return Err(Fault::Missing);
        }
        Ok(GetResponse {
            operation_id: req.operation_id,
            state: "готово".into(),
            saved_messages: 9_007_199_254_740_993,
            #[cfg(feature = "next")]
            note: "новое".into(),
            ..Default::default()
        })
    }

    #[cfg(feature = "next")]
    fn cancel(&mut self, req: GetRequest) -> Rpc<GetResponse> {
        Ok(GetResponse {
            state: "stub".into(),
            ..self.get(req)?
        })
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), async_nats::Error> {
    let nc = async_nats::ConnectOptions::new()
        .request_timeout(Some(Duration::from_millis(800)))
        .connect(env::var("NATS_URL")?)
        .await?;
    let mut args = env::args().skip(1);
    let command = args.next().ok_or("missing command")?;
    if command == "serve" {
        return serve(&nc, Store::default()).await;
    }
    let client = OperationsServiceClient(nc);
    let id = args.next().ok_or("missing id")?;
    let result = match command.as_str() {
        "create" => client
            .create(CreateRequest { request_id: id })
            .await
            .map(|r| r.operation_id),
        "get" => client
            .get(GetRequest { operation_id: id })
            .await
            .map(|r| format!("{} {}", r.state, r.saved_messages)),
        #[cfg(feature = "next")]
        "cancel" => client
            .cancel(GetRequest { operation_id: id })
            .await
            .map(|r| r.state),
        _ => return Err("unknown command".into()),
    };
    println!("{}", result.unwrap_or_else(|e| e.to_string()));
    Ok(())
}
