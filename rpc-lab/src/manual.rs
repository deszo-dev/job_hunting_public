const CREATE: &str = "jobs.v1.OperationsService.Create";
const GET: &str = "jobs.v1.OperationsService.Get";
#[cfg(feature = "next")]
const CANCEL: &str = "jobs.v1.OperationsService.Cancel";

trait OperationsService {
    fn create(&mut self, req: CreateRequest) -> Rpc<CreateResponse>;
    fn get(&mut self, req: GetRequest) -> Rpc<GetResponse>;
    #[cfg(feature = "next")]
    fn cancel(&mut self, req: GetRequest) -> Rpc<GetResponse>;
}

struct OperationsServiceClient(async_nats::Client);
impl OperationsServiceClient {
    async fn create(&self, req: CreateRequest) -> Rpc<CreateResponse> {
        call(&self.0, CREATE, req).await
    }
    async fn get(&self, req: GetRequest) -> Rpc<GetResponse> {
        call(&self.0, GET, req).await
    }
    #[cfg(feature = "next")]
    async fn cancel(&self, req: GetRequest) -> Rpc<GetResponse> {
        call(&self.0, CANCEL, req).await
    }
}

async fn serve<S: OperationsService + 'static>(
    nc: &async_nats::Client,
    state: S,
) -> Result<(), async_nats::Error> {
    let mut streams = Streams::new();
    register(&mut streams, nc, CREATE, S::create).await?;
    register(&mut streams, nc, GET, S::get).await?;
    #[cfg(feature = "next")]
    register(&mut streams, nc, CANCEL, S::cancel).await?;
    listen(nc, state, streams).await
}
