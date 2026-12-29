pub mod load;
pub mod registry;

use telegram_domain::Session;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Configuration,
    Busy,
    Storage,
    SessionInvalid,
    ChannelUnavailable,
    FloodWait(Option<u32>),
    Input,
    InvalidCode,
    InvalidPassword,
    LoginFailed,
    Rpc,
    Runner,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Command {
    Login,
    Check,
}

pub enum Field {
    Phone,
    Code,
    Password,
}

pub trait Input {
    fn read(&self, field: Field) -> Result<String, Error>;
}

#[allow(async_fn_in_trait)]
pub trait Telegram {
    type Token;
    type Challenge;
    async fn authorized(&self) -> Result<bool, Error>;
    async fn request(&self, phone: &str) -> Result<Self::Token, Error>;
    async fn sign_in(
        &self,
        token: Self::Token,
        code: &str,
    ) -> Result<Option<Self::Challenge>, Error>;
    async fn password(&self, challenge: Self::Challenge, password: String) -> Result<(), Error>;
}

pub async fn authorize(
    client: &impl Telegram,
    input: &impl Input,
    command: Command,
) -> Result<Session, Error> {
    if client.authorized().await? {
        return Ok(Session::Restored);
    }
    if matches!(command, Command::Check) {
        return Err(Error::SessionInvalid);
    }
    let token = client.request(input.read(Field::Phone)?.trim()).await?;
    if let Some(challenge) = client
        .sign_in(token, input.read(Field::Code)?.trim())
        .await?
    {
        client
            .password(challenge, input.read(Field::Password)?)
            .await?;
    }
    Ok(Session::Created)
}
