use std::cell::RefCell;
use telegram_application::{Command, Error, Field, Input, Telegram, authorize};
use telegram_domain::Session;

struct Fake {
    status: Result<bool, Error>,
    two_factor: bool,
    calls: RefCell<String>,
}
impl Input for Fake {
    fn read(&self, field: Field) -> Result<String, Error> {
        self.calls.borrow_mut().push(match field {
            Field::Phone => 'p',
            Field::Code => 'c',
            Field::Password => 's',
        });
        Ok("test".into())
    }
}
impl Telegram for Fake {
    type Token = ();
    type Challenge = ();
    async fn authorized(&self) -> Result<bool, Error> {
        self.calls.borrow_mut().push('?');
        self.status
    }
    async fn request(&self, _: &str) -> Result<(), Error> {
        self.calls.borrow_mut().push('R');
        Ok(())
    }
    async fn sign_in(&self, _: (), _: &str) -> Result<Option<()>, Error> {
        self.calls.borrow_mut().push('L');
        Ok(self.two_factor.then_some(()))
    }
    async fn password(&self, _: (), _: String) -> Result<(), Error> {
        self.calls.borrow_mut().push('P');
        Ok(())
    }
}

#[tokio::test]
async fn login_and_check() {
    use Command::{Check, Login};
    let wait = Error::FloodWait(Some(60));
    for (status, two_factor, command, expected, calls) in [
        (Ok(true), false, Login, Ok(Session::Restored), "?"),
        (Ok(true), false, Check, Ok(Session::Restored), "?"),
        (Ok(false), false, Check, Err(Error::SessionInvalid), "?"),
        (Ok(false), false, Login, Ok(Session::Created), "?pRcL"),
        (Ok(false), true, Login, Ok(Session::Created), "?pRcLsP"),
        (Err(wait), false, Login, Err(wait), "?"),
    ] {
        let fake = Fake {
            status,
            two_factor,
            calls: RefCell::default(),
        };
        assert_eq!(authorize(&fake, &fake, command).await, expected);
        assert_eq!(fake.calls.into_inner(), calls);
    }
}
