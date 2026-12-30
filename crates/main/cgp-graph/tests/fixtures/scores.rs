use cgp::prelude::*;
use cgp_handler::{Handler, HandlerComponent};

struct App;
struct Evaluate;
type Score = u32;
type Request = (Score, Score);

impl HasErrorType for App {
    type Error = ();
}

#[cgp_impl(new Primary)]
impl Handler<Evaluate, Request> for App {
    type Output = Score;

    async fn handle(&self, _: PhantomData<Evaluate>, request: Request) -> Result<Score, ()> {
        Ok(request.0)
    }
}

#[cgp_impl(new Backup)]
impl Handler<Evaluate, Request> for App {
    type Output = Score;

    async fn handle(&self, _: PhantomData<Evaluate>, request: Request) -> Result<Score, ()> {
        Ok(request.1)
    }
}

#[cgp_impl(new Compare)]
impl Handler<Evaluate, Product![Score, Score]> for App {
    type Output = bool;

    async fn handle(
        &self,
        _: PhantomData<Evaluate>,
        scores: Product![Score, Score],
    ) -> Result<bool, ()> {
        let product![first, second] = scores;
        Ok(first > second)
    }
}
