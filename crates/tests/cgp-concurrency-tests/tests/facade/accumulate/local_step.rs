use std::rc::Rc;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use futures_lite::{future, stream};

#[cgp_impl(new Add)]
impl Handler<(), (u32, u32)> for ErrorOnly<()> {
    type Output = u32;

    async fn handle(&self, _: PhantomData<()>, (sum, item): (u32, u32)) -> Result<u32, ()> {
        let item = Rc::new(item);
        future::yield_now().await;
        Ok(sum + *item)
    }
}

fn local_fold(app: &ErrorOnly<()>) -> impl Future<Output = Result<u32, ()>> {
    Fold::<Add>::handle(app, PhantomData, (1, StreamInput(stream::iter([2, 3]))))
}

#[test]
fn runs_with_an_rc_held_by_the_step() {
    assert_eq!(future::block_on(local_fold(&ErrorOnly::default())), Ok(6));
}
