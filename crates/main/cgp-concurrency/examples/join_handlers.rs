extern crate cgp_core as cgp;

use core::convert::Infallible;

use cgp::prelude::*;
use cgp_concurrency::JoinHandlers;
use cgp_handler::{
    AsyncComputerComponent, CanComputeAsync, Handler, HandlerComponent, ReturnInput,
};

struct Editor;
impl HasErrorType for Editor {
    type Error = Infallible;
}

#[cgp_impl(new CountWords)]
impl Handler<(), &str> for Editor {
    type Output = usize;

    async fn handle(&self, _: PhantomData<()>, body: &str) -> Result<usize, Infallible> {
        Ok(body.split_whitespace().count())
    }
}

delegate_and_check_components! {
    Editor {
        #[check_params(((), Product![&'static str, &'static str]))]
        AsyncComputerComponent: JoinHandlers<Product![ReturnInput, CountWords]>,
    }
}

fn main() {
    let draft = String::from("Release notes\nBuilds now run concurrently.");
    let (title, body) = draft.split_once('\n').unwrap();
    let summary = Editor.compute_async(PhantomData::<()>, product![title, body]);
    let product![title, words] = futures_lite::future::block_on(summary);

    let (title, words) = (title.unwrap(), words.unwrap());
    assert_eq!((title, words), ("Release notes", 4));
    println!("{title} ({words} words)");
}
