extern crate cgp_core as cgp;

use core::convert::Infallible;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;

type Editor = ErrorOnly<Infallible>;

#[cgp_impl(new CountWords)]
impl Handler<(), &str> for Editor {
    type Output = usize;

    async fn handle(&self, _: PhantomData<()>, body: &str) -> Result<usize, Infallible> {
        Ok(body.split_whitespace().count())
    }
}

fn main() {
    let draft = String::from("Release notes\nBuilds now run concurrently.");
    // Both inputs borrow from the draft.
    let (title, body) = draft.split_once('\n').unwrap();
    let editor = Editor::default();
    // ReturnInput keeps the title slice. CountWords reads the body.
    let summary =
        JoinHandlers::<Product![ReturnInput, CountWords]>::join(&editor, product![title, body]);
    // Drive both handlers in the caller’s task and unpack their ordered results.
    let product![title, words] = futures_lite::future::block_on(summary);

    let (title, words) = (title.unwrap(), words.unwrap());
    assert_eq!((title, words), ("Release notes", 4));
    println!("{title} ({words} words)");
}
