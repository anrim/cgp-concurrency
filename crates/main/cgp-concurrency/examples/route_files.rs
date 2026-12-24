extern crate cgp_core as cgp;

use core::cell::Cell;
use core::num::NonZeroUsize;
use core::pin::pin;
use std::path::Path;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_handler::{TryComputerRef, TryComputerRefComponent};
use cgp_handler_extra::borrowed::PromoteAsync;
use futures_lite::future::{poll_once, zip};
use futures_util::StreamExt;

struct Ingest;

#[derive(Debug)]
struct File(String);

#[derive(Debug, HasFields, FromVariant)]
enum Format {
    Markdown,
    Text,
}

#[derive(HasField)]
struct App {
    route_capacity: NonZeroUsize,
    decisions: Cell<usize>,
}

impl App {
    fn new() -> Self {
        Self {
            route_capacity: NonZeroUsize::MIN,
            decisions: Cell::new(0),
        }
    }
}

impl HasErrorType for App {
    type Error = &'static str;
}

#[cgp_impl(new Classify)]
impl TryComputerRef<Ingest, File> for App {
    type Output = Format;

    fn try_compute_ref(&self, _: PhantomData<Ingest>, file: &File) -> Result<Format, &'static str> {
        self.decisions.set(self.decisions.get() + 1);
        match Path::new(&file.0).extension().and_then(|ext| ext.to_str()) {
            Some("md") => Ok(Format::Markdown),
            Some("txt") => Ok(Format::Text),
            _ => Err("unknown format"),
        }
    }
}

type Files = stream::Route<PromoteAsync<Classify>>;

pub async fn route_files() {
    let app = App::new();
    let tag = PhantomData::<Ingest>;
    let first = File("intro.md".into());
    assert!(matches!(
        Classify::try_compute_ref(&app, tag, &first),
        Ok(Format::Markdown)
    ));
    assert_eq!(app.decisions.replace(0), 1);

    let (feed, files) = async_channel::bounded(2);
    let mut files = pin!(files);
    {
        let (owner, mut outputs) = Files::start(&app, tag, files.as_mut());
        let mut text = pin!(outputs.take(Format::Text).unwrap());
        let mut markdown = pin!(outputs.take(Format::Markdown).unwrap());
        assert!(outputs.take(Format::Text).is_none());
        let mut owner = pin!(owner);

        // Read both formats on the open feed, then buffer two more files.
        let (outcome, ()) = zip(owner.as_mut().wait(), async {
            feed.send(first).await.unwrap();
            assert_eq!(markdown.next().await.unwrap().0, "intro.md");
            feed.send(File("notes.txt".into())).await.unwrap();
            assert_eq!(text.next().await.unwrap().0, "notes.txt");
            feed.try_send(File("unknown".into())).unwrap();
            feed.try_send(File("next.md".into())).unwrap();
        })
        .await;
        let Some(RouteOutcome::SelectionFailed { item, error }) = outcome else {
            panic!("expected the rejected file");
        };
        assert_eq!(item.0, "unknown");
        assert_eq!(error, "unknown format");
        assert_eq!(app.decisions.get(), 3);
        assert!(markdown.next().await.is_none());
        assert!(text.next().await.is_none());
    }

    // The failed run released its borrow. Resume without replaying the rejected file.
    let (owner, mut outputs) = Files::start(&app, tag, files.as_mut());
    let mut markdown = pin!(outputs.take(Format::Markdown).unwrap());
    let mut text = pin!(outputs.take(Format::Text).unwrap());
    let mut owner = pin!(owner);
    let (outcome, ()) = zip(owner.as_mut().wait(), async {
        assert_eq!(markdown.next().await.unwrap().0, "next.md");
        drop(feed);
    })
    .await;
    assert!(matches!(outcome, Some(RouteOutcome::Exhausted)));
    assert!(markdown.next().await.is_none());
    assert!(text.next().await.is_none());
    assert_eq!(app.decisions.get(), 4);
}

pub async fn drain_files() {
    let app = App::new();
    let paths = ["first.txt", "a.md", "b.md", "c.md", "last.txt"];
    let (feed, files) = async_channel::bounded(paths.len());
    for path in paths {
        feed.try_send(File(path.into())).unwrap();
    }
    let (owner, mut outputs) = Files::start(&app, PhantomData::<Ingest>, files);
    let mut owner = pin!(owner);
    let mut text = pin!(outputs.take(Format::Text).unwrap());
    let mut markdown = pin!(outputs.take(Format::Markdown).unwrap());

    // Closing the feed keeps the buffered files. Each Markdown read frees one slot.
    let (outcome, ()) = zip(owner.as_mut().wait(), async {
        assert_eq!(text.next().await.unwrap().0, "first.txt");
        drop(feed);
        assert_eq!(markdown.next().await.unwrap().0, "a.md");
        assert_eq!(markdown.next().await.unwrap().0, "b.md");
    })
    .await;
    assert!(matches!(outcome, Some(RouteOutcome::Exhausted)));
    assert!(owner.as_mut().wait().await.is_none());
    assert_eq!(app.decisions.get(), paths.len());

    // The owner finished sending. Both readers still own their last file.
    assert_eq!(text.next().await.unwrap().0, "last.txt");
    assert_eq!(markdown.next().await.unwrap().0, "c.md");
    assert!(text.next().await.is_none());
    assert!(markdown.next().await.is_none());
}

pub async fn cancel_files() {
    let app = App::new();
    let tag = PhantomData::<Ingest>;
    let paths = ["notes.txt", "a.md", "b.md", "c.md"];
    let mut files = pin!(stream::iter(paths.map(|path| File(path.into()))));
    {
        let (owner, mut outputs) = Files::start(&app, tag, files.as_mut());
        let mut owner = pin!(owner);
        let mut text = pin!(outputs.take(Format::Text).unwrap());
        let mut markdown = pin!(outputs.take(Format::Markdown).unwrap());

        // Both readers have a file. The pending wait leaves b.md blocked behind a.md.
        assert!(poll_once(owner.as_mut().wait()).await.is_none());
        assert_eq!(app.decisions.get(), 3);
        owner.as_mut().request_cancel();

        // Cancellation releases b.md. Drain the accepted files before collecting the outcome.
        assert_eq!(text.next().await.unwrap().0, "notes.txt");
        assert_eq!(markdown.next().await.unwrap().0, "a.md");
        assert!(text.next().await.is_none());
        assert!(markdown.next().await.is_none());
        assert!(matches!(
            owner.as_mut().wait().await,
            Some(RouteOutcome::Cancelled)
        ));
        assert!(owner.as_mut().wait().await.is_none());
    }

    // The borrowed input still has c.md. Start a fresh route without replaying b.md.
    let (owner, mut outputs) = Files::start(&app, tag, files);
    let mut owner = pin!(owner);
    let mut markdown = pin!(outputs.take(Format::Markdown).unwrap());
    assert!(matches!(
        owner.as_mut().wait().await,
        Some(RouteOutcome::Exhausted)
    ));
    assert_eq!(markdown.next().await.unwrap().0, "c.md");
    assert!(markdown.next().await.is_none());
    assert_eq!(app.decisions.get(), 4);
}

#[cfg(not(test))]
fn main() {
    futures_lite::future::block_on(route_files());
    futures_lite::future::block_on(drain_files());
    futures_lite::future::block_on(cancel_files());
}
