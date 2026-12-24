//! The caller lends one feed to successive runs and owns any rejected file.
use core::cell::RefCell;
use core::num::NonZeroUsize;
use core::pin::pin;

use async_channel::{Receiver, Sender};
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency_tests::try_finish;
use cgp_handler::{HandlerRef, HandlerRefComponent};
use cgp_handler_extra::{Case, MatchHandlers, Wildcard};
use futures_util::{Stream, StreamExt};

use super::{Stop, ready};

struct Ingest;
const TAG: PhantomData<Ingest> = PhantomData;

#[derive(Debug)]
struct File {
    path: &'static str,
    releases: Sender<&'static str>,
}

impl Drop for File {
    fn drop(&mut self) {
        let _ = self.releases.try_send(self.path);
    }
}

#[derive(Debug, HasFields, FromVariant)]
pub enum Format {
    Markdown,
    Text,
}

#[derive(HasField)]
struct App {
    route_capacity: NonZeroUsize,
    approval: Receiver<Result<(), &'static str>>,
    reads: RefCell<Vec<&'static str>>,
    decisions: RefCell<Vec<&'static str>>,
    guards: RefCell<Vec<&'static str>>,
    selections: RefCell<Vec<&'static str>>,
    releases: Sender<&'static str>,
    released: Receiver<&'static str>,
}

impl App {
    fn new() -> (Self, Sender<Result<(), &'static str>>) {
        let (approve, approval) = async_channel::bounded(1);
        // Independent of the route. Release notifications must still work after an exit.
        let (releases, released) = async_channel::unbounded();
        let app = Self {
            route_capacity: NonZeroUsize::MIN,
            approval,
            reads: RefCell::default(),
            decisions: RefCell::default(),
            guards: RefCell::default(),
            selections: RefCell::default(),
            releases,
            released,
        };
        (app, approve)
    }

    fn file(&self, path: &'static str) -> File {
        File {
            path,
            releases: self.releases.clone(),
        }
    }

    fn files<const N: usize>(
        &self,
        paths: [&'static str; N],
    ) -> (Sender<File>, impl Stream<Item = File> + '_) {
        let (feed, files) = async_channel::bounded(N);
        for path in paths {
            feed.try_send(self.file(path)).unwrap();
        }
        (
            feed,
            files.inspect(|file| self.reads.borrow_mut().push(file.path)),
        )
    }

    #[track_caller]
    fn progress(&self, expected: &[&str]) {
        assert_eq!(*self.reads.borrow(), expected, "source reads");
        assert_eq!(*self.decisions.borrow(), expected, "policy calls");
    }

    #[track_caller]
    fn assert_releases(&self, expected: &[&str]) {
        for path in expected {
            assert_eq!(self.released.try_recv().unwrap(), *path);
        }
        assert!(self.released.is_empty());
    }
}

impl HasErrorType for App {
    type Error = &'static str;
}

#[cgp_impl(new IsMarkdown)]
impl HandlerRef<Ingest, File> for App {
    type Output = bool;

    async fn handle_ref(&self, _: PhantomData<Ingest>, file: &File) -> Result<bool, &'static str> {
        self.guards.borrow_mut().push(file.path);
        if file.path == "review.md" {
            self.approval.recv().await.unwrap()?;
        }
        Ok(file.path.ends_with(".md"))
    }
}

#[cgp_impl(new Select)]
impl HandlerRef<Ingest, File> for App {
    type Output = Format;

    async fn handle_ref(
        &self,
        _: PhantomData<Ingest>,
        file: &File,
    ) -> Result<Format, &'static str> {
        self.selections.borrow_mut().push(file.path);
        match file.path {
            "review.md" => Err("selection failed"),
            "panic.md" => panic!("selector panicked"),
            _ => Ok(Format::Markdown),
        }
    }
}

#[cgp_producer]
fn text() -> Format {
    Format::Text
}

#[cgp_impl(new Decide)]
impl HandlerRef<Ingest, File> for App {
    type Output = Format;

    fn handle_ref(
        &self,
        tag: PhantomData<Ingest>,
        file: &File,
    ) -> impl Future<Output = Result<Format, &'static str>> {
        self.decisions.borrow_mut().push(file.path);
        // Both guards match Markdown but the second would send it to Text.
        type Rules = MatchHandlers<
            Product![Case<IsMarkdown, Select>, Case<IsMarkdown, Text>, Wildcard<Text>],
        >;
        Rules::handle_ref(self, tag, file)
    }
}

type Files = Route<Decide>;

#[track_caller]
fn drain_accepted(markdown: stream::RouteReceiver<File>, text: stream::RouteReceiver<File>) {
    let mut markdown = pin!(markdown);
    let mut text = pin!(text);
    assert_eq!(ready(markdown.next()).unwrap().path, "intro.md");
    assert_eq!(ready(text.next()).unwrap().path, "notes.txt");
    assert!(ready(markdown.next()).is_none());
    assert!(ready(text.next()).is_none());
}

fn resume(app: &App, feed: Sender<File>, files: impl Stream<Item = File>) {
    let (owner, mut outputs) = Files::start(app, TAG, files);
    let mut markdown = pin!(outputs.take(Format::Markdown).unwrap());
    let mut text = pin!(outputs.take(Format::Text).unwrap());
    let mut owner = pin!(owner);
    let mut wait = pin!(owner.as_mut().wait());
    let idle = try_finish(wait.as_mut()).expect_err("the feed is still open");
    assert_eq!(ready(markdown.next()).unwrap().path, "next.md");
    idle.assert_triggered_by(|| drop(feed));
    assert!(matches!(
        try_finish(wait),
        Ok(Some(RouteOutcome::Exhausted))
    ));
    assert!(ready(markdown.next()).is_none());
    assert!(ready(text.next()).is_none());
    app.assert_releases(&["next.md"]);
}

#[test]
fn stopping_an_unpolled_route_leaves_both_readers_empty_and_the_first_file_unread() {
    for stop in [Stop::Cancel, Stop::DropOwner] {
        let (app, _approve) = App::new();
        let (feed, files) = app.files(["next.md"]);
        let mut files = pin!(files);
        let (owner, mut outputs) = Files::start(&app, TAG, files.as_mut());
        stop.check(Box::pin(owner), || {
            for format in [Format::Markdown, Format::Text] {
                let mut reader = pin!(outputs.take(format).unwrap());
                assert!(ready(reader.next()).is_none());
            }
            app.progress(&[]);
            app.assert_releases(&[]);
        });
        resume(&app, feed, files.as_mut());
        app.progress(&["next.md"]);
    }
}

#[test]
fn stopping_an_idle_route_closes_both_senders_before_collection() {
    for stop in [Stop::Cancel, Stop::DropOwner] {
        let (app, _approve) = App::new();
        let paths = ["intro.md", "notes.txt"];
        let (feed, files) = app.files(paths);
        let mut files = pin!(files);
        let (owner, mut outputs) = Files::start(&app, TAG, files.as_mut());
        let markdown = outputs.take(Format::Markdown).unwrap();
        let text = outputs.take(Format::Text).unwrap();
        let mut owner = Box::pin(owner);
        assert!(try_finish(pin!(owner.as_mut().wait())).is_err());
        app.progress(&paths);
        stop.check(owner, || {
            feed.try_send(app.file("next.md")).unwrap();
            app.assert_releases(&[]);
            drain_accepted(markdown, text);
            app.assert_releases(&paths);
        });
        app.progress(&paths);
        resume(&app, feed, files.as_mut());
        app.progress(&["intro.md", "notes.txt", "next.md"]);
    }
}

#[test]
fn stopping_a_suspended_guard_releases_its_file_even_after_both_readers_close() {
    for stop in [Stop::Cancel, Stop::DropOwner] {
        for close in [false, true] {
            let (app, _approve) = App::new();
            let paths = ["intro.md", "notes.txt", "review.md", "next.md"];
            let (feed, files) = app.files(paths);
            let mut files = pin!(files);
            let (owner, mut outputs) = Files::start(&app, TAG, files.as_mut());
            let markdown = outputs.take(Format::Markdown).unwrap();
            let text = outputs.take(Format::Text).unwrap();
            let mut owner = Box::pin(owner);
            assert!(try_finish(pin!(owner.as_mut().wait())).is_err());
            if close {
                markdown.close();
                text.close();
                assert!(try_finish(pin!(owner.as_mut().wait())).is_err());
            }
            app.progress(&paths[..3]);
            assert_eq!(app.guards.borrow().last(), Some(&"review.md"));
            app.assert_releases(&[]);
            stop.check(owner, || {
                app.assert_releases(&["review.md"]);
                drain_accepted(markdown, text);
                app.assert_releases(&paths[..2]);
            });
            assert_eq!(*app.selections.borrow(), ["intro.md"]);
            app.progress(&paths[..3]);
            resume(&app, feed, files.as_mut());
            app.progress(&paths);
        }
    }
}

#[test]
fn cancellation_wins_before_the_resumed_wait_polls_a_ready_guard_error() {
    let (app, approve) = App::new();
    let (feed, files) = app.files(["review.md", "next.md"]);
    let mut files = pin!(files);
    let (owner, _outputs) = Files::start(&app, TAG, files.as_mut());
    let mut owner = Box::pin(owner);
    try_finish(pin!(owner.as_mut().wait())).expect_err("first wait must suspend");
    {
        // Replace the waiter before the guard wakes, then interrupt it before it polls again.
        let mut wait = pin!(owner.as_mut().wait());
        let wake = try_finish(wait.as_mut()).expect_err("guard still pending");
        wake.assert_triggered_by(|| approve.try_send(Err("guard failed")).unwrap());
    }
    Stop::Cancel.check(owner, || {
        assert_eq!(app.approval.try_recv(), Ok(Err("guard failed")));
        app.progress(&["review.md"]);
        assert_eq!(*app.guards.borrow(), ["review.md"]);
        app.assert_releases(&["review.md"]);
        assert!(app.selections.borrow().is_empty());
    });
    resume(&app, feed, files.as_mut());
    app.progress(&["review.md", "next.md"]);
}

fn fail_selection(approval: Result<(), &'static str>, expected: &'static str) {
    let (app, approve) = App::new();
    let paths = ["intro.md", "notes.txt", "review.md", "next.md"];
    let (feed, files) = app.files(paths);
    let mut files = pin!(files);
    {
        let (owner, mut outputs) = Files::start(&app, TAG, files.as_mut());
        let markdown = outputs.take(Format::Markdown).unwrap();
        let text = outputs.take(Format::Text).unwrap();
        let mut owner = pin!(owner);
        let rejected = {
            let mut wait = pin!(owner.as_mut().wait());
            let wake = try_finish(wait.as_mut()).expect_err("the third guard must wait");
            app.progress(&paths[..3]);
            assert_eq!(*app.selections.borrow(), ["intro.md"]);
            app.assert_releases(&[]);
            wake.assert_triggered_by(|| approve.try_send(approval).unwrap());
            let Ok(Some(RouteOutcome::SelectionFailed { item, error })) = try_finish(wait) else {
                panic!("expected the rejected file")
            };
            assert_eq!(error, expected);
            item
        };
        assert_eq!(rejected.path, "review.md");
        app.assert_releases(&[]);
        drain_accepted(markdown, text);
        app.assert_releases(&paths[..2]);
        assert!(ready(owner.as_mut().wait()).is_none());
        app.progress(&paths[..3]);
        assert_eq!(
            *app.guards.borrow(),
            ["intro.md", "notes.txt", "notes.txt", "review.md"]
        );
        if approval.is_ok() {
            assert_eq!(*app.selections.borrow(), ["intro.md", "review.md"]);
        } else {
            assert_eq!(*app.selections.borrow(), ["intro.md"]);
        }
        drop(rejected);
        app.assert_releases(&["review.md"]);
    }
    resume(&app, feed, files.as_mut());
    app.progress(&paths);
}

#[test]
fn suspended_guard_failure_skips_the_arm_and_leaves_the_fourth_file_unread() {
    fail_selection(Err("guard failed"), "guard failed");
}

#[test]
fn selected_arm_failure_returns_the_file_without_falling_through_or_replaying_it() {
    fail_selection(Ok(()), "selection failed");
}

#[cfg(panic = "unwind")]
#[test]
fn selector_panic_releases_only_the_held_file_and_preserves_accepted_files_and_tail() {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    let (app, _approve) = App::new();
    let paths = ["intro.md", "notes.txt", "panic.md", "next.md"];
    let (feed, files) = app.files(paths);
    let mut files = pin!(files);
    let (owner, mut outputs) = Files::start(&app, TAG, files.as_mut());
    let markdown = outputs.take(Format::Markdown).unwrap();
    let text = outputs.take(Format::Text).unwrap();
    let panic = catch_unwind(AssertUnwindSafe(move || {
        let mut owner = pin!(owner);
        ready(owner.as_mut().wait())
    }))
    .expect_err("the panic must reach the caller");
    assert_eq!(panic.downcast_ref::<&str>(), Some(&"selector panicked"));
    app.progress(&paths[..3]);
    app.assert_releases(&["panic.md"]);
    drain_accepted(markdown, text);
    app.assert_releases(&paths[..2]);
    resume(&app, feed, files.as_mut());
    app.progress(&paths);
}
