extern crate cgp_core as cgp;

use core::pin::pin;

use cgp::prelude::*;
use cgp_handler::{Computer, ComputerComponent, PipeHandlers};
use cgp_handler_extra::StreamPipeline;
use cgp_handler_extra::stream::AttachStream;
use futures_lite::future::block_on;
use futures_lite::stream::{Stream, StreamExt};

struct Preview;

struct LogView<'a> {
    level: &'a str,
}

type LogMessages = PipeHandlers<Product![ParseLines, SelectLevel]>;

struct ParsedLines;

#[cgp_impl(new ParseLines)]
impl Computer<Preview, ()> for &LogView<'_> {
    type Output = ParsedLines;

    fn compute(&self, _: PhantomData<Preview>, (): ()) -> Self::Output {
        ParsedLines
    }
}

impl<'text, S: Stream<Item = &'text str>> AttachStream<S> for ParsedLines {
    type Item = (&'text str, &'text str);

    fn attach(self, lines: S) -> impl Stream<Item = Self::Item> {
        lines.filter_map(|line| line.split_once(' '))
    }
}

struct MessagesAtLevel<'a, S> {
    entries: S,
    level: &'a str,
}

#[cgp_impl(new SelectLevel)]
impl<'level, S> Computer<Preview, S> for &LogView<'level> {
    type Output = MessagesAtLevel<'level, S>;

    fn compute(&self, _: PhantomData<Preview>, entries: S) -> Self::Output {
        MessagesAtLevel {
            entries,
            level: self.level,
        }
    }
}

impl<'text, S: Stream, Entries: AttachStream<S, Item = (&'text str, &'text str)>> AttachStream<S>
    for MessagesAtLevel<'_, Entries>
{
    type Item = &'text str;

    fn attach(self, lines: S) -> impl Stream<Item = Self::Item> {
        self.entries
            .attach(lines)
            .filter_map(move |(level, message)| (level == self.level).then_some(message))
    }
}

fn main() {
    let backlog = String::from("INFO listening\nWARN queue nearly full\nINFO request served");
    let (sender, lines) = async_channel::bounded(3);
    for line in backlog.lines() {
        sender.try_send(line).unwrap();
    }
    let view = LogView { level: "WARN" };

    block_on(async {
        let messages = LogMessages::stream(&view, PhantomData::<Preview>, lines);
        let mut messages = pin!(messages);
        assert_eq!(sender.len(), 3);
        println!("After construction: {} lines still queued", sender.len());

        // Finish a one-warning preview while the feed is still open.
        let mut preview = messages.as_mut().take(1);
        let warning = preview.next().await.expect("queued warning");
        assert_eq!(warning, "queue nearly full");
        assert_eq!(preview.next().await, None);
        assert_eq!(sender.len(), 1);
        println!("Preview: {warning} ({} line still queued)", sender.len());

        // This warning arrives after the preview. Resume the same pipeline to read it.
        sender.try_send("WARN disk space low").unwrap();
        let next = messages.next().await.expect("new warning");
        assert_eq!(next, "disk space low");
        println!("Later warning: {next}");
        drop(sender);
        assert_eq!(messages.next().await, None);
    });
}
