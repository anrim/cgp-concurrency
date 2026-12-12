use core::pin::pin;

use futures_lite::future::poll_once;

use super::*;

#[test]
fn batches_and_errors_keep_input_order_when_reads_finish_in_reverse() {
    let logs = [Err("first"), Ok("a\nb"), Err("second"), Ok("c")];
    let app = App {
        map_limit: NonZeroUsize::new(logs.len()).unwrap(),
    };
    let channels = logs.map(|_| async_channel::bounded(1));
    let reads = channels
        .iter()
        .map(|(_, rx)| async { rx.recv().await.unwrap() });
    let mut lines = pin!(Logs::handle(&app, PhantomData, stream::iter(reads)));

    // Each inline read returns as soon as it takes its log. Check that it
    // finished before making the preceding log available.
    for index in (1..logs.len()).rev() {
        let (tx, _) = &channels[index];
        tx.try_send(logs[index]).unwrap();
        assert!(block_on(poll_once(lines.as_mut())).is_none());
        assert!(tx.is_empty(), "read {index} did not finish");
    }
    channels[0].0.try_send(logs[0]).unwrap();
    assert_eq!(
        block_on(lines).unwrap(),
        [Err("first"), Ok("a"), Ok("b"), Err("second"), Ok("c")]
    );
}

#[test]
fn a_later_log_reaches_the_reader_before_the_input_closes() {
    let app = App {
        map_limit: NonZeroUsize::new(2).unwrap(),
    };
    let (feed, source) = async_channel::bounded(2);
    let (first, pending) = async_channel::bounded(1);
    let (second, available) = async_channel::bounded(1);
    feed.try_send(pending).unwrap();
    feed.try_send(available).unwrap();
    second.try_send("a\nb").unwrap();
    let reads = source.map(|inbox| async move { inbox.recv().await.map_err(|_| "closed") });
    let mut lines = pin!(ready_lines(&app, reads));
    assert_eq!(block_on(lines.next()), Some(Ok("a")));
    assert_eq!(block_on(lines.next()), Some(Ok("b")));
    drop(first);
    assert_eq!(block_on(lines.next()), Some(Err("closed")));
    drop(feed);
    assert_eq!(block_on(lines.next()), None);
}
