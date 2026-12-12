use core::pin::pin;

use futures_lite::future::poll_once;

use super::*;

#[test]
fn blocked_sends_count_toward_the_context_limit() {
    for limit in [1, 2] {
        let app = App {
            map_limit: NonZeroUsize::new(limit).unwrap(),
        };
        // Alternate full and empty inboxes. Each full inbox holds one slot.
        let (senders, inboxes): (Vec<_>, Vec<_>) = (0..4).map(|_| bounded(1)).unzip();
        senders[0].try_send("previous").unwrap();
        senders[2].try_send("previous").unwrap();
        let mut batch = pin!(notify_all(&app, stream::iter(&senders)));
        assert!(block_on(poll_once(batch.as_mut())).is_none());
        // Only a second slot lets the next delivery pass the first blocked send.
        assert_eq!(inboxes[1].is_empty(), limit == 1);
        assert!(inboxes[3].is_empty());

        assert_eq!(inboxes[0].try_recv(), Ok("previous"));
        assert_eq!(inboxes[2].try_recv(), Ok("previous"));
        // All remaining sends can finish. A duplicate would block on a full inbox.
        assert_eq!(block_on(poll_once(batch)), Some(vec![]));
        for rx in &inboxes {
            assert_eq!(rx.try_recv(), Ok("published"));
        }
    }
}

#[test]
fn later_recipients_finish_while_an_earlier_send_is_pending() {
    let app = App {
        map_limit: NonZeroUsize::new(2).unwrap(),
    };
    let (first, blocked) = bounded(1);
    first.try_send("previous").unwrap();
    let (closed, _) = bounded(1);
    let (last, delivered) = bounded(1);

    let mut batch = pin!(notify_all(
        &app,
        stream::iter([&first, &closed, &last, &closed])
    ));
    assert!(block_on(poll_once(batch.as_mut())).is_none());
    assert_eq!(delivered.try_recv(), Ok("published"));

    // Fail the first send last. The report still follows the input positions.
    blocked.close();
    assert_eq!(
        block_on(batch),
        [
            (0, "closed inbox"),
            (1, "closed inbox"),
            (3, "closed inbox")
        ]
    );
}
