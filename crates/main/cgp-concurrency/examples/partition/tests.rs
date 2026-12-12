use core::cell::Cell;
use core::pin::pin;

use async_channel::{Sender, bounded};
use futures_lite::future::poll_once;

use super::*;

struct Item<'a> {
    index: usize,
    calls: &'a Cell<usize>,
    wait: Option<&'a Sender<()>>,
    decision: Result<bool, &'static str>,
}

#[cgp_impl(new CountChecks)]
impl Handler<(), &Item<'_>> for App {
    type Output = bool;

    async fn handle(&self, _: PhantomData<()>, item: &Item<'_>) -> Result<bool, &'static str> {
        item.calls.set(item.calls.get() + 1);
        if let Some(gate) = item.wait {
            gate.closed().await;
        }
        item.decision
    }
}

#[test]
fn checks_each_item_once_and_groups_by_input_order() {
    let app = App {
        map_limit: NonZeroUsize::new(4).unwrap(),
    };
    let decisions = [
        Ok(false),
        Err("unreadable"),
        Ok(true),
        Err("invalid"),
        Ok(false),
        Ok(true),
    ];
    // Hold the first rejection, failure and match. The fourth slot can
    // finish a later item of each kind before we release the first three.
    let (gate, release) = bounded(1);
    let counts = decisions.map(|_| Cell::new(0));
    let items = counts
        .iter()
        .zip(decisions)
        .enumerate()
        .map(|(index, (calls, decision))| Item {
            index,
            calls,
            wait: (index < 3).then_some(&gate),
            decision,
        });

    let (sender, source) = bounded(6);
    for item in items {
        sender.try_send(item).unwrap();
    }
    let mut batch = pin!(partition::<CountChecks, _>(&app, source));
    assert!(block_on(poll_once(batch.as_mut())).is_none());
    // All checks started. The three without a gate returned immediately.
    assert_eq!(counts.each_ref().map(Cell::get), [1; 6]);

    release.close();
    assert!(
        block_on(poll_once(batch.as_mut())).is_none(),
        "waiting for EOF"
    );
    drop(sender);
    let groups = block_on(batch);
    assert_eq!(counts.each_ref().map(Cell::get), [1; 6]);
    assert_eq!(groups.failures, [(1, "unreadable"), (3, "invalid")]);
    let indices =
        |items: Vec<Item<'_>>| items.into_iter().map(|item| item.index).collect::<Vec<_>>();
    assert_eq!(indices(groups.matches), [2, 5]);
    assert_eq!(indices(groups.others), [0, 4]);
}
