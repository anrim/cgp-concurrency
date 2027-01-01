// Verify that two worker threads are polling at the same time.
use std::sync::mpsc;
use std::thread::{self, ThreadId};
use std::time::Duration;

use async_channel::{Sender, bounded};

// Only the observer uses timeouts, to bound a stalled check.
const WATCHDOG: Duration = Duration::from_secs(10);

#[derive(Clone)]
pub(crate) struct Peer(mpsc::Sender<Arrival>);

struct Arrival {
    enter: Sender<()>,
    entered: mpsc::Receiver<ThreadId>,
    release: mpsc::Sender<()>,
}

impl Arrival {
    fn enter(&self) -> ThreadId {
        self.enter.try_send(()).unwrap();
        self.entered
            .recv_timeout(WATCHDOG)
            .expect("worker did not enter its final poll")
    }
}

impl Peer {
    pub(crate) async fn meet(&self) -> ThreadId {
        // Both tasks may start on the same worker. Let it poll the sibling first.
        let (enter, permit) = bounded(1);
        let (active, entered) = mpsc::channel();
        let (release, wait) = mpsc::channel();
        self.0
            .send(Arrival {
                enter,
                entered,
                release,
            })
            .unwrap();
        permit.recv().await.unwrap();

        // Hold this poll until the observer has seen both worker threads.
        let here = thread::current().id();
        active.send(here).unwrap();
        wait.recv().expect("observer dropped the release gate");
        here
    }
}

pub(crate) fn check<T>(run: impl FnOnce(Peer) -> T) -> T {
    let (arrivals, observed) = mpsc::channel::<Arrival>();
    let caller = thread::current().id();
    thread::scope(|scope| {
        scope.spawn(move || {
            let first = observed
                .recv_timeout(WATCHDOG)
                .expect("first task did not start");
            let second = observed
                .recv_timeout(WATCHDOG)
                .expect("second task did not start");
            // Wake the second from outside the pool only once the first holds a worker.
            let a = first.enter();
            assert_ne!(a, caller);
            let b = second.enter();
            assert_ne!(b, caller);
            assert_ne!(a, b);
            first.release.send(()).unwrap();
            second.release.send(()).unwrap();
        });
        run(Peer(arrivals))
    })
}

#[test]
fn one_thread_can_start_both_siblings() {
    use core::pin::pin;

    use futures_lite::future::{block_on, poll_once};

    check(|peer| {
        let mut first = pin!(peer.meet());
        let mut second = pin!(peer.meet());
        // Neither first poll may block the thread that must start the other.
        assert!(block_on(poll_once(first.as_mut())).is_none());
        assert!(block_on(poll_once(second.as_mut())).is_none());
        thread::scope(|scope| {
            let a = scope.spawn(|| block_on(first));
            let b = scope.spawn(|| block_on(second));
            assert_ne!(a.join().unwrap(), b.join().unwrap());
        });
    });
}
