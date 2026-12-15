use core::pin::pin;

use futures_lite::future::poll_once;

use super::*;

struct Named<const NAME: char>;

#[cgp_impl(Named<NAME>)]
impl<R, const NAME: char> Handler<(), Sender<Event>> for App<R> {
    type Output = char;

    async fn handle(&self, tag: PhantomData<()>, events: Sender<Event>) -> Result<char, String> {
        Check::handle(self, tag, (NAME, events)).await
    }
}

impl_send_handler!([R: Send + Sync, const NAME: char] (Worker<R>, (), Sender<Event>) for Named<NAME>);

type Checks = Product![Named<'L'>, Named<'R'>];

async fn fail_right_first<T>(
    run: impl Future<Output = T>,
    events: Receiver<Event>,
    worker: bool,
) -> T {
    let mut run = pin!(run);
    assert!(poll_once(run.as_mut()).await.is_none());
    let mut branches = [start(&events, worker).await, start(&events, worker).await];
    branches.sort_by_key(|(name, _)| *name);
    let [('L', left), ('R', right)] = branches else {
        panic!("expected both branches")
    };
    right.try_send(Err("right".into())).unwrap();
    finish(&events, 'R').await;
    assert!(
        poll_once(run.as_mut()).await.is_none(),
        "left is still running"
    );
    left.try_send(Err("left".into())).unwrap();
    let result = run.await;
    assert!(matches!(events.try_recv(), Ok(Event::Finished('L'))));
    result
}

macro_rules! cases {
    ($_spawned:literal, $worker:literal) => {
        #[test]
        fn collect_branch_failures_in_declaration_order() {
            run(1, async |app| {
                let (send, events) = unbounded();
                let joined = Join::<Checks>::join(app, product![send.clone(), send]);
                assert_eq!(
                    fail_right_first(joined, events, $worker).await,
                    product![Err("left".into()), Err("right".into())]
                );

                let (send, events) = unbounded();
                let group = ParallelHandlers::<Checks>::handle(app, PhantomData::<()>, send);
                assert_eq!(
                    fail_right_first(group, events, $worker).await,
                    Err("left".into())
                );
            });
        }
    };
}

crate::graph_executors::spawned_executors!(cases);
