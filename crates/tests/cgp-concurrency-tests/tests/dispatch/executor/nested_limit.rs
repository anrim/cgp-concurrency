use super::*;

struct Pair;

impl<R> DefineGraph<App<R>, (), Sender<Event>> for Pair
where
    App<R>: HasAsyncExecutor,
    Supplied<Node>: RegisterNode<App<R>, (), Check, Output = Node>,
{
    type Requests = Product![OutputOf<App<R>, char>, OutputOf<App<R>, char>];

    fn register<'g>(
        _: &'g App<R>,
        graph: &mut HandlerGraph<'g, App<R>>,
        events: Sender<Event>,
    ) -> (usize, Self::Requests)
    where
        Sender<Event>: 'g,
    {
        let a = graph.root::<Check, _>(('a', events.clone()));
        let b = graph.root::<Check, _>(('b', events));
        (2, product![a, b])
    }
}

impl_send_handler!([R: CanSpawnTask + Send + Sync + 'static] (Worker<R>, (), Sender<Event>) for GraphHandlers<Pair>);

async fn drive_children(events: Receiver<Event>, worker: bool, fail_last: bool) {
    let mut children = [start(&events, worker).await, start(&events, worker).await];
    children.sort_by_key(|(name, _)| *name);
    let [('a', a), ('b', b)] = children else {
        panic!("both children must start first")
    };
    b.try_send(Ok(())).unwrap();
    finish(&events, 'b').await;
    assert!(
        events.is_empty(),
        "the sibling started with a child still active"
    );
    if fail_last {
        a.try_send(Err("child failed".into())).unwrap();
        finish(&events, 'a').await;
        // An admitted sibling would send a start event and wait for its gate.
        assert!(events.recv().await.is_err(), "the queued sibling ran");
    } else {
        a.try_send(Ok(())).unwrap();
        finish(&events, 'a').await;
        let ('c', sibling) = start(&events, worker).await else {
            panic!("expected outer sibling")
        };
        sibling.try_send(Ok(())).unwrap();
        finish(&events, 'c').await;
    }
}

macro_rules! cases {
    ($_spawned:literal, $worker:literal) => {
        #[test]
        fn nested_graph_holds_one_parent_slot_until_both_children_finish() {
            run(1, async |app| {
                for fail_last in [false, true] {
                    let (send, events) = unbounded();
                    let mut outer = HandlerGraph::new();
                    let pair = outer.root::<GraphHandlers<Pair>, _>(send.clone());
                    let sibling = outer.root::<Check, _>(('c', send));
                    let parent = outer.run(app, 1, product![pair, sibling]);
                    let (result, ()) =
                        zip(parent, drive_children(events, $worker, fail_last)).await;
                    if fail_last {
                        assert_eq!(result, Err(GraphRunError::Handler("child failed".into())));
                    } else {
                        assert_eq!(result.unwrap(), product![product!['a', 'b'], 'c']);
                    }
                }
            });
        }
    };
}

crate::graph_executors::spawned_executors!(cases);
