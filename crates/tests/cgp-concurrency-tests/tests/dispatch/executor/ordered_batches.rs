use cgp_handler::Promote;

use super::*;

type Items = CollectMap<Check>;
type Batches = CollectMap<Promote<Items>>;
type Report = Vec<Result<Vec<Result<char, String>>, String>>;

impl_send_handler!([R: CanSpawnTask + Send + Sync + 'static] (Worker<R>, (), Receiver<CheckInput>) for Promote<Items>);

async fn ordered_report(
    worker: bool,
    collect: impl AsyncFnOnce(Receiver<Receiver<CheckInput>>) -> Report,
) {
    let (send, events) = unbounded();
    let (submit, batches) = bounded(3);
    let [first, second, third] = ["abc", "def", "g"].map(|names| {
        let (items, batch) = unbounded();
        for name in names.chars() {
            items.try_send((name, send.clone())).unwrap();
        }
        submit.try_send(batch.clone()).unwrap();
        batch
    });
    let report = collect(batches.clone());
    let (result, ()) = zip(report, async {
        let mut active = Vec::new();
        for _ in 0..4 {
            active.push(start(&events, worker).await);
        }
        active.sort_by_key(|(name, _)| *name);
        let [('a', a), ('b', b), ('d', d), ('e', e)] = active.as_slice() else {
            panic!("expected the first two items of each admitted batch")
        };
        assert_eq!(
            batches.len(),
            1,
            "the third batch must still be in the source"
        );
        assert_eq!([first.len(), second.len(), third.len()], [1, 1, 1]);
        drop(submit);

        b.try_send(Err("invalid b".into())).unwrap();
        finish(&events, 'b').await;
        let ('c', c) = start(&events, worker).await else {
            panic!("expected c")
        };

        // Finish the second batch, then the third, while the first still holds A.
        e.try_send(Ok(())).unwrap();
        finish(&events, 'e').await;
        let ('f', f) = start(&events, worker).await else {
            panic!("expected f")
        };
        d.try_send(Ok(())).unwrap();
        finish(&events, 'd').await;
        f.try_send(Ok(())).unwrap();
        finish(&events, 'f').await;
        let ('g', g) = start(&events, worker).await else {
            panic!("expected g")
        };
        for (name, gate) in [('g', &g), ('c', &c), ('a', a)] {
            gate.try_send(Ok(())).unwrap();
            finish(&events, name).await;
        }
    })
    .await;
    assert_eq!(
        result,
        [
            Ok(vec![Ok('a'), Err("invalid b".into()), Ok('c')]),
            Ok(vec![Ok('d'), Ok('e'), Ok('f')]),
            Ok(vec![Ok('g')]),
        ]
    );
}

macro_rules! cases {
    ($_spawned:literal, $worker:literal) => {
        #[test]
        fn nested_maps_bound_each_batch_and_keep_report_order() {
            run(2, async |app| {
                ordered_report($worker, async |source| Batches::map(app, source).await).await
            });
        }
    };
}

crate::bindings::spawned_executors!(cases);
