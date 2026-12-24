//! Check the context wiring, then start both terminals with real stream types.
use core::num::NonZeroUsize;
use core::pin::pin;

use cgp::core::component::UseContext;
use cgp::core::field::types::Nil;
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream::{Layout, PartitionOutputs, RouteOutputs};
use cgp_concurrency_tests::try_finish;
use cgp_handler::{ComputerComponent, HandlerRefComponent};
use futures_lite::future::zip;
use futures_util::{Stream, StreamExt};

use super::{App, Deployment, Plain, Request, Serve, TAG};

delegate_and_check_components! {
    App {
        #[check_params((Serve, Request))]
        HandlerRefComponent: Plain,
    }
}

impl AsRef<[u8]> for Request {
    fn as_ref(&self) -> &[u8] {
        self.0.as_bytes()
    }
}

struct Paths;
type Named = Route<UseContext>;
type Assign = ByKey<ReturnInput, StableHash>;
type Keyed = Partition<Paths, Assign>;
type ContextRef<'a> = &'a App;

check_components! {
    #[check_providers(Named, Keyed)]
    <'a> ContextRef<'a> {
        ComputerComponent: (Serve, ()),
    }
}

check_components! {
    #[check_trait(CheckAssignment)]
    #[check_providers(Assign)]
    <'a> App {
        HandlerComponent: (Serve, (&'a Request, Layout)),
    }
}

fn check_terminal<'a, Stage, S, Outputs, Outcome>(_: ContextRef<'a>, _: &S)
where
    S: Stream<Item = Request>,
    Stage: StartRoute<'a, App, Serve, S, Outputs = Outputs, Outcome = Outcome>,
{
}

#[test]
fn zip_a_named_reader_with_a_partition_of_its_peer() {
    let mut app = App::new();
    app.layout.count = NonZeroUsize::MIN;
    let input = stream::iter(["/preview", "/a", "/preview", "/b"])
        .then(|path| async move { Request(path) });
    check_terminal::<
        Named,
        _,
        RouteOutputs<Request, Deployment>,
        RouteOutcome<Request, Deployment, &'static str>,
    >(&app, &input);
    let (named, mut outputs) = Named::start(&app, TAG, input);
    let previews = outputs.take(Deployment::Green(Nil)).unwrap();
    let live = outputs.take(Deployment::Blue).unwrap();
    check_terminal::<
        Keyed,
        _,
        PartitionOutputs<Request, Paths>,
        RouteOutcome<Request, PartitionId<Paths>, PartitionError<&'static str>>,
    >(&app, &live);
    let (keyed, mut partitions) = Keyed::start(&app, TAG, live);
    let id = partitions.ids().next().unwrap();
    let paths = partitions.take(id).unwrap();

    let pairs = previews
        .zip(paths)
        .map(|(a, b)| (a.0, b.0))
        .collect::<Vec<_>>();
    let mut named = pin!(named);
    let mut keyed = pin!(keyed);
    let owners = zip(named.as_mut().wait(), keyed.as_mut().wait());
    let Ok(((Some(RouteOutcome::Exhausted), Some(RouteOutcome::Exhausted)), pairs)) =
        try_finish(pin!(zip(owners, pairs)))
    else {
        panic!("both owners and the paired readers must finish");
    };
    assert_eq!(pairs, [("/preview", "/a"), ("/preview", "/b")]);
}
