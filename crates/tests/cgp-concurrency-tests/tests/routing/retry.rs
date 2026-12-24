//! Retry the returned entry only after the caller changes its validation limit.
use core::cell::Cell;
use core::num::NonZeroUsize;
use core::pin::pin;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_handler::{
    ComposeHandlers, Handler, HandlerComponent, HandlerRef, HandlerRefComponent, PromoteRef,
};
use cgp_handler_extra::Validate;
use futures_util::StreamExt;

use super::ready;

struct Submit;
const TAG: PhantomData<Submit> = PhantomData;

#[derive(Debug)]
struct Entry(String);

#[derive(Debug, HasFields, FromVariant)]
enum Output {
    Alerts,
    Storage,
}

#[derive(HasField)]
struct Collector {
    route_capacity: NonZeroUsize,
    byte_limit: usize,
    selections: Cell<usize>,
}

impl HasErrorType for Collector {
    type Error = usize;
}

impl CanRaiseError<usize> for Collector {
    fn raise_error(size: usize) -> usize {
        size
    }
}

#[cgp_impl(new Fits)]
impl HandlerRef<Submit, &Entry> for Collector {
    type Output = bool;

    async fn handle_ref(&self, _: PhantomData<Submit>, entry: &&Entry) -> Result<bool, usize> {
        Ok(entry.0.len() <= self.byte_limit)
    }
}

#[cgp_computer]
fn size(entry: &Entry) -> usize {
    entry.0.len()
}

#[cgp_impl(new Destination)]
impl Handler<Submit, &Entry> for Collector {
    type Output = Output;

    async fn handle(&self, _: PhantomData<Submit>, entry: &Entry) -> Result<Output, usize> {
        self.selections.set(self.selections.get() + 1);
        Ok(if entry.0.starts_with("ERROR ") {
            Output::Alerts
        } else {
            Output::Storage
        })
    }
}

type Logs = Route<PromoteRef<ComposeHandlers<Validate<Fits, Size>, Destination>>>;

#[test]
fn validation_skips_selection_until_the_caller_explicitly_retries_the_original_entry() {
    let mut app = Collector {
        route_capacity: NonZeroUsize::MIN,
        byte_limit: 12,
        selections: Cell::new(0),
    };
    let entry = Entry("ERROR upstream unavailable".into());
    let original = entry.0.as_ptr();
    let rejected = {
        let input = stream::iter([Entry("INFO 200".into()), entry]);
        let (owner, mut outputs) = Logs::start(&app, TAG, input);
        let mut alerts = pin!(outputs.take(Output::Alerts).unwrap());
        let mut storage = pin!(outputs.take(Output::Storage).unwrap());
        let mut owner = pin!(owner);
        let Some(RouteOutcome::SelectionFailed { item, error }) = ready(owner.as_mut().wait())
        else {
            panic!("expected the oversized entry")
        };
        assert_eq!(error, item.0.len());
        assert_eq!(item.0.as_ptr(), original);
        assert_eq!(app.selections.get(), 1);
        assert!(ready(owner.as_mut().wait()).is_none());
        assert_eq!(ready(storage.next()).unwrap().0, "INFO 200");
        assert!(ready(storage.next()).is_none());
        assert!(ready(alerts.next()).is_none());
        item
    };

    app.byte_limit = rejected.0.len();
    let (owner, mut outputs) = Logs::start(&app, TAG, stream::iter([rejected]));
    let mut alerts = pin!(outputs.take(Output::Alerts).unwrap());
    let mut storage = pin!(outputs.take(Output::Storage).unwrap());
    let mut owner = pin!(owner);
    assert!(matches!(
        ready(owner.as_mut().wait()),
        Some(RouteOutcome::Exhausted)
    ));
    assert_eq!(app.selections.get(), 2);
    let delivered = ready(alerts.next()).unwrap();
    assert_eq!(delivered.0.as_ptr(), original);
    assert_eq!(delivered.0, "ERROR upstream unavailable");
    assert!(ready(alerts.next()).is_none());
    assert!(ready(storage.next()).is_none());
}
