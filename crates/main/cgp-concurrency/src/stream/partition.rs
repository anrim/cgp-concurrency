use alloc::vec::Vec;
use core::fmt;
use core::num::NonZeroUsize;

use cgp::field::impls::UseField;
use cgp::field::traits::FieldGetter;
use cgp::prelude::*;
use cgp_handler::{Computer, ComputerComponent, Handler, HandlerComponent};
use futures_util::Stream;

use super::route::{StartPrepared, drive, output};
use super::{AttachStream, RouteOutcome, RouteOwner, RouteReceiver};

/// A fixed assignment for one run. Changing the count or seed can move keys.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Layout {
    /// Number of dedicated output queues.
    pub count: NonZeroUsize,
    /// Seed passed to the key mapper.
    pub seed: u64,
}

/// Map text or bytes to a zero-based index for a fixed [`Layout`].
///
/// Apply 64-bit FNV-1a to the little-endian seed followed by the key bytes,
/// then reduce modulo the count. Text uses UTF-8 without normalization.
/// This deterministic mapping is unsuitable for adversarial keys.
pub struct StableHash;

#[cgp_impl(StableHash)]
impl<Code, Key: AsRef<[u8]>> Computer<Code, Key> for Layout {
    type Output = usize;

    fn compute(&self, _: PhantomData<Code>, key: Key) -> usize {
        let mut hash = 0xcbf29ce484222325_u64;
        for &byte in self.seed.to_le_bytes().iter().chain(key.as_ref()) {
            hash = (hash ^ u64::from(byte)).wrapping_mul(0x100000001b3);
        }
        (hash % self.count.get() as u64) as usize
    }
}

/// Extract a key with a tagged [`Handler`] and map it with a [`Computer`] on [`Layout`].
///
/// The extractor receives `&'a Item` and may return a slice with the same lifetime.
/// Adapt a synchronous computer with `cgp_handler::PromoteAsync<cgp_handler::Promote<C>>`.
/// A custom mapper must return the same index for equal keys and a fixed layout.
/// [`Partition`] checks the result before constructing an ID.
///
/// Returning the key unchanged fails when the key is a string and the
/// assignment must produce a `usize` index.
///
/// ```compile_fail,E0271
/// # extern crate cgp_core as cgp;
/// # use cgp::prelude::*;
/// # use cgp_concurrency::prelude::*;
/// # struct App;
/// # impl HasErrorType for App { type Error = (); }
/// fn assignment<P: for<'a> Handler<App, (), (&'a String, stream::Layout), Output = usize>>() {}
/// assignment::<ByKey<ReturnInput, ReturnInput>>();
/// ```
pub struct ByKey<Extract, MapKey>(PhantomData<(Extract, MapKey)>);

#[cgp_impl(ByKey<Extract, MapKey>)]
impl<'a, Code, Item, Extract, MapKey> Handler<Code, (&'a Item, Layout)>
where
    Self: HasErrorType,
    Extract: Handler<Self, Code, &'a Item>,
    MapKey: Computer<Layout, Code, Extract::Output, Output = usize>,
{
    type Output = usize;

    fn handle(
        &self,
        tag: PhantomData<Code>,
        (item, layout): (&'a Item, Layout),
    ) -> impl Future<Output = Result<usize, Self::Error>> {
        // An extractor can retain just the key across suspension, even for a !Sync item.
        let key = Extract::handle(self, tag, item);
        async move {
            let key = key.await?;
            Ok(MapKey::compute(&layout, PhantomData::<Code>, key))
        }
    }
}

/// Route each item to one bounded queue selected by its key.
///
/// [`StartRoute::start`](super::StartRoute::start) snapshots the application's
/// `layout: Layout` and `route_capacity: NonZeroUsize` fields once. Override
/// either getter with a [`FieldGetter`] keyed by the full partition stage.
/// Each index receives its own capacity. Drive the owner alongside the readers.
/// A full partition pauses this feed, preserving arrival order across colliding
/// keys. The same [shutdown rules](super::Route) apply to all outputs.
///
/// A failed assignment returns the original item and [`PartitionError`] in
/// [`RouteOutcome::SelectionFailed`]. A refused send returns its [`PartitionId`].
///
/// ```rust
#[doc = include_str!("../../examples/partition_articles.rs")]
/// ```
///
/// The default settings getter also requires a `layout: Layout` field at setup.
///
/// ```compile_fail,E0277
/// # extern crate cgp_core as cgp;
/// # use cgp::prelude::*;
/// # use cgp_concurrency::prelude::*;
/// # use cgp_handler::Computer;
/// #[derive(HasField)]
/// struct App { route_capacity: core::num::NonZeroUsize }
/// fn prepare<P>(app: &App) {
///     let _ = <Partition<(), P> as Computer<&App, (), ()>>::compute(&app, PhantomData, ());
/// }
/// ```
pub struct Partition<
    Group,
    Assignment,
    Settings = UseField<Symbol!("layout")>,
    Capacity = UseField<Symbol!("route_capacity")>,
>(PhantomData<(Group, Assignment, Settings, Capacity)>);

/// The reason a partition assignment failed before delivery.
#[derive(Debug, PartialEq, Eq)]
pub enum PartitionError<E> {
    /// The key extractor failed with the application's error.
    Extraction(E),
    /// The computed index was outside the captured layout.
    InvalidIndex {
        /// Index returned by the assignment.
        index: usize,
        /// Number of partitions in this run.
        count: NonZeroUsize,
    },
}

/// A zero-based position within a group. IDs from earlier runs are range-checked on lookup.
pub struct PartitionId<Group> {
    index: usize,
    group: PhantomData<fn() -> Group>,
}

impl<Group> PartitionId<Group> {
    fn new(index: usize) -> Self {
        Self {
            index,
            group: PhantomData,
        }
    }

    /// The position in the layout, starting at zero.
    pub fn index(self) -> usize {
        self.index
    }
}

impl<Group> Copy for PartitionId<Group> {}

impl<Group> Clone for PartitionId<Group> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<Group> PartialEq for PartitionId<Group> {
    fn eq(&self, other: &Self) -> bool {
        self.index == other.index
    }
}

impl<Group> Eq for PartitionId<Group> {}

impl<Group> fmt::Debug for PartitionId<Group> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("PartitionId").field(&self.index).finish()
    }
}

/// Dedicated readers for one run of [`Partition`].
pub struct PartitionOutputs<Item, Group> {
    receivers: Vec<Option<RouteReceiver<Item>>>,
    group: PhantomData<fn() -> Group>,
}

impl<Item, Group> PartitionOutputs<Item, Group> {
    /// Enumerate the original positions, including any already taken.
    /// The iterator owns the range so the loop can take readers from this collection.
    pub fn ids(
        &self,
    ) -> impl DoubleEndedIterator<Item = PartitionId<Group>> + ExactSizeIterator + use<Item, Group>
    {
        (0..self.receivers.len()).map(PartitionId::new)
    }

    /// Take one reader. A repeated or out-of-range lookup returns `None`.
    ///
    /// ```compile_fail,E0308
    /// use cgp_concurrency::stream::{PartitionId, PartitionOutputs};
    /// struct Articles;
    /// struct Images;
    /// fn wrong_group(outputs: &mut PartitionOutputs<String, Articles>, id: PartitionId<Images>) {
    ///     let _ = outputs.take(id);
    /// }
    /// ```
    pub fn take(&mut self, id: PartitionId<Group>) -> Option<RouteReceiver<Item>> {
        self.receivers.get_mut(id.index)?.take()
    }
}

/// A partition stage with its layout and capacity fixed before input attachment.
pub struct PreparedPartition<'a, App, Previous, Group, Assignment> {
    app: &'a App,
    previous: Previous,
    layout: Layout,
    capacity: NonZeroUsize,
    marker: PhantomData<fn() -> (Group, Assignment)>,
}

#[cgp_impl(Partition<Group, Assignment, Settings, Capacity>)]
impl<'a, App, Code, Previous, Group, Assignment, Settings, Capacity> Computer<Code, Previous>
    for &'a App
where
    Settings: FieldGetter<App, Partition<Group, Assignment, Settings, Capacity>, Value = Layout>,
    Capacity:
        FieldGetter<App, Partition<Group, Assignment, Settings, Capacity>, Value = NonZeroUsize>,
{
    type Output = PreparedPartition<'a, App, Previous, Group, Assignment>;

    fn compute(&self, _: PhantomData<Code>, previous: Previous) -> Self::Output {
        PreparedPartition {
            app: self,
            previous,
            layout: *Settings::get_field(self, PhantomData),
            capacity: *Capacity::get_field(self, PhantomData),
            marker: PhantomData,
        }
    }
}

impl<App, Code, S, Previous, Group, Assignment, Mode, Via> StartPrepared<Code, S, Mode, Via>
    for PreparedPartition<'_, App, Previous, Group, Assignment>
where
    App: HasErrorType,
    S: Stream,
    Previous: AttachStream<S, Mode, Via>,
    for<'a> Assignment: Handler<App, Code, (&'a Previous::Item, Layout), Output = usize>,
{
    type Outcome = RouteOutcome<Previous::Item, PartitionId<Group>, PartitionError<App::Error>>;
    type Outputs = PartitionOutputs<Previous::Item, Group>;

    fn start_prepared(
        self,
        tag: PhantomData<Code>,
        source: S,
    ) -> (
        RouteOwner<impl Future<Output = Self::Outcome>>,
        Self::Outputs,
    ) {
        let layout = self.layout;
        let (senders, receivers) = (0..layout.count.get())
            .map(|_| {
                let (sender, receiver) = output(self.capacity);
                (((), sender), Some(receiver))
            })
            .unzip();
        let owner = drive(
            move || self.previous.attach(source),
            senders,
            async move |item| {
                let index = Assignment::handle(self.app, tag, (item, layout))
                    .await
                    .map_err(PartitionError::Extraction)?;
                if index >= layout.count.get() {
                    return Err(PartitionError::InvalidIndex {
                        index,
                        count: layout.count,
                    });
                }
                Ok(PartitionId::<Group>::new(index))
            },
            |_, id| Some(id.index),
        );
        (
            owner,
            PartitionOutputs {
                receivers,
                group: PhantomData,
            },
        )
    }
}
