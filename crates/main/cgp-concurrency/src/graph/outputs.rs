use alloc::sync::Arc;
use core::cell::Cell;

use cgp::base::types::{Cons, Nil};

use super::{GraphError, NodeId, NodeOutput, SharedNodeOutput};

enum StoredOutput<T> {
    Owned(T),
    Shared(Arc<T>),
}

// An occupied slot holds the value and the number of registered reads still to come.
pub(super) struct OutputSlot<T>(Cell<Option<(StoredOutput<T>, usize)>>);

impl<T> OutputSlot<T> {
    pub(super) fn new() -> Self {
        Self(Cell::new(None))
    }

    pub(super) fn publish(&self, value: T, reads: usize) {
        if reads > 0 {
            self.0.set(Some((StoredOutput::Owned(value), reads)));
        }
    }

    fn take_owned(&self) -> T {
        let Some((StoredOutput::Owned(value), 1)) = self.0.take() else {
            unreachable!("an owned output has exactly one reader");
        };
        value
    }

    fn take_shared(&self) -> Arc<T> {
        let (output, reads) = self.0.take().expect("validated producer succeeded");
        let value = match output {
            StoredOutput::Owned(value) => Arc::new(value),
            StoredOutput::Shared(value) => value,
        };
        if reads > 1 {
            self.0
                .set(Some((StoredOutput::Shared(Arc::clone(&value)), reads - 1)));
        }
        value
    }
}

/// An owned or shared node output, an empty `Nil`, or a `product![...]` of output handles.
/// The product's order determines the order of the values passed to a handler or caller.
pub trait GraphOutputs: ReadValues<Values = Self::Output> {
    /// Values obtained by consuming the selected handles.
    type Output;
}

impl<T: ReadValues> GraphOutputs for T {
    type Output = T::Values;
}

// Only the graph can extract values, after the selected producers succeed.
pub struct Ready(pub(super) ());

pub(super) type VisitNode<'a> = dyn FnMut(&NodeId) -> Result<(), GraphError> + 'a;

pub trait ReadValues {
    type Values;

    fn visit(&self, visit: &mut VisitNode<'_>) -> Result<(), GraphError>;
    fn read(self, ready: &Ready) -> Self::Values;
}

/// The input of a root registration. Use this type in a [`RegisterNode`](super::RegisterNode)
/// bound when a definition supports both local and worker registration.
pub struct Supplied<T>(pub(super) T);

impl<T> ReadValues for Supplied<T> {
    type Values = T;

    fn visit(&self, _: &mut VisitNode<'_>) -> Result<(), GraphError> {
        Ok(())
    }

    fn read(self, _: &Ready) -> T {
        self.0
    }
}

impl<T> ReadValues for NodeOutput<T> {
    type Values = T;

    fn visit(&self, visit: &mut VisitNode<'_>) -> Result<(), GraphError> {
        visit(&self.id)
    }

    fn read(self, _: &Ready) -> T {
        self.slot
            .upgrade()
            .expect("validated graph owns the slot")
            .take_owned()
    }
}

impl<T> ReadValues for SharedNodeOutput<T> {
    type Values = Arc<T>;

    fn visit(&self, visit: &mut VisitNode<'_>) -> Result<(), GraphError> {
        self.0.visit(visit)
    }

    fn read(self, _: &Ready) -> Arc<T> {
        self.0
            .slot
            .upgrade()
            .expect("validated graph owns the slot")
            .take_shared()
    }
}

impl ReadValues for Nil {
    type Values = Nil;

    fn visit(&self, _: &mut VisitNode<'_>) -> Result<(), GraphError> {
        Ok(())
    }

    fn read(self, _: &Ready) -> Nil {
        Nil
    }
}

impl<Head: ReadValues, Tail: ReadValues> ReadValues for Cons<Head, Tail> {
    type Values = Cons<Head::Values, Tail::Values>;

    fn visit(&self, visit: &mut VisitNode<'_>) -> Result<(), GraphError> {
        self.0.visit(visit)?;
        self.1.visit(visit)
    }

    fn read(self, ready: &Ready) -> Self::Values {
        Cons(self.0.read(ready), self.1.read(ready))
    }
}
