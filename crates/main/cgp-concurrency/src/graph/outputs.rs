use cgp::base::types::{Cons, Nil};

use super::{GraphError, NodeId, NodeOutput};

/// A single node output, an empty `Nil`, or a `product![...]` of output handles.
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

pub(super) struct Supplied<T>(pub T);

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
            .and_then(|slot| slot.take())
            .expect("validated producer succeeded")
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
