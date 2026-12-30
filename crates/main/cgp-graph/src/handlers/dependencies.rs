//! Group incoming edges in declaration order and count uses of each output.
use cgp::base::types::{Cons, Nil};
use cgp::field::traits::MapType;
use cgp::field::types::Field;

use super::inputs::{Moved, Unused};
use crate::topology::{Here, There};

// Start each node with no incoming edges.
pub struct Root;

impl MapType for Root {
    type Map<Node> = Field<Node, (Nil, Unused)>;
}

// Walk the common prefix. Once we reach the producer, Y is the distance
// from the consumer back to this producer, counting the previous result as Here.
#[diagnostic::on_unimplemented(message = "a dependency must come from an earlier node")]
pub trait AddEdge<From, To, X, Y> {
    type Rows;
}

impl<From, To, X, Y, Head, Tail> AddEdge<From, To, There<X>, There<Y>> for Cons<Head, Tail>
where
    Tail: AddEdge<From, To, X, Y>,
{
    type Rows = Cons<Head, Tail::Rows>;
}

impl<From, To, Y, Inputs, Uses, Tail> AddEdge<From, To, Here, There<Y>>
    for Cons<Field<From, (Inputs, Uses)>, Tail>
where
    Tail: Connect<To, Y, Field<From, Y>>,
{
    type Rows = Cons<Field<From, (Inputs, Moved<Uses>)>, Tail::Rows>;
}

pub trait Connect<To, Position, Source> {
    type Rows;
}

impl<To, Source, Inputs, Uses, Tail> Connect<To, Here, Source>
    for Cons<Field<To, (Inputs, Uses)>, Tail>
{
    type Rows = Cons<Field<To, (Cons<Source, Inputs>, Uses)>, Tail>;
}

impl<To, P, Source, Head, Tail> Connect<To, There<P>, Source> for Cons<Head, Tail>
where
    Tail: Connect<To, P, Source>,
{
    type Rows = Cons<Head, Tail::Rows>;
}

// Prepend each source after processing the tail to preserve incoming edge order.
pub trait Incoming<Positions, Rows> {
    type Output;
}

impl<Rows> Incoming<Nil, Rows> for Nil {
    type Output = Rows;
}

impl<From, To, Tail, X, Y, Rest, Rows> Incoming<Cons<(X, Y), Rest>, Rows> for Cons<(From, To), Tail>
where
    Tail: Incoming<Rest, Rows>,
    Tail::Output: AddEdge<From, To, X, Y>,
{
    type Output = <Tail::Output as AddEdge<From, To, X, Y>>::Rows;
}
