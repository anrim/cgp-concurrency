//! Select each handler's input type and check that each result moves at most once.
use core::marker::PhantomData;

use cgp::base::types::{Cons, Nil};
use cgp::field::types::Field;

use crate::topology::{Here, There};

pub struct Single<P>(PhantomData<P>);
pub struct Join<P>(PhantomData<P>);
pub struct Moved<Previous>(PhantomData<Previous>);
pub struct Unused;

// Match the producer's identity even when several handlers return the same type.
pub trait OutputAt<From, Path> {
    type Value;
}

impl<From, Value, Tail> OutputAt<From, Here> for Cons<Field<From, Value>, Tail> {
    type Value = Value;
}

impl<From, P, Head, Tail> OutputAt<From, There<P>> for Cons<Head, Tail>
where
    Tail: OutputAt<From, P>,
{
    type Value = Tail::Value;
}

pub trait Inputs<Outputs> {
    type Values;
    type Paths;
}

impl<Outputs> Inputs<Outputs> for Nil {
    type Values = Nil;
    type Paths = Nil;
}

impl<Outputs, From, Path, Tail> Inputs<Outputs> for Cons<Field<From, Path>, Tail>
where
    Outputs: OutputAt<From, Path>,
    Tail: Inputs<Outputs>,
{
    type Values = Cons<Outputs::Value, Tail::Values>;
    type Paths = Cons<Path, Tail::Paths>;
}

// Only the number of edges determines the input shape. One edge carries
// its entire result, even if the result is itself a product.
pub trait Select<Paths, Request, Depth> {
    // Only roots consume the request. Count them to know when to move it.
    type Count<N>;
    type Input;
    type Path;
}

impl<Request, Depth> Select<Nil, Request, Depth> for Nil {
    type Count<N> = Moved<N>;
    type Input = Request;
    type Path = Single<Depth>;
}

impl<Request, Depth, Value, Path> Select<Cons<Path, Nil>, Request, Depth> for Cons<Value, Nil> {
    type Count<N> = N;
    type Input = Value;
    type Path = Single<Path>;
}

impl<Request, Depth, A, B, Tail, Paths> Select<Paths, Request, Depth> for Cons<A, Cons<B, Tail>> {
    type Count<N> = N;
    type Input = Self;
    type Path = Join<Paths>;
}

#[diagnostic::on_unimplemented(message = "a DAG output cannot be moved more than once")]
pub trait ValidUse {}
impl ValidUse for Unused {}
impl ValidUse for Moved<Unused> {}
