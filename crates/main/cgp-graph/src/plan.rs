//! Match each input to the request or one earlier output.
//! If two sources match, Rust cannot infer a unique path.
use core::marker::PhantomData;

use cgp::base::types::{Cons, Nil};
use cgp::field::types::Field;
use cgp::prelude::HasErrorType;
use cgp_handler::Handler;

use crate::{Dag, DagPlan};

// Tie the paths to this graph, application, command and request type.
// Otherwise one graph's proof could hide an ambiguity in another.
pub struct ProofFor<Signature, Paths>(PhantomData<(Signature, Paths)>);

pub trait Checked<App, Code, Input, Proof> {
    type Last;
    type Roots;
    type Retained;
}

impl<App, Code, Input, First, Rest, Paths>
    Checked<App, Code, Input, ProofFor<(Self, App, Code, Input), Paths>> for Dag<Cons<First, Rest>>
where
    App: HasErrorType,
    First: Handler<App, Code, Input>,
    Rest: Resolve<App, Code, Cons<Field<First::Output, Unused>, Request<Input>>, Paths>,
{
    type Last = Rest::Output;
    type Roots = Rest::Roots;
    type Retained = Rest::Retained;
}

impl<App, Code, Input, Handlers, Proof> DagPlan<App, Code, Input, Proof> for Dag<Handlers>
where
    App: HasErrorType,
    Self: Checked<App, Code, Input, Proof>,
{
    type Output = Self::Last;
}

#[diagnostic::on_unimplemented(
    message = "cannot resolve the remaining DAG handlers `{Self}`",
    note = "each input needs the request or one unique earlier output"
)]
pub trait Resolve<App, Code, Sources, Proof> {
    type Output;
    type Roots;
    type Retained;
}

impl<App, Code, Last, Earlier> Resolve<App, Code, Cons<Field<Last, Unused>, Earlier>, Nil> for Nil
where
    Earlier: ValidUses,
{
    type Output = Last;
    type Roots = Earlier::Roots;
    type Retained = Earlier::Retained;
}

impl<App, Code, Sources, Job, Rest, Input, Path, Tail>
    Resolve<App, Code, Sources, Cons<(Input, Path), Tail>> for Cons<Job, Rest>
where
    App: HasErrorType,
    Job: Handler<App, Code, Input>,
    Input: Select<Sources, Path>,
    Rest: Resolve<App, Code, Cons<Field<Job::Output, Unused>, Input::Updated>, Tail>,
{
    type Output = Rest::Output;
    type Roots = Rest::Roots;
    type Retained = Rest::Retained;
}

// A product can come from one job or combine outputs in the order requested.
pub struct Single<Path>(PhantomData<Path>);
pub struct Join<Paths>(PhantomData<Paths>);

pub trait Select<Sources, Path> {
    type Updated;
}

impl<Input, Sources, Path> Select<Sources, Single<Path>> for Input
where
    Sources: Take<Input, Path>,
{
    type Updated = Sources::Updated;
}

impl<Head, Tail, Sources, Paths> Select<Sources, Join<Paths>> for Cons<Head, Tail>
where
    Sources: TakeAll<Self, Paths>,
{
    type Updated = Sources::Updated;
}

pub trait TakeAll<Inputs, Paths> {
    type Updated;
}

impl<Sources> TakeAll<Nil, Nil> for Sources {
    type Updated = Self;
}

impl<Sources, Head, Tail, Path, Rest> TakeAll<Cons<Head, Tail>, Cons<Path, Rest>> for Sources
where
    Sources: Take<Head, Path>,
    Sources::Updated: TakeAll<Tail, Rest>,
{
    type Updated = <Sources::Updated as TakeAll<Tail, Rest>>::Updated;
}

pub struct Here;
pub struct There<Path>(PhantomData<Path>);
pub struct Request<Input, Uses = Moved<Unused>>(PhantomData<(Input, Uses)>);
pub struct Unused;
pub struct Moved<Previous>(PhantomData<Previous>);

#[diagnostic::on_unimplemented(message = "no request or earlier output supplies `{Input}`")]
pub trait Take<Input, Path> {
    type Updated;
}

impl<Input, Uses> Take<Input, Here> for Request<Input, Uses> {
    type Updated = Request<Input, Moved<Uses>>;
}

impl<Input, Uses, Rest> Take<Input, Here> for Cons<Field<Input, Uses>, Rest> {
    type Updated = Cons<Field<Input, Moved<Uses>>, Rest>;
}

impl<Input, Path, Head, Rest> Take<Input, There<Path>> for Cons<Head, Rest>
where
    Rest: Take<Input, Path>,
{
    type Updated = Cons<Head, Rest::Updated>;
}

// Check moves after matching. Removing a used source could make two
// producers of the same type look like a unique match.
#[diagnostic::on_unimplemented(message = "a DAG output cannot be moved more than once")]
pub trait ValidUse {}

impl ValidUse for Unused {}
impl ValidUse for Moved<Unused> {}

// Reverse the newest-first list into declaration order. Returning the
// final result to the caller counts as its one move.
pub trait ValidUses<Acc = Cons<Moved<Unused>, Nil>> {
    type Roots;
    type Retained;
}

impl<Input, Uses, Acc> ValidUses<Acc> for Request<Input, Uses> {
    type Roots = Uses;
    type Retained = Acc;
}

impl<Value, Use: ValidUse, Rest, Acc> ValidUses<Acc> for Cons<Field<Value, Use>, Rest>
where
    Rest: ValidUses<Cons<Use, Acc>>,
{
    type Roots = Rest::Roots;
    type Retained = Rest::Retained;
}
