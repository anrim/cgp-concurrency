use cgp::base::types::{Cons, Nil};
use cgp::prelude::*;
use cgp::types::TypeProvider;
use cgp_handler::{AsyncComputer, Handler, HandlerComponent};

use crate::group::HandlerList;
use crate::{ExecutesHandlers, Join};

/// Run a product of handlers on the same input as one fallible pipeline stage.
///
/// This stage implements [`Handler`] and delegates group execution to a
/// provider for the exact job list. Use it in a pipe when several handlers
/// can work on the same input concurrently.
///
/// By default [`Join`] uses the [application executor](crate::AsyncExecutorComponent)
/// to poll inline or spawn local or worker tasks. Each branch gets a
/// clone of the input except the last, which takes the original. A single branch
/// can therefore consume a non-cloneable input. Use a cheap handle for large data.
///
/// The stage waits for every branch and returns the ordered successes or the
/// first error in declaration order. Dropping a join releases inline branches
/// and requests abort for pending tasks.
///
/// Use [`Join`] for a fixed list of distinct inputs and individual results.
///
/// ```rust
/// extern crate cgp_core as cgp;
/// use cgp::prelude::*;
/// use cgp_concurrency::prelude::*;
/// use cgp_handler::PipeHandlers;
///
/// type Both = ParallelHandlers<Product![ReturnInput, ReturnInput]>;
/// type Pipeline = PipeHandlers<Product![ReturnInput, Both]>;
/// let app = ErrorOnly::<()>::default();
/// let product![a, b] = futures_lite::future::block_on(
///     Pipeline::handle(&app, PhantomData::<()>, "image")
/// ).unwrap();
/// assert_eq!((a, b), ("image", "image"));
/// ```
///
/// ## Run checks on a stream
///
/// With [`crate::StreamPipeline`] in scope, `Checks::stream(&app, tag, source)`
/// runs the branches for one item at a time. The next read resumes a pending
/// group or starts the next item. Each group yields one `Result`, including
/// errors, which a following stream stage receives intact.
///
/// To overlap requests, use [`Map::<Checks>::stream`](crate::Map) with a
/// `map_limit` on the application. Each group holds one slot until delivery.
/// Workers need [`crate::SendHandler`] for the branches and, when mapping,
/// for the group itself.
///
/// A feed with two branches needs items that can be cloned.
///
/// ```compile_fail,E0277
/// # extern crate cgp_core as cgp;
/// # use cgp::prelude::*;
/// # use cgp_concurrency::prelude::*;
/// struct Owned;
/// type Both = ParallelHandlers<Product![ReturnInput, ReturnInput]>;
/// type Feed = futures_util::stream::Empty<Owned>;
/// fn require_stream<P: StreamPipeline<'static, ErrorOnly<()>, (), Feed>>() {}
/// require_stream::<Both>();
/// ```
///
/// ## Select execution on the context
///
/// For `type Stage = ParallelHandlers<Jobs, UseContext>`, implement
/// [`HasType<Stage>`](cgp::types::HasType) on the context. Its associated type
/// selects an [`AsyncComputer`] for this job list. More generally, `Select` is
/// a [`TypeProvider`] keyed by the complete stage type.
///
/// The provider implements [`ExecutesHandlers`] for the exact job list. It
/// receives the original code tag and returns every result in declaration
/// order. The stage distributes the input and collects the results.
///
/// ```rust
#[doc = include_str!("../examples/parallel.rs")]
/// ```
///
/// ## Check the selected job list
///
/// Both jobs return their input. Reversing them preserves the result types,
/// but the join no longer runs the declared job list. Rust rejects it.
///
/// ```compile_fail,E0277
/// # extern crate cgp_core as cgp;
/// # use cgp::prelude::*;
/// # use cgp_concurrency::prelude::*;
/// type A = ReturnInput;
/// type B = cgp_handler::PipeHandlers<Product![ReturnInput]>;
/// type Stage = ParallelHandlers<Product![A, B], UseType<Join<Product![B, A]>>>;
/// fn require_stage<H: Handler<ErrorOnly<()>, (), u8>>() {}
/// require_stage::<Stage>();
/// ```
///
/// A context binding must preserve the same order.
///
/// ```compile_fail,E0277
/// # extern crate cgp_core as cgp;
/// # use cgp::component::UseContext;
/// # use cgp::prelude::*;
/// # use cgp::types::HasType;
/// # use cgp_concurrency::prelude::*;
/// type A = ReturnInput;
/// type B = cgp_handler::PipeHandlers<Product![ReturnInput]>;
/// type Stage = ParallelHandlers<Product![A, B], UseContext>;
/// struct App;
/// impl HasErrorType for App { type Error = (); }
/// delegate_components! { App { AsyncExecutorComponent: InlineExecution } }
/// impl HasType<Stage> for App {
///     type Type = Join<Product![B, A]>;
/// }
/// fn require_stage<H: Handler<App, (), u8>>() {}
/// require_stage::<Stage>();
/// ```
pub struct ParallelHandlers<Jobs, Select = UseType<Join<Jobs>>>(PhantomData<(Jobs, Select)>);

#[cgp_impl(ParallelHandlers<Jobs, Select>)]
#[use_type(HasErrorType.Error)]
impl<Code, Input, Jobs, Select, Results, Outputs> Handler<Code, Input>
where
    Jobs: Distribute<Input>,
    Jobs: HandlerList<Self, Code, Jobs::Inputs, Output = Results>,
    Select: TypeProvider<Self, ParallelHandlers<Jobs, Select>>,
    Select::Type:
        ExecutesHandlers<Jobs> + AsyncComputer<Self, Code, Jobs::Inputs, Output = Results>,
    Results: Collect<Error, Output = Outputs>,
{
    type Output = Outputs;

    #[expect(
        clippy::manual_async_fn,
        reason = "An async fn captures the command tag and would require Code: Send"
    )]
    fn handle(
        &self,
        _: PhantomData<Code>,
        input: Input,
    ) -> impl Future<Output = Result<Outputs, Error>> {
        async move {
            Select::Type::compute_async(self, PhantomData::<Code>, Jobs::distribute(input))
                .await
                .collect_results()
        }
    }
}

trait Distribute<Input> {
    type Inputs;
    fn distribute(input: Input) -> Self::Inputs;
}

impl<Input> Distribute<Input> for Nil {
    type Inputs = Nil;
    fn distribute(_: Input) -> Nil {
        Nil
    }
}

impl<Job, Input> Distribute<Input> for Cons<Job, Nil> {
    type Inputs = Cons<Input, Nil>;
    fn distribute(input: Input) -> Self::Inputs {
        Cons(input, Nil)
    }
}

impl<Job, Next, Tail, Input: Clone> Distribute<Input> for Cons<Job, Cons<Next, Tail>>
where
    Cons<Next, Tail>: Distribute<Input>,
{
    type Inputs = Cons<Input, <Cons<Next, Tail> as Distribute<Input>>::Inputs>;
    fn distribute(input: Input) -> Self::Inputs {
        Cons(input.clone(), Cons::<Next, Tail>::distribute(input))
    }
}

trait Collect<E> {
    type Output;
    fn collect_results(self) -> Result<Self::Output, E>;
}

impl<E> Collect<E> for Nil {
    type Output = Nil;
    fn collect_results(self) -> Result<Nil, E> {
        Ok(Nil)
    }
}

impl<T, E, Tail: Collect<E>> Collect<E> for Cons<Result<T, E>, Tail> {
    type Output = Cons<T, Tail::Output>;
    fn collect_results(self) -> Result<Self::Output, E> {
        Ok(Cons(self.0?, self.1.collect_results()?))
    }
}
