use core::borrow::Borrow;

use cgp::prelude::*;
use tokio::runtime::Runtime;

use crate::runtime::{BlockOn, BlockOnComponent, HasRuntime, HasRuntimeType};

/// Drives futures on the application's selected Tokio runtime.
#[derive(Clone, Copy)]
pub struct BlockingProvider;

#[cgp_impl(BlockingProvider)]
#[use_type(HasRuntimeType.Runtime as SelectedRuntime)]
impl BlockOn
where
    Self: HasRuntime,
    SelectedRuntime: Borrow<Runtime>,
{
    fn block_on<F: Future>(&self, future: F) -> F::Output {
        self.runtime().borrow().block_on(future)
    }
}
