//! Fixed groups share a typed handler list and ordered polling across Join and Fork.

mod branches;
mod handlers;

pub(crate) use branches::{BranchList, Branches, JoinBranches, TaskBranches};
pub use handlers::ExecutesHandlers;
pub(crate) use handlers::HandlerList;
