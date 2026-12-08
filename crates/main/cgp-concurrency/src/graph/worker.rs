use alloc::boxed::Box;
use alloc::sync::{Arc, Weak};
use core::marker::PhantomData;

use async_lock::Mutex;
use cgp::prelude::{CanRaiseError, HasErrorType};
use cgp_concurrency_runtime::{CanSpawnTask, TaskFailure};
use cgp_handler::Handler;
use futures_util::future::BoxFuture;

use super::{
    GraphError, GraphNode, GraphOutputs, HandlerGraph, NodeId, ReadValues, Ready, RegisterWith,
    RegisteredNode, Registration, ShareOutput, VisitNode, WorkerExecution,
};
use crate::SendHandler;

// Each producer writes once. The scheduler reads only after observing completion.
// No slot is locked across a handler call or await.
type Slot<T> = Mutex<Option<(T, usize)>>;

/// The right to move a worker node's output once.
pub struct WorkerOutput<T> {
    id: NodeId,
    slot: Weak<Slot<T>>,
}

impl<T> GraphNode for WorkerOutput<T> {
    fn id(&self) -> NodeId {
        self.id.clone()
    }
}

impl<T> ReadValues for WorkerOutput<T> {
    type Values = T;

    fn visit(&self, visit: &mut VisitNode<'_>) -> Result<(), GraphError> {
        visit(&self.id)
    }

    fn read(self, _: &Ready) -> T {
        take(&self.slot).0
    }
}

fn take<T>(slot: &Weak<Slot<T>>) -> (T, usize) {
    slot.upgrade()
        .expect("validated graph owns the slot")
        .try_lock()
        .expect("exclusive graph access")
        .take()
        .expect("validated producer succeeded")
}

/// A worker read of a shared producer. Both slots belong to the graph.
pub struct SharedWorkerOutput<T> {
    id: NodeId,
    owner: Arc<()>,
    source: Weak<Slot<T>>,
    shared: Weak<Slot<Arc<T>>>,
}

impl<T> Clone for SharedWorkerOutput<T> {
    fn clone(&self) -> Self {
        Self {
            id: self.id.clone(),
            owner: self.owner.clone(),
            source: self.source.clone(),
            shared: self.shared.clone(),
        }
    }
}

impl<T> GraphNode for SharedWorkerOutput<T> {
    fn id(&self) -> NodeId {
        self.id.clone()
    }
}

impl<T> ReadValues for SharedWorkerOutput<T> {
    type Values = Arc<T>;

    fn visit(&self, visit: &mut VisitNode<'_>) -> Result<(), GraphError> {
        if !Arc::ptr_eq(&self.owner, &self.id.graph) {
            return Err(GraphError::ForeignNode(self.id.index));
        }
        visit(&self.id)
    }

    fn read(self, _: &Ready) -> Arc<T> {
        let slot = self
            .shared
            .upgrade()
            .expect("validated graph owns the shared slot");
        let mut cached = slot.try_lock().expect("exclusive graph access");
        let (value, reads) = cached.take().unwrap_or_else(|| {
            let (value, reads) = take(&self.source);
            (Arc::new(value), reads)
        });
        if reads > 1 {
            *cached = Some((value.clone(), reads - 1));
        }
        value
    }
}

impl<App, Code, H, Inputs, Output> RegisteredNode<App, Code, WorkerExecution>
    for Registration<H, Inputs, Arc<Slot<Output>>>
where
    App: super::HasAsyncExecutor<Executor = WorkerExecution>
        + CanSpawnTask
        + CanRaiseError<TaskFailure>
        + Send
        + Sync
        + 'static,
    App::Error: Send + 'static,
    Inputs: ReadValues + Send,
    Inputs::Values: Send + 'static,
    Output: Send + 'static,
    H: SendHandler<App, Code, Inputs::Values, Output = Output>,
{
    fn job<'run>(
        &mut self,
        app: &'run Arc<App>,
        index: usize,
        reads: usize,
    ) -> BoxFuture<'run, (usize, Result<(), App::Error>)>
    where
        Self: 'run,
    {
        let input = self.take_input();
        let slot = Arc::downgrade(&self.output);
        let task = WorkerExecution::submit::<App, Code, H, _, _>(app, input, move |value| {
            // The join carries only status. Release unused results even if the
            // coordinator is paused or has discarded the slot during a drain.
            if reads > 0
                && let Some(slot) = slot.upgrade()
            {
                *slot.try_lock().expect("exclusive producer access") = Some((value, reads));
            }
        });
        Box::pin(async move { (index, task.await) })
    }
}

impl<App, Code, H, Inputs> RegisterWith<App, Code, H, WorkerExecution> for Inputs
where
    App: super::HasAsyncExecutor<Executor = WorkerExecution> + HasErrorType,
    Inputs: GraphOutputs,
    H: Handler<App, Code, Inputs::Output>,
    Registration<H, Inputs, Arc<Slot<H::Output>>>:
        RegisteredNode<App, Code, WorkerExecution> + Send,
{
    fn register_with<'g>(self, graph: &mut HandlerGraph<'g, App, Code>) -> WorkerOutput<H::Output>
    where
        Self: 'g,
        H: 'g,
        H::Output: 'g,
    {
        let output = Arc::new(Mutex::new(None));
        let slot = Arc::downgrade(&output);
        let id = graph.push(Box::new(Registration::<H, _, _> {
            handler: PhantomData,
            inputs: Some(self),
            output,
        }));
        WorkerOutput { id, slot }
    }
}

impl<T: Send + Sync> ShareOutput<T> for WorkerExecution {
    fn share<'g, App: super::HasAsyncExecutor<Executor = Self>, Code>(
        graph: &mut HandlerGraph<'g, App, Code>,
        output: WorkerOutput<T>,
    ) -> SharedWorkerOutput<T>
    where
        T: 'g,
    {
        let slot = Arc::new(Mutex::new(None));
        let shared = Arc::downgrade(&slot);
        graph.registrations.shared_slots.push(slot);
        SharedWorkerOutput {
            id: output.id,
            owner: graph.identity.clone(),
            source: output.slot,
            shared,
        }
    }
}
