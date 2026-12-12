extern crate cgp_core as cgp;

use core::num::NonZeroUsize;

use async_channel::{Receiver, RecvError, bounded};
use cgp::component::UseContext;
use cgp::field::impls::UseField;
use cgp::field::traits::HasField;
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream;
use cgp_handler::Promote;
use futures_lite::future::block_on;

// Each active batch gets its own reader slots. Promote keeps individual read
// errors in the batch so the caller can inspect every result.
type Items = CollectMap<Read, UseField<Symbol!("items_per_batch")>>;
type Batches = CollectMap<Promote<Items>, UseContext>;

#[derive(HasField)]
struct App {
    items_per_batch: NonZeroUsize,
    active_batches: NonZeroUsize,
}

// The application can also choose a field by stage, keeping its layout private.
impl HasField<Batches> for App {
    type Value = NonZeroUsize;

    fn get_field(&self, _: PhantomData<Batches>) -> &NonZeroUsize {
        &self.active_batches
    }
}

impl HasErrorType for App {
    type Error = RecvError;
}

#[cgp_impl(new Read)]
impl Handler<(), Receiver<u32>> for App {
    type Output = u32;

    async fn handle(&self, _: PhantomData<()>, inbox: Receiver<u32>) -> Result<u32, RecvError> {
        inbox.recv().await
    }
}

delegate_components! {
    App {
        AsyncExecutorComponent: InlineExecution,
        AsyncComputerComponent: Batches,
    }
}

fn main() {
    let app = App {
        items_per_batch: NonZeroUsize::new(3).unwrap(),
        active_batches: NonZeroUsize::new(2).unwrap(),
    };

    // Each sensor sends one reading or disconnects. At most six reads can
    // overlap across the three batches, even when every inbox has to wait.
    let batches = [
        [Some(10), None, Some(12), Some(13)],
        [Some(20); 4],
        [Some(30); 4],
    ];
    let inboxes = batches.map(|batch| {
        batch.map(|reading| {
            let (send, inbox) = bounded(1);
            if let Some(value) = reading {
                send.try_send(value).unwrap();
            }
            inbox
        })
    });

    let results =
        block_on(app.compute_async(PhantomData::<()>, stream::iter(inboxes.map(stream::iter))));
    assert_eq!(
        results,
        [
            Ok(vec![Ok(10), Err(RecvError), Ok(12), Ok(13)]),
            Ok(vec![Ok(20); 4]),
            Ok(vec![Ok(30); 4]),
        ]
    );
    println!("{results:?}");
}
