use std::sync::Arc;

use tokio::runtime::{Handle, Runtime};

pub(crate) trait HasTokioHandle {
    fn tokio_handle(&self) -> &Handle;
}

impl HasTokioHandle for Runtime {
    fn tokio_handle(&self) -> &Handle {
        self.handle()
    }
}

impl HasTokioHandle for Handle {
    fn tokio_handle(&self) -> &Handle {
        self
    }
}

impl<R: HasTokioHandle> HasTokioHandle for &R {
    fn tokio_handle(&self) -> &Handle {
        (**self).tokio_handle()
    }
}

impl<R: HasTokioHandle> HasTokioHandle for Arc<R> {
    fn tokio_handle(&self) -> &Handle {
        (**self).tokio_handle()
    }
}
