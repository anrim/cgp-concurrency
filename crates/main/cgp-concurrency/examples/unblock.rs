use std::io;
use std::path::PathBuf;

use cgp_concurrency::smol::Executor;
use cgp_concurrency::stream;
use futures_lite::StreamExt;

fn main() -> io::Result<()> {
    let path = std::env::args_os().nth(1).map_or_else(
        || PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml"),
        PathBuf::from,
    );
    // Queued and running closures share two slots.
    let app = Executor::new().with_blocking(2)?;
    // The worker owns the path. Submission returns immediately.
    let mut reads = stream::once(path).map(|input| app.unblock(move || std::fs::read(input)));
    let task = app.block_on(reads.next()).expect("one file");
    // Propagate worker failure first, then the file’s I/O error.
    let read = app.block_on(task).into_result().map_err(io::Error::other)?;
    println!("Read {} bytes", read?.len());
    Ok(())
}
