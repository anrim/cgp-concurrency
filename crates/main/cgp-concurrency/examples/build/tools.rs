use std::io;
use std::num::NonZeroUsize;
use std::process::Command;
use std::sync::Arc;

use cgp_concurrency::prelude::CanUnblock;
use cgp_concurrency::smol::SmolBlockingPool;

pub struct Tools {
    pool: SmolBlockingPool,
    workspace: Arc<tempfile::TempDir>,
}

impl Tools {
    pub fn new() -> io::Result<Self> {
        let dir = tempfile::Builder::new().prefix("release-").tempdir()?;
        Ok(Self {
            pool: SmolBlockingPool::new(NonZeroUsize::new(3).unwrap()),
            workspace: Arc::new(dir),
        })
    }

    pub fn run_id(&self) -> String {
        self.workspace
            .path()
            .file_name()
            .unwrap()
            .to_string_lossy()
            .into_owned()
    }

    pub async fn run(&self, operation: &'static str, args: &[&str]) -> io::Result<String> {
        // A started command keeps its files alive even if the caller drops the future.
        let workspace = self.workspace.clone();
        let mut command = Command::new("sh");
        command
            .arg(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/examples/build/tools.sh"
            ))
            .arg(operation)
            .args(args);
        self.pool
            .unblock(move || {
                eprintln!("{operation}");
                output(command.current_dir(workspace.path()))
            })
            .await
            .into_result()
            .map_err(io::Error::other)?
    }
}

fn output(command: &mut Command) -> io::Result<String> {
    let result = command.output()?;
    if !result.status.success() {
        return Err(io::Error::other(format!(
            "{command:?} failed ({}) {}",
            result.status,
            String::from_utf8_lossy(&result.stderr)
        )));
    }
    Ok(String::from_utf8_lossy(&result.stdout).trim().to_owned())
}
