use std::fs::File;
use std::io::BufReader;
use std::path::PathBuf;

use anyhow::{Context, ensure};

use crate::cli::CommonArgs;
use crate::cmd::compact::compact_and_print;
use crate::progress::{Progress, Unit, format_bytes};

/// Load stored ndb notes from length-prefixed binary streams.
pub async fn run(common: CommonArgs, input_paths: Vec<PathBuf>) -> anyhow::Result<()> {
    ensure!(
        !input_paths.is_empty(),
        "at least one input dump file is required"
    );

    let inputs = input_paths
        .into_iter()
        .map(|path| {
            path.metadata()
                .with_context(|| format!("failed to read metadata for {}", path.display()))
                .map(|metadata| metadata.len())
                .map(|bytes| (path, bytes))
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    let total_bytes = inputs.iter().map(|(_, bytes)| *bytes).sum();

    let db = common.open_db()?;

    let mut progress = Progress::new(Unit::Bytes);

    let mut total_count = 0u64;
    let mut bytes_read = 0u64;
    for (input_path, input_bytes) in &inputs {
        let file = File::open(input_path)
            .with_context(|| format!("failed to open {}", input_path.display()))?;
        let mut reader = BufReader::new(file);
        let count = db
            .load_events_with_progress(&mut reader, |record| {
                progress.update(bytes_read + record.bytes_read, Some(total_bytes));
            })
            .with_context(|| format!("failed to load events from {}", input_path.display()))?;

        bytes_read += input_bytes;
        total_count += count;
    }

    progress.finish(format_args!(
        "Loaded {total_count} events ({}) from {} files",
        format_bytes(bytes_read),
        inputs.len()
    ));

    compact_and_print(&db)?;

    Ok(())
}
