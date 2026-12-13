use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::PathBuf;

use crate::cli::CommonArgs;
use crate::progress::{Progress, Unit, format_bytes};

/// Dump stored ndb notes to a length-prefixed binary stream.
pub async fn run(common: CommonArgs, output_path: PathBuf) -> anyhow::Result<()> {
    let db = common.open_db()?;
    let file = File::create(&output_path)?;
    let mut writer = BufWriter::new(file);

    let mut progress = Progress::new(Unit::Events);

    let mut bytes_written = 0u64;
    let count = db
        .dump_events_with_progress(&mut writer, |record| {
            bytes_written = record.bytes_written;
            progress.update(record.events_written, None);
        })
        .map_err(|err| anyhow::anyhow!("failed to dump events: {err}"))?;
    writer.flush()?;

    progress.finish(format_args!(
        "Dumped {count} events ({}) to {}",
        format_bytes(bytes_written),
        output_path.display()
    ));

    Ok(())
}
