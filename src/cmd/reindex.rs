use searchnos_db::ReindexProgressPhase;

use crate::cli::CommonArgs;
use crate::progress::{Progress, Unit};

/// Rebuild partition search and visibility sidecars.
pub async fn run(common: CommonArgs, force: bool) -> anyhow::Result<()> {
    let db = common.open_db()?;
    let mut progress = Progress::new(Unit::Files);
    let mut completed = 0;

    let stats = db
        .reindex_with_progress(force, |file| {
            if matches!(
                file.phase,
                ReindexProgressPhase::Finished | ReindexProgressPhase::Skipped
            ) {
                completed += 1;
            }
            progress.update(completed, Some(file.file_total));
        })
        .map_err(|err| anyhow::anyhow!("failed to reindex database: {err}"))?;

    progress.finish(format_args!(
        "Reindexed {} partition files ({} skipped, {} events)",
        stats.files, stats.skipped_files, stats.events
    ));

    Ok(())
}
