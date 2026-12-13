use crate::cli::CommonArgs;
use crate::progress::format_bytes;
use searchnos_db::SearchnosDB;

/// Compact the current hot event file into per-day partitions.
pub async fn run(common: CommonArgs) -> anyhow::Result<()> {
    let db = common.open_db()?;
    compact_and_print(&db)?;

    Ok(())
}

pub fn compact_and_print(db: &SearchnosDB) -> anyhow::Result<()> {
    let stats = db
        .compact()
        .map_err(|err| anyhow::anyhow!("failed to compact database: {err}"))?;

    println!(
        "Compacted {} events from {} into {} partition files",
        stats.events,
        format_bytes(stats.bytes),
        stats.files
    );

    Ok(())
}
