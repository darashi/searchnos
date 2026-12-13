use std::collections::HashSet;
use std::fs::File;
use std::io::{BufRead, BufReader};

use anyhow::Context;
use nostrwire::KindClass;
use searchnos::config::parse_fetch_kinds;
use searchnos::db_adapter::insert_event_json;

use crate::cli::{CommonArgs, ImportArgs};
use crate::progress::{Progress, Unit};

#[derive(Debug)]
struct ImportSummary {
    inserted: usize,
    skipped_kind: usize,
}

pub async fn run(common: CommonArgs, args: ImportArgs) -> anyhow::Result<()> {
    let summary = tokio::task::spawn_blocking(move || import_blocking(common, args)).await??;
    tracing::info!(
        inserted = summary.inserted,
        skipped_kind = summary.skipped_kind,
        "import completed"
    );
    Ok(())
}

fn import_blocking(common: CommonArgs, args: ImportArgs) -> Result<ImportSummary, anyhow::Error> {
    let fetch_kinds = parse_fetch_kinds(&args.fetch_kinds)?;
    let allowed_kinds: Option<HashSet<u16>> = if fetch_kinds.is_empty() {
        None
    } else {
        Some(fetch_kinds.into_iter().collect())
    };

    let file = File::open(&args.import_path)
        .with_context(|| format!("failed to open {}", args.import_path))?;
    let total_bytes = file.metadata()?.len();
    let mut reader = BufReader::new(file);
    let db = common.open_db()?;
    let mut progress = Progress::new(Unit::Bytes);

    let mut inserted = 0usize;
    let mut skipped_kind = 0usize;
    let mut bytes_read = 0u64;
    let mut line = String::new();
    for line_number in 1usize.. {
        line.clear();
        let n = reader
            .read_line(&mut line)
            .with_context(|| format!("failed to read line {line_number}"))?;
        if n == 0 {
            break;
        }
        bytes_read += n as u64;
        progress.update(bytes_read, Some(total_bytes));
        let raw_line = line.trim_end_matches(['\r', '\n']);
        if raw_line.trim().is_empty() {
            continue;
        }

        #[derive(serde::Deserialize)]
        struct EventKind {
            kind: u16,
        }
        let event: EventKind = serde_json::from_str(raw_line)
            .with_context(|| format!("failed to parse event at line {line_number}"))?;
        if KindClass::of(event.kind) == KindClass::Ephemeral
            || allowed_kinds
                .as_ref()
                .is_some_and(|kinds| !kinds.contains(&event.kind))
        {
            skipped_kind += 1;
        } else {
            insert_event_json(&db, raw_line)
                .with_context(|| format!("failed to import event at line {line_number}"))?;
            inserted += 1;
        }
    }

    if inserted + skipped_kind > 0 {
        progress.finish(format_args!(
            "Imported {inserted} events (skipped {skipped_kind}) into {}",
            common.db_path
        ));
    }

    Ok(ImportSummary {
        inserted,
        skipped_kind,
    })
}

#[cfg(test)]
mod tests {
    use nostr_sdk::prelude::{FinalizeEvent, Kind};
    use std::io::Write;

    use super::*;

    #[tokio::test]
    async fn import_respects_fetch_kinds() {
        use std::fs::{self, File};

        let temp_dir = std::env::temp_dir().join(format!(
            "searchnos-import-test-{}",
            getrandom::u64().unwrap()
        ));
        fs::create_dir_all(&temp_dir).unwrap();

        let db_path = temp_dir.join("db").display().to_string();
        let import_path = temp_dir.join("events.jsonl");

        let keys = nostr_sdk::prelude::Keys::generate();
        let allowed_event = nostr_sdk::prelude::EventBuilder::new(Kind::TextNote, "こんにちは")
            .finalize(&keys)
            .unwrap();
        let skipped_event = nostr_sdk::prelude::EventBuilder::new(Kind::Metadata, "{}")
            .finalize(&keys)
            .unwrap();

        let mut file = File::create(&import_path).unwrap();
        write!(
            file,
            " \n{}\r\n\n{}",
            skipped_event.as_json(),
            allowed_event.as_json()
        )
        .unwrap();

        let summary = import_blocking(
            CommonArgs {
                db_path: db_path.clone(),
                compact_workers: None,
            },
            ImportArgs {
                import_path: import_path.display().to_string(),
                fetch_kinds: vec![Kind::TextNote.as_u16().to_string()],
            },
        )
        .unwrap();

        assert_eq!(summary.inserted, 1);
        assert_eq!(summary.skipped_kind, 1);

        fs::remove_dir_all(temp_dir).unwrap();
    }

    #[test]
    fn import_reports_physical_line_after_blank_lines() {
        let dir =
            std::env::temp_dir().join(format!("searchnos-lines-{}", getrandom::u64().unwrap()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("events.jsonl");
        std::fs::write(&file, "\r\n{\"kind\":20000}\n  \ninvalid").unwrap();
        let err = import_blocking(
            CommonArgs {
                db_path: dir.join("db").display().to_string(),
                compact_workers: None,
            },
            ImportArgs {
                import_path: file.display().to_string(),
                fetch_kinds: vec![],
            },
        )
        .unwrap_err();
        assert_eq!(err.to_string(), "failed to parse event at line 4");
        std::fs::remove_dir_all(dir).unwrap();
    }
}
