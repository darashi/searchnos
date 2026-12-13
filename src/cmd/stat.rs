use crate::cli::CommonArgs;

pub async fn run(common: CommonArgs) -> anyhow::Result<()> {
    let db = common.open_db()?;
    let stats = db
        .database_stats()
        .map_err(|err| anyhow::anyhow!("failed to collect database stats: {err}"))?;

    println!("events:      {}", format_number(stats.events));
    println!("event bytes: {}", format_number(stats.event_bytes));

    Ok(())
}

fn format_number(value: usize) -> String {
    let digits = value.to_string();
    let len = digits.len();
    let mut formatted = String::with_capacity(len + len / 3);
    for (index, ch) in digits.chars().enumerate() {
        if index != 0 && (len - index).is_multiple_of(3) {
            formatted.push(',');
        }
        formatted.push(ch);
    }
    formatted
}
