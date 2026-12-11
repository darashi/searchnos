use std::fmt::Display;
use std::io::{self, IsTerminal, Write};
use std::time::{Duration, Instant};

const REDRAW_INTERVAL: Duration = Duration::from_millis(100);
const CLEAR_LINE: &str = "\r\x1b[2K";

pub enum Unit {
    Events,
    Bytes,
    Files,
}

pub struct Progress {
    unit: Unit,
    visible: bool,
    started: Instant,
    last_draw: Option<Instant>,
}

impl Progress {
    pub fn new(unit: Unit) -> Self {
        Self {
            unit,
            visible: io::stderr().is_terminal() && std::env::var("TERM").as_deref() != Ok("dumb"),
            started: Instant::now(),
            last_draw: None,
        }
    }

    pub fn update(&mut self, position: u64, total: Option<u64>) {
        if !self.visible {
            return;
        }
        let now = Instant::now();
        if self
            .last_draw
            .is_some_and(|last| now - last < REDRAW_INTERVAL)
        {
            return;
        }
        self.last_draw = Some(now);

        let elapsed = now - self.started;
        let position = position.min(total.unwrap_or(u64::MAX));
        let rate = if elapsed.is_zero() {
            0.0
        } else {
            position as f64 / elapsed.as_secs_f64()
        };
        let speed = match self.unit {
            Unit::Events => format!("{rate:.2} ev/s"),
            Unit::Files => format!("{rate:.2} files/s"),
            Unit::Bytes => format!("{}/s", format_bytes(rate as u64)),
        };
        let time = format_time(elapsed.as_secs());

        let line = if let Some(total) = total {
            let percent = (u128::from(position) * 100)
                .checked_div(u128::from(total))
                .unwrap_or(100);
            let bar = "#".repeat(percent as usize / 5);
            let counts = match self.unit {
                Unit::Bytes => format!("{}/{}", format_bytes(position), format_bytes(total)),
                _ => format!("{position}/{total}"),
            };
            let eta = if rate > 0.0 {
                format_time(((total - position) as f64 / rate) as u64)
            } else {
                "--:--:--".to_owned()
            };
            format!("{percent:>3}%|{bar:<20}| {counts} [{time}<{eta}, {speed}]")
        } else {
            let frame = (elapsed.as_millis() / REDRAW_INTERVAL.as_millis()) % 4;
            let spinner = ['|', '/', '-', '\\'][frame as usize];
            format!("{spinner} {position} events [{time}, {speed}]")
        };
        let _ = write!(io::stderr().lock(), "{CLEAR_LINE}{line}");
    }

    pub fn finish(mut self, message: impl Display) {
        if self.visible {
            self.clear();
            let _ = writeln!(io::stderr().lock(), "{message}");
        }
    }

    fn clear(&mut self) {
        if self.last_draw.take().is_some() {
            let _ = write!(io::stderr().lock(), "{CLEAR_LINE}");
        }
    }
}

impl Drop for Progress {
    fn drop(&mut self) {
        self.clear();
    }
}

fn format_time(seconds: u64) -> String {
    format!(
        "{:02}:{:02}:{:02}",
        seconds / 3600,
        seconds / 60 % 60,
        seconds % 60
    )
}

pub fn format_bytes(bytes: u64) -> String {
    if bytes < 1024 {
        return format!("{bytes} B");
    }
    let exponent = bytes.ilog2() / 10;
    let unit = ["B", "KiB", "MiB", "GiB", "TiB", "PiB", "EiB"][exponent as usize];
    let value = bytes as f64 / (1u64 << (10 * exponent)) as f64;
    format!("{value:.2} {unit}")
}
