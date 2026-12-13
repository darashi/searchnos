mod cli;
mod cmd;
mod progress;

use clap::Parser;

use cli::{Cli, Command};

fn init_tracing() {
    let _ = tracing_log::LogTracer::init();
    let env_filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(env_filter)
        .without_time()
        .try_init();
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    init_tracing();
    let Cli { common, command } = Cli::parse();
    match command {
        Command::Stat => cmd::stat::run(common).await,
        Command::Compact => cmd::compact::run(common).await,
        Command::Reindex { force } => cmd::reindex::run(common, force).await,
        Command::Export => cmd::export::run(common).await,
        Command::Dump { output_path } => cmd::dump::run(common, output_path).await,
        Command::Load { input_paths } => cmd::load::run(common, input_paths).await,
        Command::Serve(args) => cmd::serve::run(common, *args).await,
        Command::Import(args) => cmd::import::run(common, args).await,
    }
}
