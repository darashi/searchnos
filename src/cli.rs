use std::num::{NonZeroU64, NonZeroUsize};
use std::path::PathBuf;

use clap::{Args as ClapArgs, Parser, Subcommand};
use nostrwire::{Limitation, RelayInformation};
use searchnos::config::{PublicKeyArg, parse_uri};
use searchnos::db_adapter::open_db_with_compact_workers;
use searchnos::search::handlers::{DEFAULT_SEARCH_LIMIT, MAX_SEARCH_LIMIT};

#[derive(Parser, Debug)]
#[command(about, long_about = None)]
pub struct Cli {
    #[command(flatten)]
    pub common: CommonArgs,

    #[command(subcommand)]
    pub command: Command,
}

#[derive(ClapArgs, Debug)]
pub struct CommonArgs {
    /// Path to searchnos-db storage directory
    #[arg(long, env = "SEARCHNOS_DB_PATH", default_value = "data")]
    pub db_path: String,
    /// Number of worker threads used by automatic compaction
    #[arg(long, env = "SEARCHNOS_COMPACT_WORKERS")]
    pub compact_workers: Option<NonZeroUsize>,
}

impl CommonArgs {
    pub fn open_db(&self) -> anyhow::Result<searchnos_db::SearchnosDB> {
        open_db_with_compact_workers(&self.db_path, self.compact_workers)
    }
}

#[derive(Subcommand, Debug)]
pub enum Command {
    /// Display basic database statistics
    Stat,
    /// Compact the current hot event file into per-day partitions
    Compact,
    /// Rebuild partition search and visibility sidecars
    Reindex {
        /// Rebuild sidecars even when existing sidecar files are present
        #[arg(long)]
        force: bool,
    },
    /// Export all events as newline-delimited JSON sorted by newest first
    Export,
    /// Dump stored ndb notes as length-prefixed binary records
    Dump {
        /// Path to the output dump file
        output_path: PathBuf,
    },
    /// Load stored ndb notes from length-prefixed binary dumps
    Load {
        /// Paths to the input dump files
        #[arg(value_name = "INPUT_PATH", required = true, num_args = 1..)]
        input_paths: Vec<PathBuf>,
    },
    Serve(Box<ServeArgs>),
    Import(ImportArgs),
}

#[derive(ClapArgs, Debug)]
pub struct ServeArgs {
    /// Port to listen on
    #[arg(long, env, default_value_t = 3000)]
    pub port: u16,

    /// Accept EVENT submissions from clients for testing
    #[arg(long, env = "SEARCHNOS_ALLOW_CLIENT_EVENTS")]
    pub allow_client_events: bool,

    /// Local nostr-social-graph binary snapshot for a two-hop author filter
    #[arg(long, env = "SEARCHNOS_SOCIAL_GRAPH", requires = "graph_root")]
    pub social_graph: Option<PathBuf>,

    /// Root of the social graph (hex or npub)
    #[arg(long, env = "SEARCHNOS_GRAPH_ROOT", requires = "social_graph")]
    pub graph_root: Option<PublicKeyArg>,

    /// Comma-separated list of relays to fetch events from
    #[arg(
        long = "src-relays",
        env = "SRC_RELAYS",
        value_delimiter = ',',
        num_args = 0..
    )]
    pub src_relays: Vec<String>,

    /// Comma-separated list of event kind numbers to fetch
    #[arg(
        long = "fetch-kinds",
        env = "FETCH_KINDS",
        value_delimiter = ',',
        num_args = 0..
    )]
    pub fetch_kinds: Vec<String>,

    /// Comma-separated list of relays to reconcile with negentropy on SIGUSR2
    #[arg(
        long = "negentropy-relays",
        env = "NEGENTROPY_RELAYS",
        value_delimiter = ',',
        num_args = 0..
    )]
    pub negentropy_relays: Vec<String>,

    /// Number of recent UTC days to reconcile with negentropy
    #[arg(long = "negentropy-days", env = "NEGENTROPY_DAYS", default_value_t = 2)]
    pub negentropy_days: u64,

    /// Interval in seconds between periodic negentropy reconciles (disabled when unset).
    /// The first run happens one interval after startup.
    #[arg(
        long = "negentropy-interval-seconds",
        env = "NEGENTROPY_INTERVAL_SECONDS"
    )]
    pub negentropy_interval_seconds: Option<NonZeroU64>,

    /// Maximum number of subscriptions per client
    #[arg(long, env, default_value_t = 20)]
    pub max_subscriptions: usize,

    /// Maximum number of filters per subscription
    #[arg(long, env, default_value_t = 8)]
    pub max_filters: usize,

    /// Maximum number of recent UTC day partitions searched
    #[arg(long = "search-days", env = "SEARCH_DAYS")]
    pub search_days: Option<NonZeroU64>,

    /// Number of concurrent initial search worker threads across all clients
    #[arg(long, env, default_value_t = NonZeroUsize::new(8).unwrap())]
    pub max_search_threads: NonZeroUsize,

    /// Ping interval in seconds
    #[arg(long, env, default_value_t = 55)]
    pub ping_interval: u64,

    /// Maximum allowed age in seconds for the newest stored event
    #[arg(
        long = "health-max-event-age-seconds",
        env = "HEALTH_MAX_EVENT_AGE_SECONDS",
        default_value_t = 300
    )]
    pub health_max_event_age_seconds: u64,

    /// Use Forwarded header when logging client addresses
    #[arg(long = "respect-forwarded", env = "SEARCHNOS_RESPECT_FORWARDED")]
    pub respect_forwarded_headers: bool,

    /// Relay name returned in NIP-11 metadata
    #[arg(long = "relay-name", env = "RELAY_NAME", default_value = "searchnos")]
    pub relay_name: String,

    /// Relay description returned in NIP-11 metadata
    #[arg(
        long = "relay-description",
        env = "RELAY_DESCRIPTION",
        default_value = "searchnos relay"
    )]
    pub relay_description: String,

    /// Public key of the relay administrator
    #[arg(long, env)]
    pub relay_pubkey: Option<PublicKeyArg>,

    /// Relay's own public key
    #[arg(long, env)]
    pub relay_self: Option<PublicKeyArg>,

    /// Administrator contact URI, for example mailto:admin@example.org
    #[arg(long, env, value_parser = parse_uri)]
    pub relay_contact: Option<String>,

    /// URL of the relay icon
    #[arg(long, env, value_parser = parse_uri)]
    pub relay_icon: Option<String>,

    /// URL of the relay banner
    #[arg(long, env, value_parser = parse_uri)]
    pub relay_banner: Option<String>,

    /// URL of the relay terms of service
    #[arg(long, env, value_parser = parse_uri)]
    pub relay_terms_of_service: Option<String>,
}

impl ServeArgs {
    pub fn relay_information(&self, version: &str) -> RelayInformation {
        RelayInformation {
            name: Some(self.relay_name.clone()),
            description: Some(self.relay_description.clone()),
            pubkey: self.relay_pubkey.map(PublicKeyArg::into_bytes),
            self_pubkey: self.relay_self.map(PublicKeyArg::into_bytes),
            contact: self.relay_contact.clone(),
            icon: self.relay_icon.clone(),
            banner: self.relay_banner.clone(),
            terms_of_service: self.relay_terms_of_service.clone(),
            supported_nips: [1, 9, 11, 22, 28, 40, 50].into(),
            software: Some(env!("CARGO_PKG_REPOSITORY").to_owned()),
            version: Some(version.to_owned()),
            limitation: Limitation {
                max_subscriptions: Some(self.max_subscriptions as u64),
                default_limit: Some(DEFAULT_SEARCH_LIMIT),
                max_limit: Some(MAX_SEARCH_LIMIT),
                ..Limitation::default()
            },
            ..RelayInformation::default()
        }
    }
}

#[derive(ClapArgs, Debug)]
pub struct ImportArgs {
    /// Path to JSONL file containing events
    #[arg(value_name = "JSONL_PATH")]
    pub import_path: String,

    /// Comma-separated list of event kind numbers to import
    #[arg(
        long = "fetch-kinds",
        env = "FETCH_KINDS",
        value_delimiter = ',',
        num_args = 0..
    )]
    pub fetch_kinds: Vec<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serve_defaults_max_search_threads() {
        let cli = Cli::try_parse_from(["searchnos", "serve"]).unwrap();
        let Command::Serve(args) = cli.command else {
            panic!("expected serve command");
        };

        assert_eq!(args.max_search_threads.get(), 8);
    }

    #[test]
    fn serve_rejects_zero_max_search_threads() {
        let result = Cli::try_parse_from(["searchnos", "serve", "--max-search-threads", "0"]);

        assert!(result.is_err());
    }

    #[test]
    fn relay_information_uses_configured_metadata() {
        use nostr_sdk::prelude::{Keys, ToBech32};

        let admin = Keys::generate().public_key();
        let relay = Keys::generate().public_key();
        let cli = Cli::try_parse_from([
            "searchnos",
            "serve",
            "--relay-name",
            "Search Relay",
            "--relay-description",
            "Search public notes",
            "--relay-pubkey",
            &admin.to_bech32().unwrap(),
            "--relay-self",
            &relay.to_hex(),
            "--relay-contact",
            "mailto:admin@example.org",
            "--relay-icon",
            "https://example.org/icon.png",
            "--relay-banner",
            "https://example.org/banner.png",
            "--relay-terms-of-service",
            "https://example.org/terms",
            "--max-subscriptions",
            "7",
        ])
        .unwrap();
        let Command::Serve(args) = cli.command else {
            panic!("expected serve command");
        };
        let info: serde_json::Value =
            serde_json::from_str(&args.relay_information("test").to_json()).unwrap();
        assert_eq!(info["name"], "Search Relay");
        assert_eq!(info["description"], "Search public notes");
        assert_eq!(info["pubkey"], admin.to_hex());
        assert_eq!(info["self"], relay.to_hex());
        assert_eq!(info["contact"], "mailto:admin@example.org");
        assert_eq!(info["icon"], "https://example.org/icon.png");
        assert_eq!(info["banner"], "https://example.org/banner.png");
        assert_eq!(info["terms_of_service"], "https://example.org/terms");
        assert_eq!(info["limitation"]["max_subscriptions"], 7);
    }
}
