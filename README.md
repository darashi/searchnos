# Searchnos: a NIP-50 Relay (Search Notes and Other Stuff)

This is a relay server that provides a Nostr full-text search capability backed by [searchnos-db](https://github.com/darashi/searchnos-db). Client `EVENT` submissions are rejected by default; populate the index with source relays or the import/load commands.

## Current Limitations

* The optional social graph filter limits authors. It does not inspect content.
* No indexing configurations. Full-text search with normalization.

## Usage

Run with Cargo:

    cargo run -- --db-path ./data serve

Run with Docker:

    cp .env.example .env
    # Set SRC_RELAYS in .env to start fetching events.
    docker build -f docker/Dockerfile -t searchnos .
    docker run --rm -p 3000:3000 --env-file .env \
        -v searchnos-db-data:/data --log-driver local searchnos

Docker keeps the database in the named volume `searchnos-db-data`. To reuse
an existing database, stop the previous relay and substitute its exact volume
name from `docker volume ls` in the `-v` argument. The name may include a
project prefix.

Import events from JSONL:

    cargo run -- --db-path ./data import path/to/events.jsonl

Dump stored ndb notes to a length-prefixed binary stream:

    cargo run -- --db-path ./data dump path/to/events.dump

Load stored ndb notes from one or more length-prefixed binary streams, then
compact the loaded events into per-day partitions:

    cargo run -- --db-path ./data load path/to/events-1.dump path/to/events-2.dump

Compact the current hot event file into per-day partitions:

    cargo run -- --db-path ./data compact

Rebuild partition search and visibility sidecars:

    cargo run -- --db-path ./data reindex
    cargo run -- --db-path ./data reindex --force

`searchnos-db` takes an exclusive lock on the storage directory while it is open.
Run commands such as `serve`, `import`, `load`, `dump`, `export`, `stat`,
`compact`, and `reindex` one at a time against the same `--db-path`. A second
process that opens the same storage directory exits with a lock error.

Search:

    wscat --connect ws://localhost:3000
    Connected (press CTRL+C to quit)
    > ["REQ", "SEARCH_TEST", {"search": "nostr"}]
    (...snip...)
    < ["EOSE","SEARCH_TEST"]
    >

Health check:

    curl --fail http://localhost:3000/healthz

This endpoint checks the age of the newest event stored in the database and
returns `503 Service Unavailable` when no events are stored or the newest event
is older than `HEALTH_MAX_EVENT_AGE_SECONDS` (default: `300`).

## Limit new events to a social graph

To index events from a chosen account and its network, supply a local
[nostr-social-graph](https://github.com/mmalmi/nostr-social-graph) binary
snapshot from a source you trust and a root public key (hex or npub).

```sh
cargo run -- --db-path ./data serve --social-graph ./socialGraph.bin --graph-root "$ROOT_PUBKEY"
```

The equivalent environment variables are `SEARCHNOS_SOCIAL_GRAPH` and
`SEARCHNOS_GRAPH_ROOT`. Set both or neither. Without them the relay accepts
the same authors as before.

At startup the relay keeps the root and accounts reachable within two hops
under the graph's mute and propagation rules. A missing or invalid file or a
root with no eligible follows stops startup. Restart to pick up a new snapshot.

The same set filters live source events, negentropy backfill and client writes
when enabled. Kind 5 deletions still pass through normal validation so authors
can remove older posts. Existing data and offline import and load commands are
unchanged. Backfill may fetch rejected events again on a later reconciliation.

## Connection timeouts

Incoming HTTP requests and WebSocket upgrades have a 10-second deadline,
including the response. Outbound relay connections have 30 seconds to
connect and complete the WebSocket upgrade. After the upgrade, a write
that takes longer than 30 seconds closes the connection. Idle subscriptions
can stay open while waiting for new events.

## Configuration

See `.env.example` for sample settings. Docker reads `.env` through
`--env-file`. When running with Cargo, export the variables in your shell.

`SRC_RELAYS` and `FETCH_KINDS` can be a comma-separated list.

- `SEARCHNOS_ALLOW_CLIENT_EVENTS` (optional): set to `true` or pass `serve --allow-client-events` to let any WebSocket client submit signed events for testing (default: `false`). Accepted events are stored in the search database.
- `SRC_RELAYS` (optional): comma-separated list of source relay URLs to fetch events from.
- `FETCH_KINDS` (optional): comma-separated list of numeric event kinds to fetch or reconcile with negentropy. When unset but `SRC_RELAYS` or `NEGENTROPY_RELAYS` is provided, a default set matching the NIP-50 indexer is used (`0,1,5,30023,40,41,42,43,44`).
- `NEGENTROPY_RELAYS` (optional): comma-separated list of relays used for negentropy reconcile. Send `SIGUSR2` to the process to reconcile recent days, or set `NEGENTROPY_INTERVAL_SECONDS` to reconcile them periodically. Negentropy uses the same kind set as `FETCH_KINDS`.
- `NEGENTROPY_DAYS` (optional): number of recent UTC days reconciled on `SIGUSR2` or periodic runs (default: `2`).
- `NEGENTROPY_INTERVAL_SECONDS` (optional): interval in seconds of periodic negentropy reconcile with `NEGENTROPY_RELAYS`. Disabled when unset. The first run happens one interval after startup, so frequent restarts do not trigger a reconcile each time. A run is skipped while another reconcile is in progress. For example, `7200` with the default `NEGENTROPY_DAYS` reconciles the last 2 days every 2 hours.
- `SEARCH_DAYS` (optional): maximum number of recent UTC day partitions searched. For example, `365` searches the current UTC day and the preceding 364 days. A client-provided `since` is preserved when it selects a shorter period.
- `MAX_SEARCH_THREADS` (optional): number of initial-search database workers shared across all clients (default: `8`). An idle worker starts a search immediately. When every worker is busy, waiting searches are grouped into balanced batches as workers become available; live subscriptions after `EOSE` do not occupy a worker.
- `SEARCHNOS_DB_PATH`: directory where searchnos-db keeps its storage files.
- `SEARCHNOS_COMPACT_WORKERS` (optional): number of worker threads used by automatic compaction. When unset, compaction uses the available CPU parallelism, capped by the number of output partitions.
- `HEALTH_MAX_EVENT_AGE_SECONDS` (optional): maximum allowed age in seconds for the newest stored event before `/healthz` returns `503 Service Unavailable` (default: `300`).
- `RUST_LOG` (optional): tracing filter (default: `info`). Per-message diagnostics, rejected subscriptions, and fetched-event logs use `debug`. Received message bodies are not logged.
- `SEARCHNOS_RESPECT_FORWARDED` (optional): when set (or `--respect-forwarded` is passed to the CLI), WebSocket connection logs prefer the client inferred from the `Forwarded` header. Enable this only when the values are provided by a trusted reverse proxy.

### NIP-11 relay information

Set the following environment variables or pass the corresponding options to
`searchnos serve`. Only configured optional fields appear in the response.

| NIP-11 field | Environment variable | CLI option | Value |
| --- | --- | --- | --- |
| `name` | `RELAY_NAME` | `--relay-name` | Relay name (default `searchnos`) |
| `description` | `RELAY_DESCRIPTION` | `--relay-description` | Relay description (default `searchnos relay`) |
| `pubkey` | `RELAY_PUBKEY` | `--relay-pubkey` | Administrator's public key (hex or npub) |
| `self` | `RELAY_SELF` | `--relay-self` | Relay's own public key (hex or npub) |
| `contact` | `RELAY_CONTACT` | `--relay-contact` | Administrator contact URI, such as `mailto:admin@example.org` |
| `icon` | `RELAY_ICON` | `--relay-icon` | Icon image URL |
| `banner` | `RELAY_BANNER` | `--relay-banner` | Banner image URL |
| `terms_of_service` | `RELAY_TERMS_OF_SERVICE` | `--relay-terms-of-service` | Terms of service URL |

The relay publishes keys in hex. It also reports its supported NIPs, software
URL, version, and the limits it enforces. Under `limitation`,
`max_subscriptions` comes from `MAX_SUBSCRIPTIONS` or `--max-subscriptions`
(default 20 per connection). Each search filter defaults to 100 results
(`default_limit`) and is capped at 1000 (`max_limit`).

Restart the relay after changing its settings. With Docker, stop the
container and repeat the `docker run` command to reload `.env`. To inspect the
published document, run

    curl -H 'Accept: application/nostr+json' http://localhost:3000/

## Logging

The default log level is `info`. Use `RUST_LOG=searchnos=debug,searchnos_db=debug` for per-message diagnostics during troubleshooting, then restore `info` for normal operation.

The Docker example uses the `local` logging driver with automatic rotation. For systemd deployments, also configure size-based rotation for any syslog files that receive service output, and run rotation frequently enough for the expected traffic. Journald retention limits do not limit a separate `/var/log/syslog` copy.

## Static build

Run `cargo build --release --target x86_64-unknown-linux-musl` to produce a fully static binary in `target/x86_64-unknown-linux-musl/release/`.
