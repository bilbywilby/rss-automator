# RSS Automator

RSS feed ingestion for Termux, standard library only (no `feedparser`, no
`requests`).

- SQLite storage in WAL mode (`~/rss-automator/feeds.db`)
- Conditional HTTP requests (`ETag` / `If-Modified-Since`)
- Exponential backoff on failures (5 min base, 6 h cap)
- CLI for adding feeds, polling, querying unread entries and stats
- Runs under `termux-services`

## Install

```bash
pkg install python termux-services
mkdir -p ~/rss-automator
cp rss_automator.py ~/rss-automator/
```

## Usage

```bash
python3 rss_automator.py --add https://example.com/feed.xml
python3 rss_automator.py --poll
python3 rss_automator.py --query
python3 rss_automator.py --stats
python3 rss_automator.py --query --json
python3 rss_automator.py --mark-read 1 2 3
```

Use `--db /path/to/feeds.db` to override the database location.

## Service

Copy `service/` to `~/rss-automator/service/`, then link it into the services
directory:

```bash
ln -sfn ~/rss-automator/service "$PREFIX/var/service/rss-automator"
sv-enable rss-automator
sv up rss-automator
sv status rss-automator
tail -f "$PREFIX/var/log/sv/rss-automator/current"
```

The run script polls every 15 minutes.

## Tests

```bash
PYTHONPATH=. python3 -m unittest discover -s tests -v
```

15 tests cover RSS/Atom parsing, WAL schema, feed registration, conditional
fetching against a local HTTP server, 304 handling, exponential backoff,
idempotent entry insertion, and the CLI.

## Limits

- Feed discovery is not implemented: give the exact feed URL.
- Entry deduplication is per feed by `guid` (or link/title fallback).
- No authentication for HTTP feeds.
- Backoff is per feed and stored in the database, so restarts keep it.
