#!/usr/bin/env python3
"""RSS ingestion for Termux, standard library only.

SQLite (WAL) storage, ETag / If-Modified-Since conditional requests,
exponential backoff and CLI query/stats.

Usage:
    rss_automator.py --add https://example.com/feed.xml
    rss_automator.py --poll
    rss_automator.py --query
    rss_automator.py --stats
    rss_automator.py --mark-read 3 7
"""

from __future__ import annotations

import argparse
import json
import sqlite3
import sys
import time
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

DB_DEFAULT = Path.home() / "rss-automator" / "feeds.db"
BACKOFF_BASE_SECONDS = 300
BACKOFF_CAP_SECONDS = 6 * 3600
POLL_INTERVAL_SECONDS = 3600
USER_AGENT = "rss-automator/1.0 (Termux; zero-dependency)"

SCHEMA = """
CREATE TABLE IF NOT EXISTS feeds (
    id INTEGER PRIMARY KEY,
    url TEXT NOT NULL UNIQUE,
    etag TEXT,
    last_modified TEXT,
    failures INTEGER NOT NULL DEFAULT 0,
    next_attempt_at REAL NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS entries (
    id INTEGER PRIMARY KEY,
    feed_id INTEGER NOT NULL REFERENCES feeds(id) ON DELETE CASCADE,
    guid TEXT NOT NULL,
    title TEXT NOT NULL,
    link TEXT NOT NULL,
    published TEXT,
    fetched_at REAL NOT NULL,
    is_read INTEGER NOT NULL DEFAULT 0,
    UNIQUE(feed_id, guid)
);
CREATE INDEX IF NOT EXISTS entries_unread ON entries(is_read, fetched_at);
"""


@dataclass(frozen=True)
class Entry:
    guid: str
    title: str
    link: str
    published: str


@dataclass(frozen=True)
class FeedResponse:
    status: int  # 200 or 304
    body: bytes = b""
    etag: str | None = None
    last_modified: str | None = None


@dataclass
class PollStats:
    feeds: int = 0
    not_modified: int = 0
    new_entries: int = 0
    failures: int = 0


# ---------------------------------------------------------------------------
# Storage
# ---------------------------------------------------------------------------


def connect(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(db_path)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA journal_mode=WAL")
    connection.execute("PRAGMA foreign_keys=ON")
    connection.executescript(SCHEMA)
    connection.commit()
    return connection


def add_feed(connection: sqlite3.Connection, url: str) -> tuple[int, bool]:
    cleaned = url.strip()
    if not cleaned.startswith(("http://", "https://")):
        raise ValueError(f"feed URL must be http(s): {url!r}")
    cursor = connection.execute(
        "INSERT OR IGNORE INTO feeds (url) VALUES (?)", (cleaned,)
    )
    connection.commit()
    row = connection.execute("SELECT id FROM feeds WHERE url = ?", (cleaned,)).fetchone()
    return int(row["id"]), cursor.rowcount == 1


def query_unread(connection: sqlite3.Connection, limit: int = 50) -> list[sqlite3.Row]:
    return list(
        connection.execute(
            "SELECT id, title, link, published FROM entries "
            "WHERE is_read = 0 ORDER BY fetched_at DESC, id DESC LIMIT ?",
            (limit,),
        )
    )


def mark_read(connection: sqlite3.Connection, entry_ids: list[int]) -> int:
    if not entry_ids:
        return 0
    placeholders = ",".join("?" for _ in entry_ids)
    cursor = connection.execute(
        f"UPDATE entries SET is_read = 1 WHERE id IN ({placeholders})",
        entry_ids,
    )
    connection.commit()
    return cursor.rowcount


def database_stats(connection: sqlite3.Connection) -> dict[str, object]:
    database_list = connection.execute("PRAGMA database_list").fetchone()
    return {
        "database": database_list["file"] if database_list else "",
        "journal_mode": connection.execute("PRAGMA journal_mode").fetchone()[0],
        "feeds": connection.execute("SELECT COUNT(*) FROM feeds").fetchone()[0],
        "entries": connection.execute("SELECT COUNT(*) FROM entries").fetchone()[0],
        "unread": connection.execute(
            "SELECT COUNT(*) FROM entries WHERE is_read = 0"
        ).fetchone()[0],
        "failing_feeds": connection.execute(
            "SELECT COUNT(*) FROM feeds WHERE failures > 0"
        ).fetchone()[0],
    }


# ---------------------------------------------------------------------------
# Parsing and fetching
# ---------------------------------------------------------------------------


def _text(element: ET.Element, *names: str) -> str:
    for name in names:
        child = element.find(name)
        if child is not None and child.text:
            return child.text.strip()
    return ""


def parse_feed(xml_bytes: bytes) -> list[Entry]:
    root = ET.fromstring(xml_bytes)
    for element in root.iter():
        element.tag = element.tag.rsplit("}", 1)[-1]

    entries: list[Entry] = []
    if root.tag == "rss" or root.find("channel") is not None:
        for item in root.findall(".//item"):
            guid = _text(item, "guid") or _text(item, "link") or _text(item, "title")
            entries.append(
                Entry(
                    guid=guid,
                    title=_text(item, "title"),
                    link=_text(item, "link"),
                    published=_text(item, "pubDate"),
                )
            )
    else:
        for item in root.findall(".//entry"):
            guid = _text(item, "id") or _text(item, "title")
            link_element = item.find("link")
            link = (
                link_element.get("href", "")
                if link_element is not None
                else _text(item, "link")
            )
            entries.append(
                Entry(
                    guid=guid,
                    title=_text(item, "title"),
                    link=link,
                    published=_text(item, "updated", "published"),
                )
            )
    return [entry for entry in entries if entry.guid]


def fetch_feed(
    url: str,
    etag: str | None = None,
    last_modified: str | None = None,
    timeout: float = 15.0,
) -> FeedResponse:
    headers = {"User-Agent": USER_AGENT}
    if etag:
        headers["If-None-Match"] = etag
    if last_modified:
        headers["If-Modified-Since"] = last_modified
    request = urllib.request.Request(url, headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return FeedResponse(
                status=response.status,
                body=response.read(),
                etag=response.headers.get("ETag"),
                last_modified=response.headers.get("Last-Modified"),
            )
    except urllib.error.HTTPError as exc:
        if exc.code == 304:
            etag = exc.headers.get("ETag")
            last_modified = exc.headers.get("Last-Modified")
            exc.close()
            return FeedResponse(status=304, etag=etag, last_modified=last_modified)
        exc.close()
        raise


def backoff_seconds(
    failures: int,
    base: int = BACKOFF_BASE_SECONDS,
    cap: int = BACKOFF_CAP_SECONDS,
) -> int:
    if failures <= 0:
        return 0
    return min(cap, base * 2 ** min(failures - 1, 16))


# ---------------------------------------------------------------------------
# Polling
# ---------------------------------------------------------------------------


def poll_once(
    connection: sqlite3.Connection,
    now: float | None = None,
    fetch: Callable[..., FeedResponse] = fetch_feed,
    backoff: Callable[[int], int] = backoff_seconds,
    interval: int = POLL_INTERVAL_SECONDS,
) -> PollStats:
    current = time.time() if now is None else now
    stats = PollStats()
    due = connection.execute(
        "SELECT * FROM feeds WHERE next_attempt_at <= ? ORDER BY id", (current,)
    ).fetchall()

    for feed in due:
        stats.feeds += 1
        try:
            response = fetch(feed["url"], feed["etag"], feed["last_modified"])
        except (urllib.error.URLError, OSError, ValueError) as exc:
            failures = int(feed["failures"]) + 1
            connection.execute(
                "UPDATE feeds SET failures = ?, next_attempt_at = ? WHERE id = ?",
                (failures, current + backoff(failures), feed["id"]),
            )
            print(f"warn: {feed['url']}: {exc}", file=sys.stderr)
            stats.failures += 1
            continue

        if response.status == 304:
            connection.execute(
                "UPDATE feeds SET failures = 0, next_attempt_at = ? WHERE id = ?",
                (current + interval, feed["id"]),
            )
            stats.not_modified += 1
            continue

        inserted = 0
        for entry in parse_feed(response.body):
            cursor = connection.execute(
                "INSERT OR IGNORE INTO entries "
                "(feed_id, guid, title, link, published, fetched_at) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (
                    feed["id"],
                    entry.guid,
                    entry.title,
                    entry.link,
                    entry.published,
                    current,
                ),
            )
            inserted += cursor.rowcount
        connection.execute(
            "UPDATE feeds SET etag = ?, last_modified = ?, failures = 0, "
            "next_attempt_at = ? WHERE id = ?",
            (response.etag, response.last_modified, current + interval, feed["id"]),
        )
        stats.new_entries += inserted

    connection.commit()
    return stats


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="rss_automator.py",
        description="RSS ingestion for Termux (SQLite WAL, conditional requests, backoff).",
    )
    parser.add_argument("--db", type=Path, default=DB_DEFAULT, help="SQLite database path")
    parser.add_argument("--add", metavar="URL", help="register a feed")
    parser.add_argument("--poll", action="store_true", help="poll all due feeds once")
    parser.add_argument("--query", action="store_true", help="list unread entries")
    parser.add_argument("--stats", action="store_true", help="show database statistics")
    parser.add_argument("--mark-read", nargs="+", type=int, metavar="ID", help="mark entries read")
    parser.add_argument("--limit", type=int, default=50, help="query limit (default 50)")
    parser.add_argument("--json", action="store_true", help="machine-readable output")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    actions = (
        args.add,
        args.poll,
        args.query,
        args.stats,
        args.mark_read,
    )
    if not any(actions):
        parser.print_help()
        return 2

    connection = connect(args.db)
    try:
        if args.add:
            feed_id, created = add_feed(connection, args.add)
            print(f"feed {feed_id}: {'added' if created else 'already present'}")

        if args.poll:
            stats = poll_once(connection)
            print(
                f"polled={stats.feeds} not_modified={stats.not_modified} "
                f"new_entries={stats.new_entries} failures={stats.failures}"
            )

        if args.mark_read:
            count = mark_read(connection, args.mark_read)
            print(f"marked {count} entrie(s) read")

        if args.query:
            rows = query_unread(connection, limit=args.limit)
            if args.json:
                print(json.dumps([dict(row) for row in rows], indent=2))
            else:
                for row in rows:
                    print(f"[{row['id']}] {row['title']} <{row['link']}>")

        if args.stats:
            stats = database_stats(connection)
            if args.json:
                print(json.dumps(stats, indent=2))
            else:
                for key, value in stats.items():
                    print(f"{key}: {value}")
        return 0
    finally:
        connection.close()


if __name__ == "__main__":
    raise SystemExit(main())
