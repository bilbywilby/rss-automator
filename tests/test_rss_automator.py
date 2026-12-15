import io
import json
import threading
import unittest
import urllib.error
from contextlib import redirect_stderr, redirect_stdout
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory

from rss_automator import (
    FeedResponse,
    add_feed,
    backoff_seconds,
    connect,
    database_stats,
    fetch_feed,
    main,
    mark_read,
    parse_feed,
    poll_once,
    query_unread,
)

RSS = b"""<?xml version="1.0"?>
<rss version="2.0"><channel><title>Test</title>
<item><title>First</title><link>https://example.com/1</link>
<guid>guid-1</guid><pubDate>Mon, 14 Dec 2026 00:00:00 GMT</pubDate></item>
<item><title>Second</title><link>https://example.com/2</link><guid>guid-2</guid></item>
</channel></rss>"""

ATOM = b"""<?xml version="1.0"?>
<feed xmlns="http://www.w3.org/2005/Atom"><title>Atom Test</title>
<entry><id>atom-1</id><title>Atom One</title>
<link href="https://example.com/a1"/><updated>2026-12-14T00:00:00Z</updated></entry>
</feed>"""


class FeedHandler(BaseHTTPRequestHandler):
    etag = '"v1"'
    body = RSS

    def do_GET(self):
        if self.headers.get("If-None-Match") == self.etag:
            self.send_response(304)
            self.end_headers()
            return
        self.send_response(200)
        self.send_header("Content-Type", "application/rss+xml")
        self.send_header("ETag", self.etag)
        self.send_header("Last-Modified", "Mon, 14 Dec 2026 12:00:00 GMT")
        self.end_headers()
        self.wfile.write(self.body)

    def log_message(self, *args):
        pass


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db_path = Path(self.tmp.name) / "feeds.db"
        self.conn = connect(self.db_path)
        self.addCleanup(self.conn.close)


class ParsingTests(unittest.TestCase):
    def test_parses_rss_items(self):
        entries = parse_feed(RSS)
        self.assertEqual([entry.guid for entry in entries], ["guid-1", "guid-2"])
        self.assertEqual(entries[0].title, "First")
        self.assertEqual(entries[0].link, "https://example.com/1")

    def test_parses_atom_entries(self):
        entries = parse_feed(ATOM)
        self.assertEqual(len(entries), 1)
        self.assertEqual(entries[0].guid, "atom-1")
        self.assertEqual(entries[0].link, "https://example.com/a1")
        self.assertEqual(entries[0].published, "2026-12-14T00:00:00Z")

    def test_backoff_grows_and_caps(self):
        self.assertEqual(backoff_seconds(0), 0)
        self.assertEqual(backoff_seconds(1), 300)
        self.assertEqual(backoff_seconds(2), 600)
        self.assertEqual(backoff_seconds(3), 1200)
        self.assertEqual(backoff_seconds(50), 6 * 3600)


class StorageTests(Base):
    def test_wal_mode_and_schema(self):
        mode = self.conn.execute("PRAGMA journal_mode").fetchone()[0]
        self.assertEqual(mode, "wal")
        tables = {
            row[0]
            for row in self.conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            )
        }
        self.assertTrue({"feeds", "entries"} <= tables)

    def test_add_feed_is_idempotent(self):
        first_id, created = add_feed(self.conn, "https://example.com/feed")
        self.assertTrue(created)
        second_id, created_again = add_feed(self.conn, "https://example.com/feed")
        self.assertFalse(created_again)
        self.assertEqual(first_id, second_id)

    def test_add_feed_rejects_non_http(self):
        with self.assertRaises(ValueError):
            add_feed(self.conn, "ftp://example.com/feed")

    def test_stats(self):
        add_feed(self.conn, "https://example.com/feed")
        stats = database_stats(self.conn)
        self.assertEqual(stats["feeds"], 1)
        self.assertEqual(stats["journal_mode"], "wal")


class ConditionalFetchTests(unittest.TestCase):
    def test_etag_produces_304(self):
        server = ThreadingHTTPServer(("127.0.0.1", 0), FeedHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            url = f"http://127.0.0.1:{server.server_port}/feed.xml"
            first = fetch_feed(url)
            self.assertEqual(first.status, 200)
            self.assertEqual(first.etag, '"v1"')
            self.assertEqual(first.last_modified, "Mon, 14 Dec 2026 12:00:00 GMT")
            second = fetch_feed(url, etag=first.etag)
            self.assertEqual(second.status, 304)
        finally:
            server.shutdown()
            server.server_close()


class PollTests(Base):
    def setUp(self):
        super().setUp()
        self.feed_id, _ = add_feed(self.conn, "https://example.com/feed")

    def feed_response(self, url, etag=None, last_modified=None):
        return FeedResponse(
            status=200,
            body=RSS,
            etag='"e1"',
            last_modified="Mon, 14 Dec 2026 12:00:00 GMT",
        )

    def failing(self, url, etag=None, last_modified=None):
        raise urllib.error.URLError("offline")

    def reset_due(self):
        self.conn.execute("UPDATE feeds SET next_attempt_at = 0")

    def test_poll_inserts_entries_once(self):
        stats = poll_once(self.conn, now=1000.0, fetch=self.feed_response)
        self.assertEqual(stats.feeds, 1)
        self.assertEqual(stats.new_entries, 2)
        self.reset_due()
        again = poll_once(self.conn, now=1000.0, fetch=self.feed_response)
        self.assertEqual(again.new_entries, 0)

    def test_poll_304_updates_schedule(self):
        self.reset_due()
        stats = poll_once(
            self.conn, now=2000.0, fetch=lambda *args, **kwargs: FeedResponse(status=304)
        )
        self.assertEqual(stats.not_modified, 1)
        row = self.conn.execute("SELECT next_attempt_at FROM feeds").fetchone()
        self.assertEqual(row["next_attempt_at"], 2000.0 + 3600)

    def test_failure_applies_exponential_backoff(self):
        self.reset_due()
        with redirect_stderr(io.StringIO()):
            stats = poll_once(self.conn, now=3000.0, fetch=self.failing)
        self.assertEqual(stats.failures, 1)
        row = self.conn.execute(
            "SELECT failures, next_attempt_at FROM feeds"
        ).fetchone()
        self.assertEqual(row["failures"], 1)
        self.assertEqual(row["next_attempt_at"], 3000.0 + 300)

        self.reset_due()
        with redirect_stderr(io.StringIO()):
            poll_once(self.conn, now=4000.0, fetch=self.failing)
        row = self.conn.execute(
            "SELECT failures, next_attempt_at FROM feeds"
        ).fetchone()
        self.assertEqual(row["failures"], 2)
        self.assertEqual(row["next_attempt_at"], 4000.0 + 600)

    def test_not_due_feed_is_skipped(self):
        self.conn.execute("UPDATE feeds SET next_attempt_at = 999999")
        stats = poll_once(self.conn, now=1000.0, fetch=self.feed_response)
        self.assertEqual(stats.feeds, 0)


class CliTests(Base):
    def run_cli(self, *args):
        stdout = io.StringIO()
        with redirect_stdout(stdout):
            code = main(["--db", str(self.db_path), *args])
        return code, stdout.getvalue()

    def test_add_query_mark_read_stats(self):
        code, output = self.run_cli("--add", "https://example.com/feed")
        self.assertEqual(code, 0)
        self.assertIn("added", output)

        self.conn.execute(
            "INSERT INTO entries (feed_id, guid, title, link, fetched_at) "
            "VALUES (1, 'g1', 'First entry', 'https://example.com/1', 1.0)"
        )
        self.conn.commit()

        code, output = self.run_cli("--query", "--json")
        self.assertEqual(code, 0)
        payload = json.loads(output)
        self.assertEqual(payload[0]["title"], "First entry")

        entry_id = payload[0]["id"]
        code, output = self.run_cli("--mark-read", str(entry_id))
        self.assertEqual(code, 0)
        self.assertIn("marked 1", output)
        self.assertEqual(query_unread(self.conn), [])

        code, output = self.run_cli("--stats", "--json")
        stats = json.loads(output)
        self.assertEqual(stats["feeds"], 1)
        self.assertEqual(stats["entries"], 1)
        self.assertEqual(stats["unread"], 0)

    def test_no_action_prints_help_and_returns_two(self):
        code, _ = self.run_cli()
        self.assertEqual(code, 2)

    def test_mark_read_with_no_matches_returns_zero(self):
        self.assertEqual(mark_read(self.conn, [999]), 0)


if __name__ == "__main__":
    unittest.main()
