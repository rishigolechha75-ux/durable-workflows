"""A stand-in for an external system (payments, inventory, shipping).

It lives in its own SQLite file, separate from the engine's database, exactly
like a real third-party API would. Every call is logged to `calls` (raw
executions, which are at-least-once), and the business effect is written to
`effects`. With `dedupe=True` the effect is keyed by the activity's
idempotency key, so a retried call is a no-op: effectively-once.
"""
from __future__ import annotations

import os
import sqlite3
import threading
from typing import Optional

SCHEMA = """
CREATE TABLE IF NOT EXISTS calls (id INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT, wf_id TEXT, key TEXT);
CREATE TABLE IF NOT EXISTS effects (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    key TEXT UNIQUE,             -- NULL when deduplication is off
    kind TEXT NOT NULL,
    wf_id TEXT NOT NULL,
    amount INTEGER NOT NULL
);
"""


class Ledger:
    def __init__(self, path: str, dedupe: bool = True):
        self.path = path
        self.dedupe = dedupe
        self._local = threading.local()
        self.conn.executescript(SCHEMA)

    @property
    def conn(self) -> sqlite3.Connection:
        """One connection per thread (sqlite3 connections are not thread-safe)."""
        c = getattr(self._local, "conn", None)
        if c is None:
            c = sqlite3.connect(self.path, timeout=30.0, isolation_level=None)
            c.execute("PRAGMA journal_mode=WAL")
            c.execute("PRAGMA busy_timeout=30000")
            self._local.conn = c
        return c

    def apply(self, kind: str, wf_id: str, amount: int, key: Optional[str]) -> int:
        """Record one call and (maybe) one effect atomically. Returns effect count for key."""
        c = self.conn
        c.execute("BEGIN IMMEDIATE")
        try:
            c.execute("INSERT INTO calls(kind, wf_id, key) VALUES (?,?,?)", (kind, wf_id, key))
            if self.dedupe:
                c.execute("INSERT OR IGNORE INTO effects(key, kind, wf_id, amount) VALUES (?,?,?,?)",
                          (key, kind, wf_id, amount))
            else:
                c.execute("INSERT INTO effects(key, kind, wf_id, amount) VALUES (NULL,?,?,?)",
                          (kind, wf_id, amount))
            c.execute("COMMIT")
        except BaseException:
            c.execute("ROLLBACK")
            raise
        return 1

    def effects(self, wf_id: Optional[str] = None) -> list:
        q, a = "SELECT kind, wf_id, amount FROM effects", ()
        if wf_id:
            q, a = q + " WHERE wf_id=?", (wf_id,)
        return [tuple(r) for r in self.conn.execute(q + " ORDER BY id", a)]

    def call_count(self) -> int:
        return self.conn.execute("SELECT COUNT(*) FROM calls").fetchone()[0]

    def balance(self, wf_id: str) -> int:
        row = self.conn.execute("SELECT COALESCE(SUM(amount),0) FROM effects WHERE wf_id=?", (wf_id,)).fetchone()
        return row[0]


_ledger: Optional[Ledger] = None


def get_ledger() -> Ledger:
    """Process-wide ledger, configured via DWF_LEDGER / DWF_LEDGER_DEDUPE env vars."""
    global _ledger
    if _ledger is None:
        path = os.environ.get("DWF_LEDGER", "ledger.db")
        dedupe = os.environ.get("DWF_LEDGER_DEDUPE", "1") == "1"
        _ledger = Ledger(path, dedupe=dedupe)
    return _ledger


def set_ledger(ledger: Optional[Ledger]) -> None:
    global _ledger
    _ledger = ledger
