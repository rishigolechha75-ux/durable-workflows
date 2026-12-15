"""SQLite-backed event store, task queues and timers.

Everything durable lives here. Three rules keep it correct under crashes and
concurrent workers:

1. **Atomic state transitions.** Every change (append events + create tasks +
   flip flags) happens in one `BEGIN IMMEDIATE` transaction. A crash mid-way
   rolls the whole thing back; SQLite's WAL journal makes commits durable.
2. **Optimistic concurrency on history.** Events have primary key
   (workflow_id, seq). A decision is computed from history up to seq N and
   commits only if the history is still at N; otherwise it is retried.
3. **Fencing tokens on leases.** Decisions and activity attempts are claimed
   with a lease and a monotonically increasing token (decision_token /
   attempt). A worker whose lease expired (e.g. it was paused or presumed dead)
   cannot commit, because its token is no longer current.
"""
from __future__ import annotations

import json
import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, Iterator, List, Optional, Tuple

from .commands import ConflictError, RetryPolicy

SCHEMA = """
CREATE TABLE IF NOT EXISTS workflows (
    id TEXT PRIMARY KEY,
    type TEXT NOT NULL,
    status TEXT NOT NULL,              -- running | completed | failed
    result TEXT,
    error TEXT,
    needs_decision INTEGER NOT NULL DEFAULT 0,
    decision_lease_until REAL,
    decision_token INTEGER NOT NULL DEFAULT 0,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS wf_ready ON workflows(needs_decision, status);
CREATE TABLE IF NOT EXISTS events (
    wf_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    kind TEXT NOT NULL,
    data TEXT NOT NULL,
    ts REAL NOT NULL,
    PRIMARY KEY (wf_id, seq)
);
CREATE TABLE IF NOT EXISTS activity_tasks (
    wf_id TEXT NOT NULL,
    cmd INTEGER NOT NULL,
    name TEXT NOT NULL,
    args TEXT NOT NULL,
    retry TEXT NOT NULL,
    timeout REAL NOT NULL,
    status TEXT NOT NULL,              -- pending | running | done
    attempt INTEGER NOT NULL DEFAULT 0,
    visible_at REAL NOT NULL,
    lease_until REAL,
    owner TEXT,
    last_error TEXT,
    PRIMARY KEY (wf_id, cmd)
);
CREATE INDEX IF NOT EXISTS act_ready ON activity_tasks(status, visible_at);
CREATE TABLE IF NOT EXISTS timers (
    wf_id TEXT NOT NULL,
    cmd INTEGER NOT NULL,
    fire_at REAL NOT NULL,
    fired INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (wf_id, cmd)
);
CREATE INDEX IF NOT EXISTS timer_due ON timers(fired, fire_at);
"""


@dataclass
class DecisionClaim:
    wf_id: str
    wf_type: str
    token: int


@dataclass
class ActivityClaim:
    wf_id: str
    cmd: int
    name: str
    args: list
    retry: RetryPolicy
    timeout: float
    attempt: int


class Store:
    """Thin data-access layer. One instance per thread/process (one connection)."""

    def __init__(self, path: str, synchronous: str = "FULL"):
        self.path = path
        self.final_timeouts = 0  # activities failed here because their last attempt's lease expired
        self.conn = sqlite3.connect(path, timeout=30.0, isolation_level=None, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute(f"PRAGMA synchronous={synchronous}")
        self.conn.execute("PRAGMA busy_timeout=30000")
        self.conn.executescript(SCHEMA)

    def close(self) -> None:
        self.conn.close()

    @contextmanager
    def tx(self) -> Iterator[sqlite3.Connection]:
        """Write transaction. Rolls back on *any* exception, including SimulatedCrash."""
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            yield self.conn
        except BaseException:
            self.conn.execute("ROLLBACK")
            raise
        else:
            self.conn.execute("COMMIT")

    # ----------------------------------------------------------------- helpers
    def _last_seq(self, c: sqlite3.Connection, wf_id: str) -> int:
        row = c.execute("SELECT MAX(seq) FROM events WHERE wf_id=?", (wf_id,)).fetchone()
        return row[0] or 0

    def _append(self, c: sqlite3.Connection, wf_id: str, seq: int, kind: str, data: dict, now: float) -> None:
        c.execute(
            "INSERT INTO events(wf_id, seq, kind, data, ts) VALUES (?,?,?,?,?)",
            (wf_id, seq, kind, json.dumps(data), now),
        )

    def _wake(self, c: sqlite3.Connection, wf_id: str, now: float) -> None:
        c.execute(
            "UPDATE workflows SET needs_decision=1, updated_at=? WHERE id=? AND status='running'",
            (now, wf_id),
        )

    # --------------------------------------------------------------- workflows
    def start_workflow(self, wf_id: str, wf_type: str, input: Any, now: float) -> bool:
        """Create a workflow. Idempotent: returns False if the id already exists."""
        with self.tx() as c:
            cur = c.execute(
                "INSERT OR IGNORE INTO workflows(id, type, status, needs_decision, created_at, updated_at)"
                " VALUES (?, ?, 'running', 1, ?, ?)",
                (wf_id, wf_type, now, now),
            )
            if cur.rowcount == 0:
                return False
            self._append(c, wf_id, 1, "WorkflowStarted", {"type": wf_type, "input": input}, now)
            return True

    def get_workflow(self, wf_id: str) -> Optional[dict]:
        row = self.conn.execute("SELECT * FROM workflows WHERE id=?", (wf_id,)).fetchone()
        if row is None:
            return None
        d = dict(row)
        d["result"] = json.loads(d["result"]) if d["result"] is not None else None
        d["error"] = json.loads(d["error"]) if d["error"] is not None else None
        return d

    def load_events(self, wf_id: str, after_seq: int = 0) -> List[dict]:
        rows = self.conn.execute(
            "SELECT seq, kind, data, ts FROM events WHERE wf_id=? AND seq>? ORDER BY seq",
            (wf_id, after_seq),
        ).fetchall()
        return [{"seq": r["seq"], "kind": r["kind"], "data": json.loads(r["data"]), "ts": r["ts"]} for r in rows]

    def count_by_status(self) -> dict:
        rows = self.conn.execute("SELECT status, COUNT(*) FROM workflows GROUP BY status").fetchall()
        return {r[0]: r[1] for r in rows}

    def signal(self, wf_id: str, name: str, payload: Any, now: float) -> None:
        with self.tx() as c:
            row = c.execute("SELECT status FROM workflows WHERE id=?", (wf_id,)).fetchone()
            if row is None:
                raise KeyError(wf_id)
            if row[0] != "running":
                raise ValueError(f"workflow {wf_id} is {row[0]}")
            self._append(c, wf_id, self._last_seq(c, wf_id) + 1, "SignalReceived",
                         {"name": name, "payload": payload}, now)
            self._wake(c, wf_id, now)

    # --------------------------------------------------------------- decisions
    def claim_decision(self, now: float, lease: float) -> Optional[DecisionClaim]:
        with self.tx() as c:
            row = c.execute(
                "SELECT id, type, decision_token FROM workflows WHERE needs_decision=1 AND status='running'"
                " AND (decision_lease_until IS NULL OR decision_lease_until < ?)"
                " ORDER BY updated_at LIMIT 1",
                (now,),
            ).fetchone()
            if row is None:
                return None
            token = row["decision_token"] + 1
            c.execute(
                "UPDATE workflows SET decision_lease_until=?, decision_token=? WHERE id=?",
                (now + lease, token, row["id"]),
            )
            return DecisionClaim(row["id"], row["type"], token)

    def release_decision(self, wf_id: str, token: int, retry_at: Optional[float] = None,
                         error: Optional[dict] = None) -> None:
        """Give a claimed decision back (after a conflict or a code error)."""
        with self.tx() as c:
            c.execute(
                "UPDATE workflows SET decision_lease_until=?, error=COALESCE(?, error)"
                " WHERE id=? AND decision_token=?",
                (retry_at, json.dumps(error) if error else None, wf_id, token),
            )

    def commit_decision(self, claim: DecisionClaim, expected_seq: int,
                        new_events: List[Tuple[str, dict]], now: float) -> int:
        """Append a decision's events and derived tasks atomically.

        Raises ConflictError if the lease was lost or history moved past
        `expected_seq`. Returns the new last sequence number.
        """
        with self.tx() as c:
            row = c.execute("SELECT decision_token, status FROM workflows WHERE id=?", (claim.wf_id,)).fetchone()
            if row is None or row["decision_token"] != claim.token or row["status"] != "running":
                raise ConflictError("decision lease lost")
            if self._last_seq(c, claim.wf_id) != expected_seq:
                raise ConflictError("history changed while deciding")
            seq = expected_seq
            status, result, error = "running", None, None
            for kind, data in new_events:
                seq += 1
                self._append(c, claim.wf_id, seq, kind, data, now)
                if kind == "ActivityScheduled":
                    c.execute(
                        "INSERT INTO activity_tasks(wf_id, cmd, name, args, retry, timeout, status, visible_at)"
                        " VALUES (?,?,?,?,?,?, 'pending', ?)",
                        (claim.wf_id, data["cmd"], data["name"], json.dumps(data["args"]),
                         json.dumps(data["retry"]), data["timeout"], now),
                    )
                elif kind == "TimerStarted":
                    c.execute("INSERT INTO timers(wf_id, cmd, fire_at) VALUES (?,?,?)",
                              (claim.wf_id, data["cmd"], data["fire_at"]))
                elif kind == "WorkflowCompleted":
                    status, result = "completed", json.dumps(data["result"])
                elif kind == "WorkflowFailed":
                    status, error = "failed", json.dumps(data["error"])
            c.execute(
                "UPDATE workflows SET needs_decision=0, decision_lease_until=NULL, status=?,"
                " result=?, error=?, updated_at=? WHERE id=?",
                (status, result, error, now, claim.wf_id),
            )
            if status != "running":
                # cancel anything still outstanding for a finished workflow
                c.execute("UPDATE activity_tasks SET status='done' WHERE wf_id=? AND status!='done'", (claim.wf_id,))
                c.execute("UPDATE timers SET fired=1 WHERE wf_id=?", (claim.wf_id,))
            return seq

    # -------------------------------------------------------------- activities
    def claim_activity(self, owner: str, now: float) -> Optional[ActivityClaim]:
        """Lease one runnable activity attempt (new, retry-due, or lease-expired)."""
        while True:
            with self.tx() as c:
                row = c.execute(
                    "SELECT * FROM activity_tasks WHERE (status='pending' AND visible_at<=?)"
                    " OR (status='running' AND lease_until<?) ORDER BY visible_at LIMIT 1",
                    (now, now),
                ).fetchone()
                if row is None:
                    return None
                retry = RetryPolicy.from_dict(json.loads(row["retry"]))
                if row["status"] == "running" and row["attempt"] >= retry.max_attempts:
                    # the last allowed attempt timed out (worker died or hung)
                    self._fail_final(c, row["wf_id"], row["cmd"], row["name"],
                                     {"type": "Timeout", "message": "activity lease expired"},
                                     row["attempt"], now)
                    self.final_timeouts += 1
                    continue
                attempt = row["attempt"] + 1
                c.execute(
                    "UPDATE activity_tasks SET status='running', attempt=?, lease_until=?, owner=?"
                    " WHERE wf_id=? AND cmd=?",
                    (attempt, now + row["timeout"], owner, row["wf_id"], row["cmd"]),
                )
                return ActivityClaim(row["wf_id"], row["cmd"], row["name"], json.loads(row["args"]),
                                     retry, row["timeout"], attempt)

    def _current_attempt(self, c, claim: ActivityClaim) -> bool:
        row = c.execute("SELECT status, attempt FROM activity_tasks WHERE wf_id=? AND cmd=?",
                        (claim.wf_id, claim.cmd)).fetchone()
        return row is not None and row["status"] == "running" and row["attempt"] == claim.attempt

    def complete_activity(self, claim: ActivityClaim, result: Any, now: float) -> bool:
        """Record a result. Returns False (and records nothing) for a stale attempt."""
        with self.tx() as c:
            if not self._current_attempt(c, claim):
                return False
            c.execute("UPDATE activity_tasks SET status='done', lease_until=NULL WHERE wf_id=? AND cmd=?",
                      (claim.wf_id, claim.cmd))
            self._append(c, claim.wf_id, self._last_seq(c, claim.wf_id) + 1, "ActivityCompleted",
                         {"cmd": claim.cmd, "result": result, "attempt": claim.attempt}, now)
            self._wake(c, claim.wf_id, now)
            return True

    def fail_activity(self, claim: ActivityClaim, error: dict, retryable: bool, now: float) -> bool:
        """Record a failed attempt: schedule a retry with backoff, or fail for good."""
        with self.tx() as c:
            if not self._current_attempt(c, claim):
                return False
            if retryable and claim.attempt < claim.retry.max_attempts:
                c.execute(
                    "UPDATE activity_tasks SET status='pending', lease_until=NULL, visible_at=?, last_error=?"
                    " WHERE wf_id=? AND cmd=?",
                    (now + claim.retry.delay(claim.attempt), json.dumps(error), claim.wf_id, claim.cmd),
                )
            else:
                self._fail_final(c, claim.wf_id, claim.cmd, claim.name, error, claim.attempt, now)
            return True

    def _fail_final(self, c, wf_id: str, cmd: int, name: str, error: dict, attempts: int, now: float) -> None:
        c.execute("UPDATE activity_tasks SET status='done', lease_until=NULL, last_error=? WHERE wf_id=? AND cmd=?",
                  (json.dumps(error), wf_id, cmd))
        self._append(c, wf_id, self._last_seq(c, wf_id) + 1, "ActivityFailed",
                     {"cmd": cmd, "name": name, "error": error, "attempts": attempts}, now)
        self._wake(c, wf_id, now)

    # ------------------------------------------------------------------ timers
    def fire_due_timers(self, now: float, limit: int = 100, before_commit=None) -> int:
        """Fire due timers. `before_commit` runs inside the transaction (crash hook)."""
        with self.tx() as c:
            rows = c.execute("SELECT wf_id, cmd FROM timers WHERE fired=0 AND fire_at<=? LIMIT ?",
                             (now, limit)).fetchall()
            if rows and before_commit is not None:
                before_commit()
            for r in rows:
                c.execute("UPDATE timers SET fired=1 WHERE wf_id=? AND cmd=?", (r["wf_id"], r["cmd"]))
                self._append(c, r["wf_id"], self._last_seq(c, r["wf_id"]) + 1, "TimerFired",
                             {"cmd": r["cmd"]}, now)
                self._wake(c, r["wf_id"], now)
            return len(rows)

    def next_wakeup(self) -> Optional[float]:
        """Earliest time at which a timer or delayed retry becomes due."""
        a = self.conn.execute("SELECT MIN(fire_at) FROM timers WHERE fired=0").fetchone()[0]
        b = self.conn.execute("SELECT MIN(visible_at) FROM activity_tasks WHERE status='pending'").fetchone()[0]
        c = self.conn.execute("SELECT MIN(lease_until) FROM activity_tasks WHERE status='running'").fetchone()[0]
        d = self.conn.execute("SELECT MIN(decision_lease_until) FROM workflows WHERE needs_decision=1"
                              " AND status='running'").fetchone()[0]
        vals = [v for v in (a, b, c, d) if v is not None]
        return min(vals) if vals else None
