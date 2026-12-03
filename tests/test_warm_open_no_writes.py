"""Warm opens must not acquire the SQLite writer (est-40zxg.10).

Every fresh agent opens both the message store and the DAG. Before the v45
LCM warm-open work, three unconditional write attempts ran on every open:

1. ``run_versioned_migrations`` re-stamped ``schema_version`` with identical
   bytes (UPSERT into metadata).
2. ``_clear_integrity_failed`` DELETEd the FTS integrity-failure marker even
   when it was absent -- and could wipe a different marker a concurrent scan
   had just published.
3. ``_ensure_time_contract_columns`` ran ``UPDATE messages SET
   ingested_at = timestamp WHERE ingested_at IS NULL`` over the whole table.

Any of those makes a warm open queue behind a held writer (30s busy timeout)
and churn the WAL. The fixes: compare-before-stamp, read-before-delete with a
``value IS ?`` custody guard, and a sparse partial index that turns the
legacy-NULL repair into a probe-gated update that still fixes late legacy
inserts on the next open.

These tests pin all three, mirroring the proven gateway-throughput probes
(``probe_lcm_warm_schema_stamp.py``, ``probe_lcm_warm_open_residual.py``,
``probe_lcm_late_ingest_backfill.py``).
"""

from __future__ import annotations

import json
import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor, TimeoutError
from contextlib import closing

from hermes_lcm import db_bootstrap
from hermes_lcm import store as store_module
from hermes_lcm.store import MessageStore


_PROBE_PENDING = "SELECT 1 FROM messages WHERE ingested_at IS NULL LIMIT 1"
_BACKFILL_UPDATE = (
    "UPDATE messages SET ingested_at = timestamp WHERE ingested_at IS NULL"
)


def _traced_reopen(path, events):
    """Open ``path`` a second time with configure_connection traced."""
    original = store_module.configure_connection

    def traced(conn):
        original(conn)
        conn.set_trace_callback(events.append)

    store_module.configure_connection = traced
    try:
        store = MessageStore(path)
    finally:
        store_module.configure_connection = original
    return store


def _writer_statements(events):
    """Statements among traced events that would acquire the writer."""
    out = []
    for sql in events:
        compact = " ".join(sql.split())
        if _BACKFILL_UPDATE in compact:
            out.append(sql)
        elif compact.startswith("DELETE FROM metadata WHERE key = ") and (
            "fts_integrity_failed:" in sql
        ):
            out.append(sql)
        elif "INSERT INTO metadata(key, value)" in compact and "schema_version" in compact:
            out.append(sql)
    return out


def test_warm_open_traces_no_writer_statements(tmp_path):
    path = tmp_path / "warm.db"
    MessageStore(path).close()

    events: list[str] = []
    store = _traced_reopen(path, events)
    try:
        assert _writer_statements(events) == []
    finally:
        store.close()


def test_warm_open_proceeds_while_another_writer_holds_the_db(tmp_path):
    """A held BEGIN IMMEDIATE must not turn a warm open into a 30s wait."""
    path = tmp_path / "held.db"
    MessageStore(path).close()
    with closing(sqlite3.connect(path)) as seed:
        seed.execute(
            "INSERT INTO messages(session_id,role,content,timestamp,ingested_at)"
            " VALUES('fixture','user','fixture body',0,0)"
        )
        seed.commit()

    def open_existing():
        store = MessageStore(path)
        try:
            return store._conn.execute(
                "SELECT rowid FROM messages_fts WHERE messages_fts MATCH ?",
                ("fixture",),
            ).fetchall()
        finally:
            store.close()

    with closing(sqlite3.connect(path)) as held:
        with ThreadPoolExecutor(max_workers=1) as worker:
            held.execute("BEGIN IMMEDIATE")
            started = time.monotonic()
            future = worker.submit(open_existing)
            try:
                rows = future.result(timeout=1.0)
            except TimeoutError:
                held.rollback()
                try:
                    future.result(timeout=40)
                except Exception:
                    pass
                raise AssertionError(
                    "warm open queued behind a held SQLite writer"
                )
            assert rows == [(1,)]
            held.rollback()
    assert time.monotonic() - started < 5.0


def test_warm_open_does_not_rewrite_canonical_schema_stamp(tmp_path):
    path = tmp_path / "stamp.db"
    MessageStore(path).close()
    events: list[str] = []
    _traced_reopen(path, events).close()
    stamps = [
        sql for sql in events
        if "INSERT INTO metadata(key, value)" in " ".join(sql.split())
        and "schema_version" in sql
    ]
    assert stamps == []

    # A non-canonical stamp (e.g. legacy '05') must still be repaired.
    with closing(sqlite3.connect(path)) as c:
        c.execute("UPDATE metadata SET value='05' WHERE key='schema_version'")
        c.commit()
    MessageStore(path).close()
    with closing(sqlite3.connect(path)) as c:
        assert c.execute(
            "SELECT value FROM metadata WHERE key='schema_version'"
        ).fetchone() == (str(db_bootstrap.SCHEMA_VERSION),)


def test_late_legacy_null_ingested_at_is_repaired_on_next_open(tmp_path):
    path = tmp_path / "late.db"
    MessageStore(path).close()
    with closing(sqlite3.connect(path)) as c:
        c.execute(
            "INSERT INTO messages(session_id,role,content,timestamp,"
            "ingested_at,observed_at,observed_at_source) VALUES"
            "('ordinary','user','preserve me',101,102,99,'host_message_timestamp')"
        )
        # A late legacy writer that knows nothing about ingested_at.
        c.execute(
            "INSERT INTO messages(session_id,role,content,timestamp) VALUES"
            "('late','user','legacy fixture',123.5)"
        )
        c.commit()
        plans = {
            query: [row[3] for row in c.execute("EXPLAIN QUERY PLAN " + query)]
            for query in (_PROBE_PENDING, _BACKFILL_UPDATE)
        }
        assert all(
            any("idx_msg_pending_ingested_at" in detail for detail in detail_rows)
            for detail_rows in plans.values()
        ), plans
        # The partial index is exactly the pending set, nothing more.
        assert c.execute(
            "SELECT store_id FROM messages INDEXED BY idx_msg_pending_ingested_at"
            " WHERE ingested_at IS NULL"
        ).fetchall() == [(2,)]

    store = MessageStore(path)
    try:
        rows = [store.get(1), store.get(2)]
        assert [
            (r["timestamp"], r["ingested_at"], r["observed_at"], r["observed_at_source"])
            for r in rows
        ] == [
            (101, 102, 99, "host_message_timestamp"),  # fresh row untouched
            (123.5, 123.5, None, None),                # legacy row repaired
        ]
        assert [r["store_id"] for r in store.search("legacy fixture")] == [2]
        assert store._conn.execute(_PROBE_PENDING).fetchone() is None
    finally:
        store.close()

    # The repair is idempotent: a third open finds nothing pending.
    events: list[str] = []
    _traced_reopen(path, events).close()
    assert _writer_statements(events) == []


class _RacingMarkerConn:
    """Proxy that lets a sibling connection republish the marker mid-clear.

    Mirrors the proven probe: one concurrent flag lands before the guarded
    read and one right after it, so the DELETE inside
    ``_clear_integrity_failed`` must only remove the exact value it saw.
    """

    def __init__(self, conn, marker_key, flag):
        self._conn = conn
        self._marker_key = marker_key
        self._flag = flag
        self.read_row: tuple | None = None
        self.delete_attempted = False

    def execute(self, sql, args=()):
        compact = " ".join(sql.split())
        if compact.startswith("DELETE FROM metadata WHERE key ="):
            self.delete_attempted = True
            self._flag()  # concurrent scan republishes right before the delete
        cur = self._conn.execute(sql, args)
        if compact.startswith("SELECT value FROM metadata WHERE key =") and args == (
            self._marker_key,
        ):
            self.read_row = cur.fetchone()
            cur.close()
            self._flag()  # concurrent scan republishes right after the read
            return _OneRowResult(self.read_row)
        return cur

    def __getattr__(self, name):
        return getattr(self._conn, name)


class _OneRowResult:
    def __init__(self, row):
        self._row = row

    def fetchone(self):
        return self._row


def _marker_cases(tmp_path):
    path = tmp_path / "marker.db"
    MessageStore(path).close()
    spec = store_module.build_message_fts_spec()
    marker_key = db_bootstrap._integrity_failed_key(spec)
    outcomes = {}
    with closing(sqlite3.connect(path)) as caller, closing(
        sqlite3.connect(path)
    ) as other:

        def flag():
            db_bootstrap._record_integrity_failed(
                other, spec, detail="newly observed failure"
            )
            other.commit()

        def read_marker():
            return caller.execute(
                "SELECT value FROM metadata WHERE key=?", (marker_key,)
            ).fetchone()

        for initially_present in (False, True):
            caller.execute("DELETE FROM metadata WHERE key=?", (marker_key,))
            caller.commit()
            if initially_present:
                db_bootstrap._record_integrity_failed(
                    caller, spec, detail="old marker"
                )
                caller.commit()
            racer = _RacingMarkerConn(caller, marker_key, flag)
            db_bootstrap._clear_integrity_failed(racer, spec)
            caller.commit()
            got = read_marker()
            preserved = bool(
                got and json.loads(got[0])["detail"] == "newly observed failure"
            )
            outcomes[f"new_flag_survives_clear_when_initially_{'present' if initially_present else 'absent'}"] = preserved
            # Absent marker path must not attempt a write at all; a present
            # marker must still be deleted (guarded by value custody).
            outcomes[f"no_delete_when_initially_{'present' if initially_present else 'absent'}"] = not racer.delete_attempted

        # Verified repair still resolves a stale flag (the custody-preserving
        # clear must not break the explicit doctor repair path).
        db_bootstrap._record_integrity_failed(
            caller, spec, detail="stale confirmed failure flag"
        )
        caller.commit()
        repaired = db_bootstrap.repair_external_content_fts(caller, spec, throttle=False)
        assert repaired["rebuilt"] is False
        outcomes["explicit_verified_repair_clears_old_marker"] = read_marker() is None
    return outcomes


def test_fts_marker_custody_and_verified_repair_clear(tmp_path):
    outcomes = _marker_cases(tmp_path)
    assert outcomes == {
        "no_delete_when_initially_absent": True,
        "new_flag_survives_clear_when_initially_absent": True,
        "no_delete_when_initially_present": False,
        "new_flag_survives_clear_when_initially_present": True,
        "explicit_verified_repair_clears_old_marker": True,
    }
