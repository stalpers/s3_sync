import sqlite3
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Optional

from app.models import ObjectState, SyncRun, SyncAction


_SCHEMA = """
CREATE TABLE IF NOT EXISTS object_state (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    sync_pair TEXT NOT NULL,
    side TEXT NOT NULL,
    bucket TEXT NOT NULL,
    object_key TEXT NOT NULL,
    size INTEGER,
    last_modified TEXT,
    etag TEXT,
    content_hash TEXT,
    state TEXT NOT NULL DEFAULT 'present',
    last_seen_at TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(sync_pair, side, bucket, object_key)
);

CREATE TABLE IF NOT EXISTS sync_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    sync_pair TEXT NOT NULL,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    dry_run INTEGER NOT NULL,
    status TEXT NOT NULL,
    objects_scanned_a INTEGER DEFAULT 0,
    objects_scanned_b INTEGER DEFAULT 0,
    actions_planned INTEGER DEFAULT 0,
    actions_executed INTEGER DEFAULT 0,
    conflicts_detected INTEGER DEFAULT 0,
    errors INTEGER DEFAULT 0
);

CREATE TABLE IF NOT EXISTS sync_actions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    sync_run_id INTEGER NOT NULL,
    action_type TEXT NOT NULL,
    object_key TEXT NOT NULL,
    source_side TEXT,
    source_bucket TEXT,
    target_side TEXT,
    target_bucket TEXT,
    reason TEXT,
    risk TEXT DEFAULT 'low',
    status TEXT NOT NULL DEFAULT 'planned',
    error_message TEXT,
    created_at TEXT NOT NULL,
    executed_at TEXT,
    FOREIGN KEY(sync_run_id) REFERENCES sync_runs(id)
);
"""


class Database:
    def __init__(self, path: str):
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self._path = path
        self._conn: Optional[sqlite3.Connection] = None

    def connect(self) -> None:
        self._conn = sqlite3.connect(self._path)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.executescript(_SCHEMA)
        self._conn.commit()

    def close(self) -> None:
        if self._conn:
            self._conn.close()
            self._conn = None

    @contextmanager
    def transaction(self):
        try:
            yield self._conn
            self._conn.commit()
        except Exception:
            self._conn.rollback()
            raise

    # --- object_state ---

    def load_object_states(self, sync_pair: str) -> dict[tuple[str, str], ObjectState]:
        rows = self._conn.execute(
            "SELECT * FROM object_state WHERE sync_pair = ?", (sync_pair,)
        ).fetchall()
        result = {}
        for row in rows:
            key = (row["side"], row["object_key"])
            result[key] = ObjectState(
                sync_pair=row["sync_pair"],
                side=row["side"],
                bucket=row["bucket"],
                object_key=row["object_key"],
                size=row["size"],
                last_modified=row["last_modified"],
                etag=row["etag"],
                content_hash=row["content_hash"],
                state=row["state"],
                last_seen_at=row["last_seen_at"],
                db_id=row["id"],
            )
        return result

    def upsert_object_state(self, obj: ObjectState) -> None:
        now = datetime.utcnow().isoformat()
        self._conn.execute(
            """
            INSERT INTO object_state
                (sync_pair, side, bucket, object_key, size, last_modified, etag,
                 content_hash, state, last_seen_at, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(sync_pair, side, bucket, object_key) DO UPDATE SET
                size=excluded.size,
                last_modified=excluded.last_modified,
                etag=excluded.etag,
                content_hash=excluded.content_hash,
                state=excluded.state,
                last_seen_at=excluded.last_seen_at,
                updated_at=excluded.updated_at
            """,
            (
                obj.sync_pair, obj.side, obj.bucket, obj.object_key,
                obj.size, obj.last_modified, obj.etag,
                obj.content_hash, obj.state, obj.last_seen_at,
                now, now,
            ),
        )

    def mark_objects_deleted(self, sync_pair: str, side: str, surviving_keys: set[str]) -> int:
        """Mark objects not in surviving_keys as deleted. Returns count of rows updated."""
        if not surviving_keys:
            result = self._conn.execute(
                "UPDATE object_state SET state='deleted', updated_at=? WHERE sync_pair=? AND side=? AND state='present'",
                (datetime.utcnow().isoformat(), sync_pair, side),
            )
            return result.rowcount

        placeholders = ",".join("?" * len(surviving_keys))
        result = self._conn.execute(
            f"UPDATE object_state SET state='deleted', updated_at=? "
            f"WHERE sync_pair=? AND side=? AND state='present' AND object_key NOT IN ({placeholders})",
            (datetime.utcnow().isoformat(), sync_pair, side, *surviving_keys),
        )
        return result.rowcount

    # --- sync_runs ---

    def create_sync_run(self, run: SyncRun) -> int:
        cursor = self._conn.execute(
            """
            INSERT INTO sync_runs (sync_pair, started_at, dry_run, status)
            VALUES (?, ?, ?, ?)
            """,
            (run.sync_pair, run.started_at, int(run.dry_run), run.status),
        )
        self._conn.commit()
        return cursor.lastrowid

    def finish_sync_run(self, run: SyncRun) -> None:
        self._conn.execute(
            """
            UPDATE sync_runs SET
                finished_at=?, status=?,
                objects_scanned_a=?, objects_scanned_b=?,
                actions_planned=?, actions_executed=?,
                conflicts_detected=?, errors=?
            WHERE id=?
            """,
            (
                run.finished_at, run.status,
                run.objects_scanned_a, run.objects_scanned_b,
                run.actions_planned, run.actions_executed,
                run.conflicts_detected, run.errors,
                run.db_id,
            ),
        )
        self._conn.commit()

    # --- sync_actions ---

    def save_actions(self, run_id: int, actions: list[SyncAction]) -> None:
        now = datetime.utcnow().isoformat()
        self._conn.executemany(
            """
            INSERT INTO sync_actions
                (sync_run_id, action_type, object_key, source_side, source_bucket,
                 target_side, target_bucket, reason, risk, status, error_message, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    run_id, a.action_type, a.object_key,
                    a.source_side, a.source_bucket,
                    a.target_side, a.target_bucket,
                    a.reason, a.risk, a.status, a.error_message, now,
                )
                for a in actions
            ],
        )
        self._conn.commit()
