import logging
from datetime import datetime, timezone
from typing import Optional

from app.db import Database
from app.models import (
    ObjectState, S3Object, SyncAction, SyncPairConfig, SyncRun,
)
from app.resolver import resolve_conflict
from app.s3_client import S3Client

logger = logging.getLogger(__name__)


class SyncEngine:
    def __init__(self, cfg: SyncPairConfig, db: Database, execute: bool = False):
        self._cfg = cfg
        self._db = db
        self._execute = execute
        self._dry_run = not execute
        self._client_a = S3Client(cfg.bucket_a)
        self._client_b = S3Client(cfg.bucket_b)

    def run(self) -> SyncRun:
        run = SyncRun(sync_pair=self._cfg.name, dry_run=self._dry_run)
        run.db_id = self._db.create_sync_run(run)
        logger.info("Starting sync pair '%s' (dry_run=%s)", self._cfg.name, self._dry_run)

        try:
            objects_a = self._client_a.list_objects(self._cfg.bucket_a.prefix)
            objects_b = self._client_b.list_objects(self._cfg.bucket_b.prefix)
            run.objects_scanned_a = len(objects_a)
            run.objects_scanned_b = len(objects_b)

            prev_state = self._db.load_object_states(self._cfg.name)
            actions = self._build_plan(objects_a, objects_b, prev_state)
            run.actions_planned = len(actions)
            run.conflicts_detected = sum(1 for a in actions if a.action_type == "CONFLICT")

            self._db.save_actions(run.db_id, actions)

            if not self._dry_run:
                self._execute_actions(actions, run)
            else:
                logger.info("Dry-run: skipping execution of %d actions", len(actions))

            self._persist_state(objects_a, "A", self._cfg.bucket_a.name)
            self._persist_state(objects_b, "B", self._cfg.bucket_b.name)

            run.status = "completed_with_errors" if run.errors > 0 else "completed"
        except Exception as e:
            logger.exception("Sync pair '%s' failed: %s", self._cfg.name, e)
            run.status = "failed"
            run.errors += 1

        run.finished_at = datetime.utcnow().isoformat()
        self._db.finish_sync_run(run)
        return run

    # ------------------------------------------------------------------
    # Plan building
    # ------------------------------------------------------------------

    def _build_plan(
        self,
        objects_a: list[S3Object],
        objects_b: list[S3Object],
        prev_state: dict[tuple[str, str], ObjectState],
    ) -> list[SyncAction]:
        map_a = {o.key: o for o in objects_a}
        map_b = {o.key: o for o in objects_b}
        all_keys = set(map_a) | set(map_b)

        actions: list[SyncAction] = []
        for key in sorted(all_keys):
            action = self._decide(key, map_a.get(key), map_b.get(key), prev_state)
            actions.append(action)
            logger.debug("[%s] %s → %s (%s)", self._cfg.name, key, action.action_type, action.reason)

        return actions

    def _decide(
        self,
        key: str,
        obj_a: Optional[S3Object],
        obj_b: Optional[S3Object],
        prev_state: dict[tuple[str, str], ObjectState],
    ) -> SyncAction:
        prev_a = prev_state.get(("A", key))
        prev_b = prev_state.get(("B", key))

        # Only in A
        if obj_a and not obj_b:
            if prev_b and prev_b.state == "present":
                # B had it before → B deleted it
                if self._cfg.delete_mode == "propagate":
                    return SyncAction(
                        action_type="DELETE_A",
                        object_key=key,
                        source_side="B",
                        source_bucket=self._cfg.bucket_b.name,
                        target_side="A",
                        target_bucket=self._cfg.bucket_a.name,
                        reason="B deleted object — propagating deletion to A",
                        risk="high",
                    )
                return SyncAction(
                    action_type="NOOP",
                    object_key=key,
                    reason="B deleted object — delete_mode=ignore, restoring from A",
                )
            # New in A → copy to B
            return SyncAction(
                action_type="COPY_A_TO_B",
                object_key=key,
                source_side="A",
                source_bucket=self._cfg.bucket_a.name,
                target_side="B",
                target_bucket=self._cfg.bucket_b.name,
                reason="new in A",
                risk="low",
            )

        # Only in B
        if obj_b and not obj_a:
            if prev_a and prev_a.state == "present":
                # A had it before → A deleted it
                if self._cfg.delete_mode == "propagate":
                    return SyncAction(
                        action_type="DELETE_B",
                        object_key=key,
                        source_side="A",
                        source_bucket=self._cfg.bucket_a.name,
                        target_side="B",
                        target_bucket=self._cfg.bucket_b.name,
                        reason="A deleted object — propagating deletion to B",
                        risk="high",
                    )
                return SyncAction(
                    action_type="NOOP",
                    object_key=key,
                    reason="A deleted object — delete_mode=ignore, restoring from B",
                )
            # New in B → copy to A
            return SyncAction(
                action_type="COPY_B_TO_A",
                object_key=key,
                source_side="B",
                source_bucket=self._cfg.bucket_b.name,
                target_side="A",
                target_bucket=self._cfg.bucket_a.name,
                reason="new in B",
                risk="low",
            )

        # Exists in both
        if self._objects_equal(obj_a, obj_b, prev_a, prev_b):
            return SyncAction(action_type="NOOP", object_key=key, reason="identical")

        # Both differ — check which side changed
        a_changed = self._side_changed(obj_a, prev_a)
        b_changed = self._side_changed(obj_b, prev_b)

        if a_changed and not b_changed:
            return SyncAction(
                action_type="COPY_A_TO_B",
                object_key=key,
                source_side="A",
                source_bucket=self._cfg.bucket_a.name,
                target_side="B",
                target_bucket=self._cfg.bucket_b.name,
                reason="A changed",
                risk="low",
            )

        if b_changed and not a_changed:
            return SyncAction(
                action_type="COPY_B_TO_A",
                object_key=key,
                source_side="B",
                source_bucket=self._cfg.bucket_b.name,
                target_side="A",
                target_bucket=self._cfg.bucket_a.name,
                reason="B changed",
                risk="low",
            )

        # Both changed (or no prior state) → conflict
        return resolve_conflict(obj_a, obj_b, self._cfg)

    def _objects_equal(
        self,
        obj_a: S3Object,
        obj_b: S3Object,
        prev_a: Optional[ObjectState],
        prev_b: Optional[ObjectState],
    ) -> bool:
        if obj_a.size != obj_b.size:
            return False
        if obj_a.etag == obj_b.etag:
            return True
        # ETags differ but sizes match — check SHA256 if configured
        if self._cfg.hash_mode == "etag_then_sha256_on_conflict":
            max_bytes = self._cfg.max_sha256_size_mb * 1024 * 1024
            hash_a = self._client_a.calculate_sha256(obj_a.key, max_bytes)
            hash_b = self._client_b.calculate_sha256(obj_b.key, max_bytes)
            if hash_a and hash_b:
                return hash_a == hash_b
        return False

    def _side_changed(self, current: S3Object, prev: Optional[ObjectState]) -> bool:
        if prev is None or prev.state == "deleted":
            return False  # no reference → treat as unknown, not changed
        prev_ts = datetime.fromisoformat(prev.last_modified).replace(tzinfo=timezone.utc)
        if current.last_modified.tzinfo is None:
            current_last_modified = current.last_modified.replace(tzinfo=timezone.utc)
        else:
            current_last_modified = current.last_modified
        if current_last_modified > prev_ts:
            return True
        return current.etag != prev.etag

    # ------------------------------------------------------------------
    # Execution
    # ------------------------------------------------------------------

    def _execute_actions(self, actions: list[SyncAction], run: SyncRun) -> None:
        for action in actions:
            if action.action_type == "NOOP" or action.action_type == "CONFLICT":
                continue
            try:
                self._execute_single(action)
                action.status = "executed"
                run.actions_executed += 1
            except Exception as e:
                logger.error("Failed to execute %s on %s: %s", action.action_type, action.object_key, e)
                action.status = "failed"
                action.error_message = str(e)
                run.errors += 1

    def _execute_single(self, action: SyncAction) -> None:
        if action.action_type == "COPY_A_TO_B":
            self._client_a.copy_object(action.object_key, self._client_b, action.object_key)
        elif action.action_type == "COPY_B_TO_A":
            self._client_b.copy_object(action.object_key, self._client_a, action.object_key)
        elif action.action_type == "DELETE_A":
            self._client_a.delete_object(action.object_key)
        elif action.action_type == "DELETE_B":
            self._client_b.delete_object(action.object_key)

    # ------------------------------------------------------------------
    # State persistence
    # ------------------------------------------------------------------

    def _persist_state(self, objects: list[S3Object], side: str, bucket: str) -> None:
        surviving = set()
        with self._db.transaction():
            for obj in objects:
                state = ObjectState(
                    sync_pair=self._cfg.name,
                    side=side,
                    bucket=bucket,
                    object_key=obj.key,
                    size=obj.size,
                    last_modified=obj.last_modified.isoformat(),
                    etag=obj.etag,
                    state="present",
                    last_seen_at=datetime.utcnow().isoformat(),
                )
                self._db.upsert_object_state(state)
                surviving.add(obj.key)
            self._db.mark_objects_deleted(self._cfg.name, side, surviving)
