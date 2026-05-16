import logging
from datetime import datetime

from app.models import S3Object, SyncAction, SyncPairConfig

logger = logging.getLogger(__name__)


def resolve_conflict(
    obj_a: S3Object,
    obj_b: S3Object,
    cfg: SyncPairConfig,
) -> SyncAction:
    strategy = cfg.conflict_strategy

    if strategy == "prefer_a":
        return SyncAction(
            action_type="COPY_A_TO_B",
            object_key=obj_a.key,
            source_side="A",
            source_bucket=obj_a.bucket,
            target_side="B",
            target_bucket=obj_b.bucket,
            reason=f"conflict resolved: prefer_a",
            risk="medium",
        )

    if strategy == "prefer_b":
        return SyncAction(
            action_type="COPY_B_TO_A",
            object_key=obj_b.key,
            source_side="B",
            source_bucket=obj_b.bucket,
            target_side="A",
            target_bucket=obj_a.bucket,
            reason=f"conflict resolved: prefer_b",
            risk="medium",
        )

    if strategy == "keep_newer":
        if obj_a.last_modified >= obj_b.last_modified:
            return SyncAction(
                action_type="COPY_A_TO_B",
                object_key=obj_a.key,
                source_side="A",
                source_bucket=obj_a.bucket,
                target_side="B",
                target_bucket=obj_b.bucket,
                reason=f"conflict resolved: keep_newer (A={obj_a.last_modified.isoformat()}, B={obj_b.last_modified.isoformat()})",
                risk="medium",
            )
        else:
            return SyncAction(
                action_type="COPY_B_TO_A",
                object_key=obj_b.key,
                source_side="B",
                source_bucket=obj_b.bucket,
                target_side="A",
                target_bucket=obj_a.bucket,
                reason=f"conflict resolved: keep_newer (B={obj_b.last_modified.isoformat()}, A={obj_a.last_modified.isoformat()})",
                risk="medium",
            )

    # strategy == "manual": report only, no copy
    logger.warning("CONFLICT (manual): %s — both sides changed independently", obj_a.key)
    return SyncAction(
        action_type="CONFLICT",
        object_key=obj_a.key,
        source_side=None,
        source_bucket=None,
        target_side=None,
        target_bucket=None,
        reason="both sides changed independently — manual resolution required",
        risk="high",
        status="skipped",
    )
