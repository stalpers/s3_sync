from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional


@dataclass
class S3Object:
    key: str
    size: int
    last_modified: datetime
    etag: str
    bucket: str
    version_id: Optional[str] = None

    @property
    def filename(self) -> str:
        return self.key.split("/")[-1]


@dataclass
class ObjectState:
    """Represents a row in the object_state table."""
    sync_pair: str
    side: str  # "A" or "B"
    bucket: str
    object_key: str
    size: int
    last_modified: str  # ISO format
    etag: str
    content_hash: Optional[str] = None
    state: str = "present"  # "present" | "deleted"
    last_seen_at: Optional[str] = None
    db_id: Optional[int] = None


@dataclass
class SyncAction:
    action_type: str  # COPY_A_TO_B | COPY_B_TO_A | DELETE_A | DELETE_B | CONFLICT | NOOP
    object_key: str
    source_bucket: Optional[str] = None
    source_side: Optional[str] = None
    target_bucket: Optional[str] = None
    target_side: Optional[str] = None
    reason: str = ""
    risk: str = "low"  # low | medium | high
    status: str = "planned"  # planned | executed | skipped | failed
    error_message: Optional[str] = None
    db_id: Optional[int] = None


@dataclass
class SyncRun:
    sync_pair: str
    dry_run: bool
    started_at: str = field(default_factory=lambda: datetime.utcnow().isoformat())
    finished_at: Optional[str] = None
    status: str = "running"  # running | completed | completed_with_errors | failed
    objects_scanned_a: int = 0
    objects_scanned_b: int = 0
    actions_planned: int = 0
    actions_executed: int = 0
    conflicts_detected: int = 0
    errors: int = 0
    db_id: Optional[int] = None


@dataclass
class BucketConfig:
    name: str
    prefix: str = ""
    endpoint_url: Optional[str] = None
    profile: Optional[str] = None
    region: str = "us-east-1"


@dataclass
class SyncPairConfig:
    name: str
    bucket_a: BucketConfig
    bucket_b: BucketConfig
    dry_run: bool = True
    delete_mode: str = "ignore"       # ignore | propagate
    conflict_strategy: str = "keep_newer"  # keep_newer | prefer_a | prefer_b | manual
    hash_mode: str = "etag_then_sha256_on_conflict"  # etag | etag_then_sha256_on_conflict
    max_sha256_size_mb: int = 100


@dataclass
class AppConfig:
    database_path: str
    log_level: str
    log_file: Optional[str]
    sync_pairs: list[SyncPairConfig]
