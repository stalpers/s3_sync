import json
from pathlib import Path
from app.models import AppConfig, SyncPairConfig, BucketConfig


_VALID_DELETE_MODES = {"ignore", "propagate"}
_VALID_CONFLICT_STRATEGIES = {"keep_newer", "prefer_a", "prefer_b", "manual"}
_VALID_HASH_MODES = {"etag", "etag_then_sha256_on_conflict"}


def load_config(path: str) -> AppConfig:
    config_path = Path(path)
    if not config_path.exists():
        raise FileNotFoundError(f"Config file not found: {path}")

    with open(config_path, encoding="utf-8") as f:
        raw = json.load(f)

    defaults = raw.get("defaults", {})
    db_path = raw.get("database", {}).get("path", "data/sync_state.sqlite")
    log_cfg = raw.get("logging", {})

    sync_pairs = []
    for pair_raw in raw.get("sync_pairs", []):
        pair = _parse_pair(pair_raw, defaults)
        sync_pairs.append(pair)

    if not sync_pairs:
        raise ValueError("No sync_pairs defined in config")

    return AppConfig(
        database_path=db_path,
        log_level=log_cfg.get("level", "INFO").upper(),
        log_file=log_cfg.get("file"),
        sync_pairs=sync_pairs,
    )


def _parse_pair(raw: dict, defaults: dict) -> SyncPairConfig:
    name = raw.get("name")
    if not name:
        raise ValueError("Each sync_pair must have a 'name'")

    bucket_a = _parse_bucket(raw.get("bucket_a", {}), "bucket_a", name)
    bucket_b = _parse_bucket(raw.get("bucket_b", {}), "bucket_b", name)

    sync_cfg = raw.get("sync", {})

    delete_mode = sync_cfg.get("delete_mode", defaults.get("delete_mode", "ignore"))
    if delete_mode not in _VALID_DELETE_MODES:
        raise ValueError(f"[{name}] Invalid delete_mode '{delete_mode}'. Valid: {_VALID_DELETE_MODES}")

    conflict_strategy = sync_cfg.get("conflict_strategy", defaults.get("conflict_strategy", "keep_newer"))
    if conflict_strategy not in _VALID_CONFLICT_STRATEGIES:
        raise ValueError(f"[{name}] Invalid conflict_strategy '{conflict_strategy}'. Valid: {_VALID_CONFLICT_STRATEGIES}")

    hash_mode = sync_cfg.get("hash_mode", defaults.get("hash_mode", "etag_then_sha256_on_conflict"))
    if hash_mode not in _VALID_HASH_MODES:
        raise ValueError(f"[{name}] Invalid hash_mode '{hash_mode}'. Valid: {_VALID_HASH_MODES}")

    dry_run = sync_cfg.get("dry_run", defaults.get("dry_run", True))

    return SyncPairConfig(
        name=name,
        bucket_a=bucket_a,
        bucket_b=bucket_b,
        dry_run=dry_run,
        delete_mode=delete_mode,
        conflict_strategy=conflict_strategy,
        hash_mode=hash_mode,
        max_sha256_size_mb=sync_cfg.get("max_sha256_size_mb", 100),
    )


def _parse_bucket(raw: dict, field_name: str, pair_name: str) -> BucketConfig:
    bucket_name = raw.get("name")
    if not bucket_name:
        raise ValueError(f"[{pair_name}] '{field_name}.name' is required")

    return BucketConfig(
        name=bucket_name,
        prefix=raw.get("prefix", ""),
        endpoint_url=raw.get("endpoint_url") or None,
        profile=raw.get("profile") or None,
        region=raw.get("region", "us-east-1"),
    )
