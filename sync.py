#!/usr/bin/env python3
import argparse
import json
import logging
import sys
from datetime import datetime
from pathlib import Path

from app.config import load_config
from app.db import Database
from app.engine import SyncEngine
from app.models import SyncRun


def setup_logging(level: str, log_file: str | None) -> None:
    handlers = [logging.StreamHandler(sys.stdout)]
    if log_file:
        Path(log_file).parent.mkdir(parents=True, exist_ok=True)
        handlers.append(logging.FileHandler(log_file, encoding="utf-8"))
    logging.basicConfig(
        level=getattr(logging, level, logging.INFO),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        handlers=handlers,
    )


def print_report(run: SyncRun, actions) -> None:
    dry_label = "DRY-RUN" if run.dry_run else "EXECUTED"
    print(f"\n{'='*60}")
    print(f"Sync pair : {run.sync_pair}  [{dry_label}]")
    print(f"Status    : {run.status}")
    print(f"Started   : {run.started_at}")
    print(f"Finished  : {run.finished_at}")
    print(f"\nObjects scanned:")
    print(f"  Bucket A : {run.objects_scanned_a}")
    print(f"  Bucket B : {run.objects_scanned_b}")
    print(f"\nActions planned : {run.actions_planned}")

    counts: dict[str, int] = {}
    for a in actions:
        counts[a.action_type] = counts.get(a.action_type, 0) + 1
    for action_type, count in sorted(counts.items()):
        print(f"  {action_type:<20} {count}")

    if run.conflicts_detected:
        print(f"\n  *** {run.conflicts_detected} CONFLICT(S) detected — check logs ***")
    if run.errors:
        print(f"\n  *** {run.errors} ERROR(S) — check logs ***")

    if not run.dry_run:
        print(f"\nActions executed: {run.actions_executed}")

    print(f"{'='*60}\n")


def write_json_report(run: SyncRun, actions, path: str) -> None:
    report = {
        "sync_pair": run.sync_pair,
        "dry_run": run.dry_run,
        "status": run.status,
        "started_at": run.started_at,
        "finished_at": run.finished_at,
        "objects_scanned_a": run.objects_scanned_a,
        "objects_scanned_b": run.objects_scanned_b,
        "actions_planned": run.actions_planned,
        "actions_executed": run.actions_executed,
        "conflicts_detected": run.conflicts_detected,
        "errors": run.errors,
        "actions": [
            {
                "type": a.action_type,
                "key": a.object_key,
                "reason": a.reason,
                "risk": a.risk,
                "status": a.status,
                "error": a.error_message,
            }
            for a in actions
            if a.action_type != "NOOP"
        ],
    }
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2, default=str)
    print(f"Report written to {path}")


def main() -> int:
    parser = argparse.ArgumentParser(
        description="2-Way S3 Bucket Synchronisation",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python sync.py --config config.json                  # dry-run all pairs
  python sync.py --config config.json --pair main-sync # dry-run one pair
  python sync.py --config config.json --execute        # actually sync
  python sync.py --config config.json --execute --report out.json
        """,
    )
    parser.add_argument("--config", required=True, help="Path to config.json")
    parser.add_argument("--pair", help="Run only this sync pair (by name)")
    parser.add_argument("--execute", action="store_true", help="Execute actions (default: dry-run)")
    parser.add_argument("--report", metavar="FILE", help="Write JSON report to FILE")
    parser.add_argument("--verbose", "-v", action="store_true", help="Debug logging")
    args = parser.parse_args()

    try:
        cfg = load_config(args.config)
    except (FileNotFoundError, ValueError) as e:
        print(f"Config error: {e}", file=sys.stderr)
        return 1

    log_level = "DEBUG" if args.verbose else cfg.log_level
    setup_logging(log_level, cfg.log_file)

    db = Database(cfg.database_path)
    db.connect()

    pairs = cfg.sync_pairs
    if args.pair:
        pairs = [p for p in pairs if p.name == args.pair]
        if not pairs:
            print(f"No sync pair named '{args.pair}' found in config.", file=sys.stderr)
            db.close()
            return 1

    exit_code = 0
    for pair_cfg in pairs:
        engine = SyncEngine(pair_cfg, db, execute=args.execute)
        run = engine.run()

        # Rebuild actions list from DB for reporting (re-use what we have in memory via engine)
        # Since SyncAction objects are not returned from run(), we report from run stats
        # For the detailed action list we collect them during planning — pass via a simple workaround:
        # Re-plan in dry-run mode to get the action list for the report (no-op in terms of state)
        # Instead, query DB directly for the last run's actions
        action_rows = db._conn.execute(
            "SELECT * FROM sync_actions WHERE sync_run_id = ?", (run.db_id,)
        ).fetchall()

        from app.models import SyncAction
        actions = [
            SyncAction(
                action_type=row["action_type"],
                object_key=row["object_key"],
                source_side=row["source_side"],
                source_bucket=row["source_bucket"],
                target_side=row["target_side"],
                target_bucket=row["target_bucket"],
                reason=row["reason"],
                risk=row["risk"],
                status=row["status"],
                error_message=row["error_message"],
            )
            for row in action_rows
        ]

        print_report(run, actions)

        if args.report:
            report_path = args.report
            if len(pairs) > 1:
                stem = Path(args.report).stem
                suffix = Path(args.report).suffix
                report_path = str(Path(args.report).parent / f"{stem}_{pair_cfg.name}{suffix}")
            write_json_report(run, actions, report_path)

        if run.status == "failed":
            exit_code = 1

    db.close()
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
