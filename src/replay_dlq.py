"""Replay a local ingestion output directory with exclusive write access."""

import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory

if __package__:
    from . import ingest_transform as ingest
else:
    import ingest_transform as ingest


def repair_candidate(row: dict, reasons: set[str], repair_map: dict) -> dict | None:
    """Select by exact reason or event ID. Explicit reasons restrict manual repairs."""
    matched = reasons.intersection(row["dlq_reason"].split(","))
    patch = repair_map.get(row.get("event_id"))
    if not matched and (reasons or patch is None):
        return None

    event = json.loads(row["raw_json"])
    if "schema_drift_extra_field" in matched:
        event = {k: v for k, v in event.items() if k in ingest.EXPECTED_TOP_LEVEL_COLS}
    if patch is not None:
        if not isinstance(patch, dict) or patch.keys() - (ingest.EXPECTED_TOP_LEVEL_COLS - {"event_id"}):
            raise ValueError("Repairs must patch known event fields and preserve event_id")
        event.update(patch)
    return event


def replay_dlq(output_dir: Path, reasons: set[str] | None = None,
               repair_map: dict | None = None) -> int:
    """Return the number of candidates attempted, including failed repairs."""
    reasons = reasons or set()
    repair_map = repair_map or {}
    if not reasons and not repair_map:
        raise ValueError("Provide a reason or repair map")
    clean = output_dir / "clean_events_parquet"
    dlq = output_dir / "dlq_events_jsonl"
    if not dlq.is_dir():
        raise FileNotFoundError(dlq)

    with TemporaryDirectory(dir=output_dir) as temp:
        stage = Path(temp)
        candidates = stage / "candidates.jsonl"
        remaining = stage / "remaining.jsonl"
        attempted = 0
        with candidates.open("w") as selected, remaining.open("w") as kept:
            for part in sorted(dlq.glob("*.json*")):
                if part.name.startswith((".", "_")):
                    continue
                with part.open() as source:
                    for line in source:
                        event = repair_candidate(json.loads(line), reasons, repair_map)
                        if event is None:
                            kept.write(line.rstrip("\n") + "\n")
                        else:
                            selected.write(json.dumps(event) + "\n")
                            attempted += 1
        if not attempted:
            return 0

        spark = ingest.build_spark("dlq-replay")
        valid, rejected = ingest.validate_events(spark.read.json(str(candidates)))
        existing = spark.read.parquet(str(clean))
        merged = ingest.deduplicate_events(existing.unionByName(valid))
        pending = spark.read.schema(rejected.schema).json(str(remaining))
        merged.write.parquet(str(stage / clean.name))
        pending.unionByName(rejected).write.json(str(stage / dlq.name))

        # Publish clean first so an interruption leaves pending repairs retryable.
        # Keep backups outside the temporary directory if rollback itself fails.
        for target in (clean, dlq):
            backup = output_dir / f".{target.name}.previous"
            if backup.exists():
                raise FileExistsError(backup)
            target.rename(backup)
            try:
                (stage / target.name).rename(target)
            except BaseException:
                backup.rename(target)
                raise
            backup.rename(stage / backup.name)
        return attempted


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out-dir", type=Path, default=Path("data/output_01"))
    parser.add_argument("--reason", action="append", help="Exact DLQ reason, repeatable")
    parser.add_argument("--repair-map", type=Path, help="JSON mapping event IDs to field patches")
    args = parser.parse_args()
    patches = json.loads(args.repair_map.read_text()) if args.repair_map else {}
    if not args.reason and not patches:
        parser.error("provide --reason or a nonempty --repair-map")
    count = replay_dlq(args.out_dir, set(args.reason or []), patches)
    print(f"Replay candidates attempted: {count}")


if __name__ == "__main__":
    main()
