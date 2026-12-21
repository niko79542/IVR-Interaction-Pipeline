import argparse
import json
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def build_spark(app_name: str = "ivr-event-reconcile") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def reconcile(
    clean_parquet: Path,
    ground_truth_path: Path,
    dlq_jsonl: Path | None = None,
    raw_jsonl: Path | None = None,
    tolerance_sec: float = 0.05,
) -> bool:
    if not clean_parquet.exists():
        raise FileNotFoundError(f"Clean Parquet path not found: {clean_parquet}")
    if not ground_truth_path.exists():
        raise FileNotFoundError(f"Ground truth file not found: {ground_truth_path}")

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    truth = json.loads(ground_truth_path.read_text(encoding="utf-8"))
    df = spark.read.parquet(str(clean_parquet))

    agg = df.agg(
        F.count("*").alias("actual_event_count"),
        F.countDistinct("event_id").alias("distinct_event_ids"),
        F.countDistinct("session_id").alias("actual_unique_sessions"),
        F.coalesce(F.sum("duration_sec"), F.lit(0.0)).alias("actual_total_duration_sec"),
        F.sum(
            F.when(F.col("event_id").isNull() | F.col("session_id").isNull(), 1).otherwise(0)
        ).alias("null_key_rows"),
    ).first()

    actual_events = int(agg["actual_event_count"])
    distinct_events = int(agg["distinct_event_ids"])
    actual_sessions = int(agg["actual_unique_sessions"])
    actual_duration = round(float(agg["actual_total_duration_sec"]), 2)
    null_key_rows = int(agg["null_key_rows"] or 0)

    expected_events = int(truth["canonical_event_count"])
    expected_sessions = int(truth["unique_sessions"])
    expected_duration = round(float(truth["total_duration_sec"]), 2)
    duration_diff = round(actual_duration - expected_duration, 2)

    checks: list[tuple[str, bool, str]] = [
        (
            "event_count_exact",
            actual_events == expected_events,
            f"actual={actual_events}, expected={expected_events}",
        ),
        (
            "no_duplicate_event_ids",
            actual_events == distinct_events,
            f"rows={actual_events}, distinct_event_ids={distinct_events}",
        ),
        (
            "unique_sessions_exact",
            actual_sessions == expected_sessions,
            f"actual={actual_sessions}, expected={expected_sessions}",
        ),
        (
            "no_null_keys",
            null_key_rows == 0,
            f"null_key_rows={null_key_rows}",
        ),
        (
            "duration_within_tolerance",
            abs(duration_diff) <= tolerance_sec,
            f"actual={actual_duration}, expected={expected_duration}, diff={duration_diff}s (tol=+-{tolerance_sec}s)",
        ),
    ]

    if "dlq_count" in truth:
        expected_dlq = int(truth["dlq_count"])
        actual_dlq = (
            spark.read.text(str(dlq_jsonl)).count()
            if dlq_jsonl is not None and dlq_jsonl.exists() else None
        )
        checks.append(("dlq_count_exact", actual_dlq == expected_dlq,
                       f"actual={actual_dlq}, expected={expected_dlq}"))
    elif dlq_jsonl is not None and dlq_jsonl.exists():
        dlq_count = spark.read.text(str(dlq_jsonl)).count()
        checks.append(("dlq_present_for_bad_records", dlq_count > 0, f"dlq_count={dlq_count}"))

    if raw_jsonl is not None and raw_jsonl.exists() and "raw_emitted_count" in truth:
        raw_count = spark.read.text(str(raw_jsonl)).count()
        expected_raw = int(truth["raw_emitted_count"])
        checks.append(
            ("raw_input_count_exact", raw_count == expected_raw, f"actual={raw_count}, expected={expected_raw}")
        )

    all_passed = True
    print("=== Reconciliation Report ===")
    for name, passed, detail in checks:
        status = "PASS" if passed else "FAIL"
        if not passed:
            all_passed = False
        print(f"[{status}] {name}: {detail}")

    return all_passed


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Reconcile clean Parquet output against ground_truth.json."
    )
    parser.add_argument("--clean-parquet", type=Path, required=True, help="Path to clean_events_parquet")
    parser.add_argument("--ground-truth", type=Path, required=True, help="Path to ground_truth.json")
    parser.add_argument("--dlq-jsonl", type=Path, default=None, help="Optional path to dlq_events_jsonl")
    parser.add_argument("--raw-jsonl", type=Path, default=None, help="Optional path to raw events.jsonl")
    parser.add_argument("--tolerance-sec", type=float, default=0.05, help="Allowed duration difference in seconds")
    args = parser.parse_args()

    ok = reconcile(
        clean_parquet=args.clean_parquet,
        ground_truth_path=args.ground_truth,
        dlq_jsonl=args.dlq_jsonl,
        raw_jsonl=args.raw_jsonl,
        tolerance_sec=args.tolerance_sec,
    )
    raise SystemExit(0 if ok else 1)


if __name__ == "__main__":
    main()