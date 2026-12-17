import json
import random
from pathlib import Path

from src.ingest_transform import run_pipeline
from src.reconcile import reconcile


def test_batch_0d1_end_to_end_and_reconcile(tmp_path: Path, batch_0d1_paths: tuple[Path, Path]) -> None:
    raw_jsonl, truth_json = batch_0d1_paths
    out_dir = tmp_path / "out_0d1"

    run_pipeline(raw_jsonl, out_dir)

    clean_parquet = out_dir / "clean_events_parquet"
    dlq_jsonl = out_dir / "dlq_events_jsonl"

    assert clean_parquet.exists()
    assert dlq_jsonl.exists()
    assert reconcile(
        clean_parquet=clean_parquet,
        ground_truth_path=truth_json,
        dlq_jsonl=dlq_jsonl,
        raw_jsonl=raw_jsonl,
    )


def test_idempotent_rerun_produces_identical_output(
    spark, tmp_path: Path, batch_0d1_paths: tuple[Path, Path]
) -> None:
    raw_jsonl, _ = batch_0d1_paths
    out_dir = tmp_path / "out_idempotent"

    run_pipeline(raw_jsonl, out_dir)
    first_df = spark.read.parquet(str(out_dir / "clean_events_parquet"))
    first_count = first_df.count()
    first_dur = round(float(first_df.agg({"duration_sec": "sum"}).first()[0]), 2)

    run_pipeline(raw_jsonl, out_dir)
    second_df = spark.read.parquet(str(out_dir / "clean_events_parquet"))
    second_count = second_df.count()
    second_dur = round(float(second_df.agg({"duration_sec": "sum"}).first()[0]), 2)

    assert first_count == second_count
    assert first_dur == second_dur


def test_malformed_drift_and_dedup_behavior(spark, tmp_path: Path) -> None:
    records = [
        # Valid canonical event
        {
            "session_id": "sess_001",
            "event_id": "evt_dup_1",
            "channel": "ivr",
            "event_type": "MENU_SELECT",
            "duration_sec": 10.0,
            "event_ts": "2026-12-17T10:00:00+00:00",
            "payload": {"queue_id": "q_1", "region": "us-west-2", "intent": "billing"},
        },
        # Duplicate event_id with later event_ts and updated duration -> should win under event_ts DESC
        {
            "session_id": "sess_001",
            "event_id": "evt_dup_1",
            "channel": "ivr",
            "event_type": "MENU_SELECT",
            "duration_sec": 25.5,
            "event_ts": "2026-12-17T10:05:00+00:00",
            "payload": {"queue_id": "q_1", "region": "us-west-2", "intent": "billing"},
        },
        # Malformed duration_sec -> DLQ
        {
            "session_id": "sess_002",
            "event_id": "evt_bad_dur",
            "channel": "api",
            "event_type": "API_LOOKUP",
            "duration_sec": "not_a_number",
            "event_ts": "2026-12-17T10:01:00+00:00",
            "payload": {"queue_id": "q_2"},
        },
        # Malformed timestamp -> DLQ
        {
            "session_id": "sess_003",
            "event_id": "evt_bad_ts",
            "channel": "chat",
            "event_type": "SESSION_START",
            "duration_sec": 5.0,
            "event_ts": "not-a-timestamp",
            "payload": {"queue_id": "q_3"},
        },
        # Schema drift: extra field billing_tier_v2 -> DLQ
        {
            "session_id": "sess_004",
            "event_id": "evt_drift_extra",
            "channel": "ivr",
            "event_type": "TRANSFER",
            "duration_sec": 12.0,
            "event_ts": "2026-12-17T10:02:00+00:00",
            "payload": {"queue_id": "q_4"},
            "billing_tier_v2": "enterprise_gold",
        },
        # Schema drift: payload is a string instead of JSON object -> DLQ
        {
            "session_id": "sess_005",
            "event_id": "evt_drift_payload",
            "channel": "ivr",
            "event_type": "SESSION_END",
            "duration_sec": 8.0,
            "event_ts": "2026-12-17T10:03:00+00:00",
            "payload": "raw_unparsed_string_instead_of_dict",
        },
    ]

    input_path = tmp_path / "synthetic_events.jsonl"
    input_path.write_text("\n".join(json.dumps(r) for r in records) + "\n", encoding="utf-8")

    out_dir = tmp_path / "out_synthetic"
    run_pipeline(input_path, out_dir)

    clean_df = spark.read.parquet(str(out_dir / "clean_events_parquet"))
    dlq_df = spark.read.json(str(out_dir / "dlq_events_jsonl"))

    assert clean_df.count() == 1
    winner = clean_df.first()
    assert winner["event_id"] == "evt_dup_1"
    assert float(winner["duration_sec"]) == 25.5

    assert dlq_df.count() == 4
    dlq_reasons = {row["event_id"]: row["dlq_reason"] for row in dlq_df.collect()}
    assert "invalid_duration_sec" in dlq_reasons["evt_bad_dur"]
    assert "invalid_event_ts" in dlq_reasons["evt_bad_ts"]
    assert "schema_drift_extra_field" in dlq_reasons["evt_drift_extra"]
    assert "schema_drift_payload" in dlq_reasons["evt_drift_payload"]


def test_reconcile_fails_on_duration_mismatch(spark, tmp_path: Path) -> None:
    clean_dir = tmp_path / "bad_clean_parquet"
    spark.createDataFrame(
        [("sess_1", "evt_1", "ivr", "SESSION_START", 10.0)],
        ["session_id", "event_id", "channel", "event_type", "duration_sec"],
    ).write.mode("overwrite").parquet(str(clean_dir))

    truth_path = tmp_path / "ground_truth.json"
    truth_path.write_text(
        json.dumps({
            "canonical_event_count": 1,
            "unique_sessions": 1,
            "total_duration_sec": 999.0,
        }),
        encoding="utf-8",
    )

    assert reconcile(clean_parquet=clean_dir, ground_truth_path=truth_path) is False

def test_correction_priority_and_stable_ties(spark, tmp_path: Path) -> None:
    original = {
        "session_id": "sess_1", "event_id": "corrected", "channel": "ivr",
        "event_type": "TRANSFER", "duration_sec": 100.0,
        "event_ts": "2026-12-17T10:30:00Z", "payload": {"queue_id": "q_1"},
    }
    correction = {
        **original, "event_ts": "2026-12-17T10:15:00Z", "duration_sec": 20.0,
        "payload": {"queue_id": "q_2", "reprocessed": True},
    }
    records = [
        original, original, correction,
        {**correction, "event_ts": "2026-12-17T10:00:00Z", "duration_sec": 50.0},
        {**original, "event_id": "fallback"},
        {**correction, "event_id": "fallback", "duration_sec": -1.0},
        {**original, "event_id": "tie", "payload": {"queue_id": "q_9"}},
        {**original, "event_id": "tie"},
        {**original, "event_id": "retry"},
        {**original, "event_id": "retry"},
    ]
    path = tmp_path / "events.jsonl"

    def run_batch(out):
        path.write_text("".join(json.dumps(row) + "\n" for row in records))
        run_pipeline(path, out)
        dlq = spark.read.json(str(out / "dlq_events_jsonl")).collect()
        assert [(r.event_id, r.dlq_reason) for r in dlq] == [("fallback", "invalid_duration_sec")]
        return spark.read.parquet(str(out / "clean_events_parquet")).orderBy("event_id").collect()

    first = run_batch(tmp_path / "first")
    assert [r.event_id for r in first] == ["corrected", "fallback", "retry", "tie"]
    assert first[0].payload.reprocessed is True
    assert first[0].duration_sec == 20.0
    assert first[1].duration_sec == 100.0
    assert first[3].payload.queue_id == "q_1"
    random.Random(42).shuffle(records)
    assert run_batch(tmp_path / "shuffled") == first
