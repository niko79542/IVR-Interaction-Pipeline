import json
import shutil

import pytest

from src.ingest_transform import run_pipeline
from src.replay_dlq import repair_candidate, replay_dlq


def test_filter_and_patch():
    row = dict(event_id="a", dlq_reason="invalid_duration_sec,schema_drift_extra_field",
               raw_json='{"event_id":"a","extra":1,"duration_sec":"bad"}')
    patches = {"a": {"duration_sec": 0}}
    assert repair_candidate(row, {"invalid_duration"}, patches) is None
    assert repair_candidate(row, set(), patches)["extra"] == 1
    assert repair_candidate(row, {"schema_drift_extra_field"}, patches) == {
        "event_id": "a", "duration_sec": 0
    }
    with pytest.raises(ValueError):
        repair_candidate(row, set(), {"a": {"event_id": "b"}})


def test_replay_merge_and_retry(tmp_path, spark):
    base = dict(session_id="s", event_id="a", channel="ivr", event_type="TRANSFER",
                duration_sec=10, event_ts="2026-01-02T00:00:00Z", payload={"queue_id": "q"})
    rows = [
        base,
        dict(base, extra=True, event_ts="2026-01-01T00:00:00Z", duration_sec=99),
        dict(base, event_id="b", duration_sec="bad"),
        dict(base, event_id="c", extra=True, duration_sec=-1),
        dict(base, event_id="d", channel="bad"),
    ]
    raw = tmp_path / "events.jsonl"
    raw.write_text("\n".join(map(json.dumps, rows)))
    run_pipeline(raw, tmp_path)
    dlq = tmp_path / "dlq_events_jsonl"
    original = shutil.copytree(dlq, tmp_path / "original")
    for attempt in range(2):
        if attempt:
            # Re-deliver the original quarantine against the already merged table.
            dlq.rename(tmp_path / "first_result")
            original.rename(dlq)
        assert replay_dlq(tmp_path, {"schema_drift_extra_field"}) == 2
        assert replay_dlq(tmp_path, repair_map={"b": {"duration_sec": 3.25}}) == 1
        assert replay_dlq(tmp_path, {"schema_drift_extra_field"}) == 0
        clean = spark.read.parquet(str(tmp_path / "clean_events_parquet"))
        assert sorted((r.event_id, r.duration_sec) for r in clean.collect()) == [
            ("a", 10), ("b", 3.25)
        ]
        pending = spark.read.json(str(dlq)).collect()
        assert len(pending) == 2
        assert {(r.event_id, r.dlq_reason) for r in pending} == {
            ("c", "invalid_duration_sec"), ("d", "invalid_channel")
        }


@pytest.fixture(scope="module")
def replay_outcomes(tmp_path_factory, spark):
    out = tmp_path_factory.mktemp("replay_outcomes")
    base = dict(
        session_id="s", channel="ivr", event_type="TRANSFER",
        duration_sec=20, event_ts="2026-01-02T10:30:00Z",
        payload={"queue_id": "q", "reprocessed": False},
    )
    correction = {"queue_id": "q", "reprocessed": True}
    earlier = "2026-01-02T10:15:00Z"
    later = "2026-01-02T10:45:00Z"
    # Removing the extra field makes each candidate eligible for ranking.
    candidates = {
        "insert": {},
        "update": dict(event_ts=later, duration_sec=15),
        "exact_duplicate": {},
        "older": dict(event_ts=earlier, duration_sec=99),
        "duration_tie_break": dict(duration_sec=25),
        "replayed_correction": dict(event_ts=earlier, payload=correction),
        "existing_correction": dict(event_ts=later),
    }
    rows = []
    for event_id, changes in candidates.items():
        event = dict(base, event_id=event_id)
        if event_id != "insert":
            rows.append(dict(event, payload=correction) if event_id == "existing_correction" else event)
        rows.append(dict(event, extra=True, **changes))

    raw = out / "events.jsonl"
    raw.write_text("\n".join(map(json.dumps, rows)))
    run_pipeline(raw, out)
    assert replay_dlq(out, {"schema_drift_extra_field"}) == len(candidates)

    clean = spark.read.parquet(str(out / "clean_events_parquet")).selectExpr(
        "event_id", "CAST(event_ts AS STRING) AS ts", "duration_sec", "payload.reprocessed"
    ).collect()
    assert {row.event_id for row in clean} == set(candidates)
    # Even valid candidates that lose deduplication leave the queue.
    assert spark.read.text(str(out / "dlq_events_jsonl")).count() == 0
    return clean


@pytest.mark.parametrize(
    "event_id, time, duration, reprocessed",
    [
        ("insert", "10:30:00", 20, False),
        ("update", "10:45:00", 15, False),
        ("exact_duplicate", "10:30:00", 20, False),
        ("older", "10:30:00", 20, False),
        ("duration_tie_break", "10:30:00", 25, False),
        ("replayed_correction", "10:15:00", 20, True),
        ("existing_correction", "10:30:00", 20, True),
    ],
)
def test_replay_keeps_one_winner(replay_outcomes, event_id, time, duration, reprocessed):
    winners = [
        (row.ts, row.duration_sec, row.reprocessed)
        for row in replay_outcomes if row.event_id == event_id
    ]
    assert winners == [(f"2026-01-02 {time}", duration, reprocessed)]


def test_backfill_and_replay_reconcile_across_dates(tmp_path, spark):
    from src.reconcile import reconcile

    clean = tmp_path / "clean_events_parquet"
    dlq = tmp_path / "dlq_events_jsonl"
    raw = tmp_path / "batch.jsonl"
    truth = tmp_path / "truth.json"

    def event(key, day, duration):
        return dict(event_id=key, session_id="s", channel="ivr", event_type="TRANSFER",
                    event_ts=f"2026-01-0{day}T10:00:00Z", duration_sec=duration,
                    payload={"queue_id": "q"})

    def ingest(*rows):
        raw.write_text("\n".join(map(json.dumps, rows)))
        run_pipeline(raw, tmp_path)

    def check(count, duration, pending):
        truth.write_text(json.dumps(dict(canonical_event_count=count, unique_sessions=1,
                                         total_duration_sec=duration, dlq_count=pending)))
        return reconcile(clean, truth, dlq)

    ingest(event("fixed", 1, 10), event("moves", 2, 20), event("new", 3, -1))
    untouched = clean / "event_date=2026-01-01"

    def snapshot():
        return [(p.name, p.stat().st_ino, p.stat().st_mtime_ns)
                for p in sorted(untouched.glob("*.parquet"))]

    original = snapshot()
    assert original
    ingest(event("other", 3, 5), event("moves", 3, -1))
    assert snapshot() == original
    assert check(3, 35, 2)
    repairs = {"new": {"duration_sec": 4.25}, "moves": {"duration_sec": 25}}
    assert replay_dlq(tmp_path, repair_map=repairs) == 2
    assert snapshot() == original
    assert not (clean / "event_date=2026-01-02").exists()
    assert check(4, 44.25, 0)
    assert not check(4, 44.25, 1)
    assert replay_dlq(tmp_path, repair_map=repairs) == 0
    assert check(4, 44.25, 0)
