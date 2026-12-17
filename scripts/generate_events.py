import argparse
import copy
import json
import random
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

CHANNELS = ["ivr", "voice_agent", "chat", "api"]
EVENT_TYPES = ["SESSION_START", "MENU_SELECT", "TRANSFER", "API_LOOKUP", "SESSION_END"]


def make_payload(channel: str, event_type: str, rng: random.Random) -> dict:
    base = {
        "queue_id": f"q_{rng.randint(10, 99)}",
        "region": rng.choice(["us-east-1", "us-west-2", "eu-central-1"]),
        "intent": rng.choice(["balance_check", "card_lock", "loan_status", "billing_faq"]),
    }
    if channel in ("ivr", "voice_agent"):
        base["ivr_node"] = f"node_{rng.randint(1, 12)}"
        base["dtmf_digits"] = str(rng.randint(1, 9)) if event_type == "MENU_SELECT" else None
    elif channel == "chat":
        base["bot_confidence"] = round(rng.uniform(0.45, 0.99), 2)
    else:
        base["http_status"] = rng.choice([200, 200, 200, 202, 429, 503])
    return base


def build_valid_record(
    session_id: str,
    event_id: str,
    channel: str,
    event_type: str,
    event_ts: datetime,
    duration_sec: float,
    rng: random.Random,
) -> dict:
    return {
        "session_id": session_id,
        "event_id": event_id,
        "channel": channel,
        "event_type": event_type,
        "duration_sec": round(duration_sec, 2),
        "event_ts": event_ts.isoformat(),
        "payload": make_payload(channel, event_type, rng),
    }


def generate_batch(
    num_sessions: int = 2000,
    seed: int = 42,
    dup_rate: float = 0.03,
    late_rate: float = 0.04,
    bad_record_rate: float = 0.02,
    schema_drift_rate: float = 0.02,
) -> tuple[list[dict], dict]:
    rng = random.Random(seed)
    start_time = datetime(2026, 12, 17, 0, 0, 0, tzinfo=timezone.utc)

    canonical_events: list[dict] = []
    emitted_records: list[dict] = []

    for i in range(num_sessions):
        session_id = f"sess_{i:06d}"
        channel = rng.choice(CHANNELS)
        base_ts = start_time + timedelta(seconds=rng.randint(0, 86400))
        events_in_session = rng.randint(2, 5)

        for step in range(events_in_session):
            event_id = str(uuid.UUID(int=rng.getrandbits(128)))
            if step == 0:
                event_type = "SESSION_START"
            elif step == events_in_session - 1:
                event_type = "SESSION_END"
            else:
                event_type = rng.choice(["MENU_SELECT", "TRANSFER", "API_LOOKUP"])

            ts = base_ts + timedelta(seconds=step * rng.randint(3, 45))
            duration_sec = rng.uniform(0.2, 180.0) if event_type != "SESSION_START" else 0.0

            rec = build_valid_record(
                session_id=session_id,
                event_id=event_id,
                channel=channel,
                event_type=event_type,
                event_ts=ts,
                duration_sec=duration_sec,
                rng=rng,
            )
            canonical = rec
            emitted_records.append(copy.deepcopy(rec))

            # 1. Duplicate delivery (retry storm / duplicate event_id)
            if rng.random() < dup_rate:
                emitted_records.append(copy.deepcopy(rec))

            # 2. Out-of-order / late-arriving record with updated duration & timestamp
            if rng.random() < late_rate:
                late_rec = copy.deepcopy(rec)
                late_rec["event_ts"] = (ts - timedelta(minutes=rng.randint(5, 60))).isoformat()
                late_rec["duration_sec"] = round(max(0.0, rec["duration_sec"] + rng.uniform(-5.0, 15.0)), 2)
                late_rec["payload"]["reprocessed"] = True
                emitted_records.append(late_rec)
                # Each event has at most one authoritative correction in this simulation.
                canonical = late_rec

            canonical_events.append(canonical)

            # 3. Malformed / invalid records (should land in DLQ)
            if rng.random() < bad_record_rate:
                bad_rec = copy.deepcopy(rec)
                fault_kind = rng.choice(["bad_duration", "missing_session", "null_event_id"])
                if fault_kind == "bad_duration":
                    bad_rec["duration_sec"] = "not_a_number"
                elif fault_kind == "missing_session":
                    bad_rec.pop("session_id", None)
                else:
                    bad_rec["event_id"] = None
                emitted_records.append(bad_rec)

            # 4. Schema drift (unexpected top-level field or changed payload shape)
            if rng.random() < schema_drift_rate:
                drifted_rec = copy.deepcopy(rec)
                drifted_rec["billing_tier_v2"] = rng.choice(["standard", "priority"])
                drifted_rec["payload"] = "raw_unparsed_string_instead_of_dict"
                emitted_records.append(drifted_rec)

    rng.shuffle(emitted_records)

    ground_truth = {
        "canonical_event_count": len(canonical_events),
        "unique_sessions": len({r["session_id"] for r in canonical_events}),
        "total_duration_sec": round(sum(r["duration_sec"] for r in canonical_events), 2),
        "raw_emitted_count": len(emitted_records),
    }
    return emitted_records, ground_truth


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate contact-center/IVR/API telemetry batches.")
    parser.add_argument("--sessions", type=int, default=2000, help="Number of logical sessions to generate")
    parser.add_argument("--seed", type=int, default=42, help="Deterministic RNG seed")
    parser.add_argument("--out-dir", type=Path, default=Path("data/sample_batch"), help="Output directory")
    args = parser.parse_args()

    args.out_dir.mkdir(parents=True, exist_ok=True)
    records, truth = generate_batch(num_sessions=args.sessions, seed=args.seed)

    events_path = args.out_dir / "events.jsonl"
    truth_path = args.out_dir / "ground_truth.json"

    with events_path.open("w", encoding="utf-8") as f:
        for rec in records:
            f.write(json.dumps(rec) + "\n")

    truth_path.write_text(json.dumps(truth, indent=2), encoding="utf-8")
    print(f"Wrote {len(records)} raw records to {events_path}")
    print(f"Ground truth (deduped/clean): {truth}")


if __name__ == "__main__":
    main()