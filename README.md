# IVR Event Ingestion & Reconciliation Pipeline (PySpark)

An idempotent, fault-tolerant PySpark ETL pipeline that ingests Genesys-style telephony/IVR interaction events, quarantines malformed or schema-drifted records to a Dead-Letter Queue (DLQ), performs deterministic deduplication, and reconciles output metrics against ground truth.

---

## Architecture & Data Flow

1. **Raw Ingestion (`events.jsonl`):** Reads raw JSONL telemetry and preserves the original payload (`raw_json`) for auditability and replay.
2. **Schema Validation & DLQ Quarantine (`src/ingest_transform.py`):**
   - Safely parses `duration_sec` via `try_cast(duration_sec as double)` and `event_ts` via `F.try_to_timestamp("event_ts")` so malformed values become `NULL` instead of crashing the Spark job under ANSI mode.
   - Parses `payload` per row using `F.from_json` against an explicit `PAYLOAD_SCHEMA` to catch mixed-type records where string payloads widen the inferred schema.
   - Detects unexpected top-level schema drift (e.g., `billing_tier_v2`) dynamically with `functools.reduce`.
   - Routes any record with one or more validation failures to `dlq_events_jsonl` with explicit `dlq_reason` flags and the full `raw_json` record.
3. **Correction-aware deduplication**
   - Within each batch, Spark ranks valid records by `event_id` and keeps one row per ID. In this simulation, `payload.reprocessed = true` marks an authoritative correction, even when it moves the event time earlier.
   - The latest event timestamp wins within each priority group. Stable tie-breakers cover the remaining output fields. See [deduplication rules](rulesForDeDupe.md) for details.
   - The generator uses each corrected event once when calculating ground truth. Batch `0D1` contains 251 corrections and yields 6,961 clean events across 2,000 sessions, totaling 450,352.81 seconds.
4. **Automated Reconciliation (`src/reconcile.py`):**
   - Compares `clean_events_parquet` against `ground_truth.json` for exact event count, unique sessions, key uniqueness, zero nulls in required keys, and aggregate `duration_sec` within floating-point tolerance.
   - Exits `0` on full pass and `1` on any invariant failure so it can gate CI/CD or scheduled jobs.

---

## Repository Structure

```text
etl_project/
├── data/
│   ├── batch_0D1/
│   │   ├── events.jsonl          # 7,692 raw synthetic IVR events
│   │   └── ground_truth.json     # Expected canonical metrics
│   └── output_01/
│       ├── clean_events_parquet/ # Deduplicated, analytics-ready Parquet
│       └── dlq_events_jsonl/     # Quarantined records with dlq_reason & raw_json
├── src/
│   ├── ingest_transform.py       # Validation, DLQ routing, idempotent dedupe
│   └── reconcile.py              # Automated ground-truth verification
├── tests/
│   ├── conftest.py               # Shared SparkSession fixture
│   └── test_pipeline.py          # End-to-end, idempotency, drift & failure tests
└── scripts/generate_events.py            # Synthetic batch generator with injected edge cases
```
