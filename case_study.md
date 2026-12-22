# IVR Event Ingestion & Reconciliation Pipeline (PySpark)

An idempotent, fault-tolerant PySpark ETL pipeline that ingests Genesys-style telephony/IVR interaction events, quarantines malformed or schema-drifted records to a Dead-Letter Queue (DLQ), performs deterministic deduplication, and reconciles output metrics against ground truth.

---

## Result

7,692 raw events → 6,961 clean, 301 quarantined, 430 deduped, 448,905.12s reconciled

## Quick start

Run these commands from the project root on Linux, WSL, or macOS with GNU Make, Python 3 with `venv`, and Java on your PATH. The local test environment uses Python 3.14 and OpenJDK 25.

```bash
make setup      # Create .venv and install requirements.txt
make pipeline   # Process the included batch and verify the results
make test       # Run the full pytest suite
```

Make uses the virtual environment directly. Run `make help` to list the available commands.

| Command | Effect |
| --- | --- |
| `make ingest` | Read `data/batch_0D1/events.jsonl` and merge clean events and retain pending DLQ records under `data/output_01`. |
| `make reconcile` | Check existing outputs against the batch's ground truth. A mismatch returns a nonzero exit code. |
| `make pipeline` | Run ingestion and then reconciliation. The input batch stays unchanged. |
| `make test` | Run tests against the included fixtures and synthetic cases using temporary outputs. |
| `make generate` | Replace the batch's `events.jsonl` and `ground_truth.json` with a fresh synthetic dataset. |

To try a separate batch without changing the included data or outputs, override both paths.

```bash
make generate BATCH=data/demo
make pipeline BATCH=data/demo OUT=data/demo_output
```

### Optional DLQ replay

After `make pipeline`, try repairing records with unexpected top-level fields.
Replay updates clean events and the DLQ in place, so this example uses a fresh
copy of the output.

```bash
demo_dir=$(mktemp -d) && cp -R data/output_01/. "$demo_dir/" &&
  .venv/bin/python src/replay_dlq.py --out-dir "$demo_dir" --reason schema_drift_extra_field
```

This removes unknown top-level fields and revalidates the selected records.
The original batch truth describes the data before repairs. See
[Replay quarantined events](#replay-quarantined-events) for manual patches and
[Verify a replay](#verify-a-replay) for checking post-repair totals.

## Architecture & Data Flow

1. **Raw Ingestion (`events.jsonl`):** Reads raw JSONL telemetry and preserves the original payload (`raw_json`) for auditability and replay.
2. **Schema Validation & DLQ Quarantine (`src/ingest_transform.py`):**
   - Safely parses `duration_sec` via `try_cast(duration_sec as double)` and `event_ts` via `F.try_to_timestamp("event_ts")` so malformed values become `NULL` instead of crashing the Spark job under ANSI mode.
   - Parses `payload` per row using `F.from_json` against an explicit `PAYLOAD_SCHEMA` to catch mixed-type records where string payloads widen the inferred schema.
   - Detects unexpected top-level schema drift (e.g., `billing_tier_v2`) dynamically with `functools.reduce`.
   - Routes any record with one or more validation failures to `dlq_events_jsonl` with explicit `dlq_reason` flags and the full `raw_json` record.
3. **Correction-aware deduplication**
   - Across incoming and stored events, Spark ranks valid records by `event_id` and keeps one row per ID. In this simulation, `payload.reprocessed = true` marks an authoritative correction, even when it moves the event time earlier.
   - The latest event timestamp wins within each priority group. Stable tie-breakers cover the remaining output fields. See [deduplication rules](rulesForDeDupe.md) for details.
   - The generator uses each corrected event once when calculating ground truth. Batch `0D1` contains 251 corrections and yields 6,961 clean events across 2,000 sessions, totaling 450,352.81 seconds.
4. **Automated Reconciliation (`src/reconcile.py`):**
   - Compares `clean_events_parquet` against `ground_truth.json` for exact event count, unique sessions, key uniqueness, zero nulls in required keys, and aggregate `duration_sec` within floating-point tolerance.
   - Exits `0` on full pass and `1` on any invariant failure so it can gate CI/CD or scheduled jobs.

---

## Repository Structure

```text
etl_project/
├── Makefile                      # Setup, pipeline, and test commands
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

## Backfills and partition writes

Ingestion and replay merge by `event_id` across UTC dates. Spark looks up
incoming IDs across the clean table and ranks matching records with the incoming
rows. An exact tie keeps the stored row. Only winning changes trigger writes to
`clean_events_parquet/event_date=YYYY-MM-DD/`. The writer preserves other IDs
on affected dates and removes an old date directory if its last event moved.
A backfill is an upsert. Omitting an event from a batch leaves it in place.

A flat Parquet table is migrated on the first write. An empty table uses a
schema-only Parquet file until its first insert. The merge can scan all dates
to find matching keys. Only affected dates are collected on the driver.
The JSONL queue is still staged as a whole. Ingestion preserves the larger
multiplicity of each identical DLQ row across batches. Resubmitting raw bad
data after a repair can quarantine it again.

Use exclusive local access during ingestion and replay. The writer stages
outputs before swapping directories and rolls back rename errors. These swaps
are separate operations. After a process crash inspect `.etl-backups` before
retrying. Use a fresh output directory for independent batch truth files.

## Replay quarantined events

```bash
.venv/bin/python src/replay_dlq.py --out-dir data/output_01 --reason schema_drift_extra_field
.venv/bin/python src/replay_dlq.py --out-dir data/output_01 --repair-map repairs.json
```

The first command discards unknown top-level fields on matching rows. The second
applies top-level replacements by event ID. For example, a repairs.json file
could contain `{"evt_123": {"duration_sec": 12.5}}`. A payload patch replaces
the whole payload. When supplied, repeated `--reason` options select rows with
any matching reason and restrict which patches apply.

Replay validates candidates again and ranks them alongside existing clean events
using the [ingestion rules](rulesForDeDupe.md). Unselected rows and failed
repairs remain quarantined. The attempted count includes failed repairs.

### Verify a replay

Pass `--ground-truth post_repair.json` to replay to run reconciliation after
publication, including on a no-op retry. Supply independently expected totals
for the entire resulting output. For example, the cross-date test starts with
three events, 35 seconds and two DLQ rows. One repair adds 4.25 seconds and
the other replaces a 20-second event with a 25-second event.

```json
{
  "canonical_event_count": 4,
  "unique_sessions": 1,
  "total_duration_sec": 44.25,
  "dlq_count": 0
}
```

```bash
.venv/bin/python src/replay_dlq.py --out-dir data/output_01 \
  --repair-map repairs.json --ground-truth post_repair.json
```

Reconciliation checks exact DLQ size when `dlq_count` is present, including
zero, and verifies that distinct event IDs equal the clean row count. Legacy
truth files without this field expect a nonempty queue when supplied.
A mismatch exits with status 1 and leaves the published data available for
inspection. Repairs that lose ranking can reduce the DLQ without increasing
the clean count or duration.

## Benchmarks

Run the [local Spark benchmark](benchmarks/README.md) to measure throughput, recovery, memory, spill, file sizes and scan costs. See the [execution engine decision matrix](benchmarks/tradeoffs.md) for alternatives to Spark.
