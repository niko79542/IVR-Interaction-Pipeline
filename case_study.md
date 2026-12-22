# Case Study: Fault-Tolerant PySpark ETL for Genesys IVR Events [Github](https://github.com/niko79542/IVR-Interaction-Pipeline/tree/master)

**Summary:** An idempotent PySpark pipeline for telephony/IVR telemetry that prevents ANSI-mode crashes, quarantines malformed or schema-drifted payloads to a Dead-Letter Queue (DLQ), performs deterministic correction-aware deduplication, and reconciles outputs against ground truth.

## Architecture

- **Ingestion:** Reads raw JSONL telemetry while preserving the original payload for auditability and replay.
- **Schema & Drift Validation:** Parses durations and timestamps safely (nulling malformed values instead of crashing under ANSI mode), validates against `PAYLOAD_SCHEMA`, catches top-level drift and double-encoded records, and routes failures to the DLQ with `dlq_reason` and the full record.
- **Correction-Aware Deduplication:** Enforces one record per `event_id` via deterministic ranking (`version`, reprocessed flag, timestamps, tiebreakers) while flagging/quarantining suspect duplicates.
- **Reconciliation:** Verifies `clean_events_parquet` against ground truth on event count, unique sessions, key uniqueness, and aggregate `duration_sec`.
- **DLQ Replay:** Targets quarantined records by `dlq_reason`, verifies an empty queue and expected unique clean count, and excludes human repair time / JVM startup from replay SLAs.

## Measured Local Baseline (1M Rows, 2 Threads)

- **End-to-end:** 92.90s total; ~1.54 GiB peak sampled RSS.
- **Ingest:** 28.05s (~35.7k raw rows/s), 66.98 MB shuffle write, 5.84 MB disk spill.
- **Recovery (10k repairs):** 28.12s to reach 900k distinct events and an empty DLQ (showing key matching and partition rewrites dominate recovery cost, not raw repair count).
- **Storage layout:** Zstandard cut Parquet size by ~31% vs. Snappy (10.72 MB vs. 15.57 MB on 7 date files); smaller row caps inflated file count (63 files, 17.94 MB) without helping targeted IVR reads.

## Key Trade-Offs & 10M+ Record Scale Decisions

- **Engine fit:** EventBridge/SQS/Lambda for low-latency streaming, SQL/dbt for in-warehouse transforms, PySpark for multi-GB/TB batch jobs.
- **Partitioning & pruning:** Prefer column projection and partition pruning before adding extra folders; watch for partition-key blind spots (e.g., filtering across event dates) and small-file metadata tax.
- **Replay safety & mid-run crashes:** Treat replay as idempotent/atomic output swaps with explicit run markers and checkpointed state so partial failures don't duplicate clean rows or lose `dlq_reason` context.
- **10M+ verification cost:** Move from full-table scans to partitioned aggregates, sampling/bloom checks on non-critical slices, and incremental reconciliation windows.
- **Local vs. AWS cost:** Single-node local runs give tight iteration loops; validate AWS Glue/EMR/serverless pricing against real payload variance, concurrent readers, and tail-latency (P99) sample sizes before changing defaults.