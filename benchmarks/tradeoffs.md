# Choosing an execution engine

Start with the latency budget, the location of the data, and the operation that dominates cost.

| Workload | Start with | Why and what to measure |
| --- | --- | --- |
| Route a single IVR event as it arrives | EventBridge rules, SQS buffering, Lambda consumer | Avoid waiting for a Spark session and batch. Measure end-to-end P99 including queue age, retries, cold starts and downstream throttling. Use idempotent writes keyed by event ID. |
| Join and aggregate tables already in Redshift or Snowflake | Warehouse SQL with dbt for incremental models and tests | Keep the data in place. Compare query history, scanned bytes, compute time and concurrency with the export, processing and reload costs of a separate cluster. |
| Small periodic files that fit comfortably on one machine | Python or DuckDB on one worker | Benchmark startup, memory and elapsed time first. A short job can spend most of its budget initializing Spark. |
| Multi-GB to TB mixed-format ingestion, large joins or correction windows that exceed a single worker | PySpark on EMR or Glue | Pay JVM startup and shuffle costs when parallel execution materially improves the deadline or capacity. Check skew, spill, executor utilization and recovery under representative load before scaling. |

## Reading the experiments

- Compare date-only and date/channel **filtered** scans with the same predicate. Extra folders help when channel filters are common and selective. Track file count and write time alongside input bytes. A low-volume channel can leave a long tail of tiny files.
- Compare **full** and **day** scans on the same layout for date pruning. Compare **filtered** and **projected** for column pruning. Hashing more fields also takes CPU, so use input bytes alongside elapsed time.
- Compare date and small for the cost of additional files. Evaluate storage savings against write and scan time. Compare **date** and **small** for the cost of additional files. Estimate the next row cap as target bytes divided by observed compressed bytes per row, then check actual file sizes. A cap cannot fill a sparse partition.
- For a cost estimate, multiply measured compute time by the provisioned worker count and applicable rates. Add storage retention, requests, transfer and retry costs. Compare at the same success rate and latency objective. Local filesystem input counters cannot predict a cloud bill.

The production path currently runs local Spark, scans existing keys across dates, reads the DLQ through Python and publishes with local directory renames. A distributed deployment needs distributed repair processing and a commit protocol suitable for its storage system. Include those costs in a cluster trial.
