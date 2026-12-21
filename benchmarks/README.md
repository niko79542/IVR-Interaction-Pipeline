# Local Spark benchmark

On Linux or WSL, run `make setup` at the repository root, then choose a run.

```bash
# Smoke test
SPARK_LOCAL_IP=127.0.0.1 .venv/bin/python -m benchmarks.run --rows 10000 --file-rows 1000

# Reproduce the sample
SPARK_LOCAL_IP=127.0.0.1 .venv/bin/python -m benchmarks.run --rows 1000000 --output million.json

# Larger run with repeated batches and scans
SPARK_LOCAL_IP=127.0.0.1 .venv/bin/python -m benchmarks.run --rows 10000000 --cores 4 \
  --batches 3 --repeats 3 --file-rows 250000 --output scale.json
```

Use a fresh Python process with a local JVM. Set `TMPDIR` to a volume with space for JSON, each batch output, Spark shuffle, event logs and four Parquet copies. The harness removes its temporary directory on exit and replaces the specified report (default `benchmark.json`). It leaves project data alone.

## Workload and report

- Spark generates deterministic JSON across seven UTC days and four channels. Every tenth row repeats the previous key. One in 100 rows has an extra field. Each batch ingests the same input into a fresh directory in the same session using the production pipeline.
- A simulated zero-tolerance quality gate fails when rows enter quarantine. Recovery measures actual replay through verifying an empty queue and the expected count of unique clean keys. Detection, human repair time and JVM restart are excluded. This tests a data failure, not worker loss.
- `startup_s` measures Spark startup. `elapsed_s` includes generation, ingestion, recovery, storage tests, shutdown and event-log parsing. Each phase records wall seconds. Ingest throughput uses raw rows per second.
- `stage_ms` uses nearest-rank percentiles of completed Spark stages per phase, from submission to completion. `ingest_seconds` and `recover_seconds` summarize separate batch runs. Check sample counts. One batch produces identical percentiles. With fewer than 100 observations P99 is the maximum. Use many repetitions for tail estimates.
- Peak RSS samples the summed Linux resident memory of Python and its local Spark JVM at phase boundaries and every 50 ms. Shared pages can count twice and brief peaks can be missed. Task input, shuffle write, disk spill and memory spill bytes come from Spark listener events. Memory spill is the estimated in-memory size of spilled data. Do not add it to disk spill.
- Storage trials use the last recovered table. Each writer repartitions by its directory keys. The date baseline uses Snappy and the requested row cap. Alternatives add channel partitioning, switch to Zstandard, or divide the cap by 16. File sizes exclude metadata. Real output depends on compression and key distribution.
- Scans read all columns, one date, that date plus IVR, or only ID and duration for the same IVR subset. Each hashes every selected column and checks count and minimum hash across layouts. This forces materialization without collecting rows. Frame setup is excluded. Scan order alternates between repeats. OS caches remain warm.

See [engine choices and cost interpretation](tradeoffs.md).

### Interpreting scan bytes

The report gives two different views of read cost.

- `input_bytes` comes from Spark task metrics. On this local filesystem some scans report far fewer bytes than the selected data, even for full scans. Treat this as a diagnostic counter.
- `selected_files` counts files matching the directory predicates. `compressed_column_bytes` sums the compressed Parquet column chunks in those files for the requested columns and any required filter column. For example, the projected date-only layout still reads channel to filter rows. In the date/channel layout that value comes from the path. This estimate excludes footers, cache effects, read-ahead and any row-group skipping. Footer inspection runs outside timed scans and can warm caches.

The file sizing trial uses row caps as a proxy for target bytes. Inspect `file_bytes` and `max_bytes` before selecting a production target. If both caps exceed all partition sizes, decrease `--file-rows` or increase `--rows` to exercise splitting.

## Recorded local run

[Sample JSON](sample.json) records one million input rows on two local Spark
threads. The complete experiment took 92.90 seconds with 1.54 GiB peak sampled
RSS. Ingest took 28.05 seconds (35,654 raw rows/s), wrote 66.98 MB of shuffle
data and spilled 5.84 MB to disk. Replay and verification took 28.12 seconds
for 10,000 repairs, leaving 900,000 distinct events and an empty queue.
Profile key matching and partition rewrites before assuming recovery time
scales with the number of repairs alone.

| Layout | Files | Parquet MB | One-day IVR column MB | Projected IVR column MB |
| --- | ---: | ---: | ---: | ---: |
| Date, Snappy | 7 | 15.57 | 1.976 | 0.691 |
| Date and channel, Snappy | 28 | 15.20 | 0.481 | 0.156 |
| Date, Zstandard | 7 | 10.72 | 1.362 | 0.453 |
| Date, smaller cap | 63 | 17.94 | 2.254 | 0.697 |

MB uses decimal units. The last two columns are footer estimates. Date pruning
alone reduced the baseline from 15.524 MB to 1.976 MB. Try projection before
adding folders. Zstandard reduced stored bytes by about 31% on this repetitive
input. Repeat with representative payloads and concurrent readers before
changing production defaults.
