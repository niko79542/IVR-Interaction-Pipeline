"""Local Spark workload and Parquet experiments. Run from the repository root."""
import argparse
import json
import math
import os
import platform
import threading
import time
from collections import defaultdict
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession, functions as F

from src.ingest_transform import run_pipeline
from src.replay_dlq import replay_dlq


def percentiles(values):
    ordered = sorted(values)
    return {f"p{p}": ordered[math.ceil(len(ordered) * p / 100) - 1] if ordered else None
            for p in (50, 95, 99)}


def read_metrics(log, phases):
    """Stream uncompressed Spark listener events without loading task logs into RAM."""
    groups = {}
    durations = defaultdict(list)
    for line in log:
        event = json.loads(line)
        kind = event["Event"]
        if kind == "SparkListenerJobStart":
            group = event["Properties"].get("spark.jobGroup.id")
            for stage in event["Stage IDs"]:
                groups.setdefault(stage, group)
        elif kind == "SparkListenerStageCompleted":
            info = event["Stage Info"]
            group = groups.get(info["Stage ID"])
            if group in phases:
                durations[group].append(info["Completion Time"] - info["Submission Time"])
        elif kind == "SparkListenerTaskEnd":
            group = groups.get(event["Stage ID"])
            if group in phases:
                metrics = event["Task Metrics"]
                row = phases[group]
                row["input_bytes"] += metrics["Input Metrics"]["Bytes Read"]
                row["shuffle_write_bytes"] += metrics["Shuffle Write Metrics"]["Shuffle Bytes Written"]
                row["disk_spill_bytes"] += metrics["Disk Bytes Spilled"]
                row["memory_spill_bytes"] += metrics["Memory Bytes Spilled"]
    for name, row in phases.items():
        if not durations[name]:
            raise RuntimeError(f"No stage measurements for {name}")
        row["stages"] = len(durations[name])
        row["stage_ms"] = percentiles(durations[name])


@contextmanager
def measure(spark, phases, name):
    sc = spark.sparkContext
    sc.setJobGroup(name, name)
    pids = (os.getpid(), sc._gateway.proc.pid)
    page = os.sysconf("SC_PAGE_SIZE")

    def rss():
        return sum(int(Path(f"/proc/{pid}/statm").read_text().split()[1]) * page for pid in pids)

    row = phases[name] = dict(peak_rss_bytes=rss(), input_bytes=0, shuffle_write_bytes=0,
                              disk_spill_bytes=0, memory_spill_bytes=0)
    done = threading.Event()

    def sample():
        while not done.wait(0.05):
            row["peak_rss_bytes"] = max(row["peak_rss_bytes"], rss())

    thread = threading.Thread(target=sample)
    thread.start()
    start = time.perf_counter()
    try:
        yield row
    finally:
        row["seconds"] = round(time.perf_counter() - start, 6)
        done.set()
        thread.join()
        row["peak_rss_bytes"] = max(row["peak_rss_bytes"], rss())
        sc.setLocalProperty("spark.jobGroup.id", None)


def generate(spark, path, rows):
    # Every tenth row repeats the preceding key. Every hundredth starts a unique
    # malformed event. Dates and channels vary independently.
    spark.range(rows).selectExpr(
        "concat('s', id div 8) session_id",
        "concat('e', if(id % 10 = 9, id - 1, id)) event_id",
        "element_at(array('ivr','api','chat','voice_agent'), int(id div 7 % 4 + 1)) channel",
        "'TRANSFER' event_type", "double(id % 120 + 1) duration_sec",
        "date_format(timestampadd(SECOND, int(id % 86400), timestampadd(DAY, int(id % 7), "
        "timestamp '2026-01-01')), 'yyyy-MM-dd HH:mm:ss') event_ts",
        "named_struct('queue_id', concat('q', id % 50), 'intent', 'billing') payload",
        "if(id % 100 = 0, 'unexpected', null) extra"
    ).write.json(str(path))


def column_sizes(spark, path):
    """Read compressed column chunk lengths once per file, outside timed scans."""
    jvm = spark._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    parquet = jvm.org.apache.parquet
    sizes = {}
    for file in path.rglob("*.parquet"):
        hadoop_path = jvm.org.apache.hadoop.fs.Path(str(file))
        source = parquet.hadoop.util.HadoopInputFile.fromPath(hadoop_path, conf)
        reader = parquet.hadoop.ParquetFileReader.open(source)
        try:
            columns = defaultdict(int)
            for block in reader.getFooter().getBlocks():
                for chunk in block.getColumns():
                    columns[chunk.getPath().toArray()[0]] += chunk.getTotalSize()
            sizes[file] = columns
        finally:
            reader.close()
    return sizes


def storage(spark, root, phases, clean, target, repeats):
    source = spark.read.parquet(str(clean))
    # Vary one factor at a time against the date-only Snappy baseline.
    layouts = [
        ("date", ["event_date"], "snappy", target),
        ("channel", ["event_date", "channel"], "snappy", target),
        ("zstd", ["event_date"], "zstd", target),
        ("small", ["event_date"], "snappy", max(1, target // 16)),
    ]
    for label, keys, codec, cap in layouts:
        path = root / label
        with measure(spark, phases, f"write/{label}") as row:
            (source.repartition(*keys).write.partitionBy(*keys)
             .option("compression", codec).option("maxRecordsPerFile", cap).parquet(str(path)))
        sizes = [p.stat().st_size for p in path.rglob("*.parquet")]
        row.update(codec=codec, keys=keys, row_cap=cap, files=len(sizes), bytes=sum(sizes),
                   file_bytes=percentiles(sizes), max_bytes=max(sizes))
        chunks = column_sizes(spark, path)
        df = spark.read.parquet(str(path))
        day = df.filter("event_date = DATE '2026-01-01'")
        channel = day.filter("channel = 'ivr'")
        scans = {"full": df, "day": day, "filtered": channel,
                 "projected": channel.select("event_id", "duration_sec")}
        for i in range(repeats):
            for case in (list(scans) if i % 2 == 0 else list(reversed(scans))):
                frame = scans[case]
                with measure(spark, phases, f"scan/{label}/{case}/{i}") as result:
                    # Consume every selected column so Catalyst cannot prune it for count().
                    count, checksum = frame.agg(F.count("*"), F.min(F.xxhash64(*sorted(frame.columns)))).first()
                    result.update(rows=count, checksum=checksum)
                selected = [
                    columns for file, columns in chunks.items()
                    if (case == "full" or "event_date=2026-01-01" in file.parts)
                    and (case not in ("filtered", "projected") or "channel" not in keys
                         or "channel=ivr" in file.parts)
                ]
                required = set(frame.columns) | {"channel"}
                result["selected_files"] = len(selected)
                result["compressed_column_bytes"] = sum(
                    size for columns in selected for key, size in columns.items() if key in required
                )
                baseline = phases[f"scan/date/{case}/0"]
                if (count, checksum) != (baseline["rows"], baseline["checksum"]):
                    raise RuntimeError(f"Scan mismatch: {label}/{case}")


def run(args, root):
    logs = root / "logs"
    logs.mkdir()
    start = time.perf_counter()
    spark = (SparkSession.builder.master(f"local[{args.cores}]").appName("etl-benchmark")
             .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
             .config("spark.eventLog.enabled", "true").config("spark.eventLog.dir", logs.as_uri())
             .config("spark.eventLog.compress", "false").config("spark.eventLog.rolling.enabled", "false")
             .getOrCreate())
    phases = {}
    report = dict(rows=args.rows, batches=args.batches, cores=args.cores, spark=spark.version,
                  platform=platform.platform(), startup_s=round(time.perf_counter() - start, 4),
                  phases=phases)
    try:
        raw = root / "raw"
        with measure(spark, phases, "generate"):
            generate(spark, raw, args.rows)
        for i in range(args.batches):
            out = root / f"batch{i}"
            clean = out / "clean_events_parquet"
            dlq = out / "dlq_events_jsonl"
            with measure(spark, phases, f"ingest/{i}") as batch:
                run_pipeline(raw, out)
            batch["rows_per_s"] = round(args.rows / batch["seconds"], 2)
            bad = spark.read.text(str(dlq)).count()
            if bad != math.ceil(args.rows / 100):
                raise RuntimeError(f"Unexpected quarantine size: {bad}")
            with measure(spark, phases, f"recover/{i}") as recovery:
                repairs = replay_dlq(out, {"schema_drift_extra_field"})
                count, unique = spark.read.parquet(str(clean)).agg(
                    F.count("*"), F.countDistinct("event_id")).first()
                if (repairs != bad or spark.read.text(str(dlq)).count()
                        or count != unique or count != args.rows - args.rows // 10):
                    raise RuntimeError("Recovery failed")
                recovery.update(repaired=repairs, clean=count)
        for key in ("ingest", "recover"):
            report[key + "_seconds"] = percentiles(
                [phases[f"{key}/{i}"]["seconds"] for i in range(args.batches)])
        storage(spark, root, phases, clean, args.file_rows, args.repeats)
    finally:
        spark.stop()
    log, = [p for p in logs.iterdir() if not p.name.startswith(".")]
    with log.open() as stream:
        read_metrics(stream, phases)
    report["elapsed_s"] = round(time.perf_counter() - start, 3)
    report["peak_rss_bytes"] = max(row["peak_rss_bytes"] for row in phases.values())
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=100_000)
    parser.add_argument("--batches", type=int, default=1)
    parser.add_argument("--repeats", type=int, default=1)
    parser.add_argument("--cores", type=int, default=2)
    parser.add_argument("--file-rows", type=int, default=250_000)
    parser.add_argument("--output", type=Path, default=Path("benchmark.json"))
    args = parser.parse_args()
    if min(args.batches, args.repeats, args.cores, args.file_rows) < 1 or args.rows < 100:
        parser.error("Use at least 100 rows and positive counts")
    with TemporaryDirectory(prefix="etl-bench-") as temp:
        report = run(args, Path(temp).resolve())
        args.output.write_text(json.dumps(report, indent=2) + "\n")
        print(args.output, report["elapsed_s"], "seconds")
