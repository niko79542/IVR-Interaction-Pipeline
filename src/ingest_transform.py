import argparse
from functools import reduce
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

EXPECTED_TOP_LEVEL_COLS = {
    "session_id",
    "event_id",
    "channel",
    "event_type",
    "duration_sec",
    "event_ts",
    "payload",
}
VALID_CHANNELS = ["ivr", "voice_agent", "chat", "api"]
VALID_EVENT_TYPES = [
    "SESSION_START",
    "MENU_SELECT",
    "TRANSFER",
    "API_LOOKUP",
    "SESSION_END",
]

PAYLOAD_SCHEMA = StructType([
    StructField("queue_id", StringType(), True),
    StructField("region", StringType(), True),
    StructField("intent", StringType(), True),
    StructField("ivr_node", StringType(), True),
    StructField("dtmf_digits", StringType(), True),
    StructField("bot_confidence", DoubleType(), True),
    StructField("http_status", IntegerType(), True),
    StructField("reprocessed", BooleanType(), True),
])


def build_spark(app_name: str = "ivr-event-pipeline") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def validate_events(raw_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    # A replay subset may be missing an entire column omitted by Spark JSON.
    for name in sorted(EXPECTED_TOP_LEVEL_COLS.difference(raw_df.columns)):
        raw_df = raw_df.withColumn(name, F.lit(None).cast("string"))

    raw_with_meta = raw_df.withColumn(
        "raw_json", F.to_json(F.struct(*[F.col(c) for c in raw_df.columns]))
    )

    extra_cols = [c for c in raw_df.columns if c not in EXPECTED_TOP_LEVEL_COLS]
    if extra_cols:
        has_extra_cols_expr = reduce(
            lambda acc, c: acc | F.col(c).isNotNull(),
            extra_cols[1:],
            F.col(extra_cols[0]).isNotNull(),
        )
    else:
        has_extra_cols_expr = F.lit(False)

    # Spark infers a struct when all payloads are objects, a string for mixed batches.
    payload_str = (
        F.to_json("payload")
        if isinstance(raw_df.schema["payload"].dataType, StructType)
        else F.col("payload").cast("string")
    )
    parsed_payload = F.from_json(payload_str, PAYLOAD_SCHEMA)
    payload_valid = (
        F.col("payload").isNotNull()
        & F.trim(payload_str).startswith("{")
        & parsed_payload.isNotNull()
    )

    duration_str = F.col("duration_sec").cast("string")
    parsed_ts = F.try_to_timestamp("event_ts")
    parsed_duration = F.expr("try_cast(duration_sec as double)")

    reasons = [
        F.when(
            F.col("event_id").isNull() | (F.trim(F.col("event_id").cast("string")) == ""),
            F.lit("missing_event_id"),
        ),
        F.when(
            F.col("session_id").isNull() | (F.trim(F.col("session_id").cast("string")) == ""),
            F.lit("missing_session_id"),
        ),
        F.when(F.col("channel").isNull() | ~F.col("channel").isin(VALID_CHANNELS), F.lit("invalid_channel")),
        F.when(
            F.col("event_type").isNull() | ~F.col("event_type").isin(VALID_EVENT_TYPES),
            F.lit("invalid_event_type"),
        ),
        F.when(parsed_ts.isNull(), F.lit("invalid_event_ts")),
        F.when(
            duration_str.isNull()
            | (F.trim(duration_str) == "")
            | parsed_duration.isNull()
            | (parsed_duration < 0),
            F.lit("invalid_duration_sec"),
        ),
        F.when(~payload_valid, F.lit("schema_drift_payload")),
        F.when(has_extra_cols_expr, F.lit("schema_drift_extra_field")),
    ]

    # concat_ws automatically skips NULLs and returns "" when all reasons are NULL
    dlq_reason_col = F.concat_ws(",", *reasons)

    validated = (
        raw_with_meta.withColumn("parsed_duration_sec", parsed_duration)
        .withColumn("parsed_event_ts", parsed_ts)
        .withColumn("parsed_payload", parsed_payload)
        .withColumn("dlq_reason", dlq_reason_col)
    )

    dlq_df = (
        validated.filter(F.col("dlq_reason") != "")
        .select(
            F.col("event_id").cast("string").alias("event_id"),
            F.col("session_id").cast("string").alias("session_id"),
            F.col("dlq_reason"),
            F.col("raw_json"),
        )
    )

    clean_candidates = validated.filter(F.col("dlq_reason") == "").select(
        F.col("session_id").cast("string").alias("session_id"),
        F.col("event_id").cast("string").alias("event_id"),
        F.col("channel").cast("string").alias("channel"),
        F.col("event_type").cast("string").alias("event_type"),
        F.round(parsed_duration, 2).alias("duration_sec"),
        parsed_ts.alias("event_ts"),
        F.to_date(parsed_ts).alias("event_date"),
        F.col("parsed_payload").alias("payload"),
    )

    return clean_candidates, dlq_df


def deduplicate_events(clean_candidates: DataFrame, *, prefer_existing: bool = False) -> DataFrame:
    dedupe_window = Window.partitionBy("event_id").orderBy(
        # A valid correction can move the event time backwards.
        F.coalesce(F.col("payload.reprocessed"), F.lit(False)).desc(),
        F.col("event_ts").desc(),
        F.col("duration_sec").desc(),
        F.col("session_id").asc(),
        F.col("channel").asc(),
        F.col("event_type").asc(),
        F.to_json("payload").asc(),
        *([F.col("_existing").desc()] if prefer_existing else []),
    )

    return (
        clean_candidates.withColumn("rn", F.row_number().over(dedupe_window))
        .filter(F.col("rn") == 1)
        .drop("rn")
    )


def publish_outputs(clean: Path, incoming: DataFrame, dlq: Path, pending: DataFrame) -> None:
    """Stage local replacements before moving any live files. Requires one writer."""
    spark = incoming.sparkSession
    with TemporaryDirectory(dir=clean.parent) as temp:
        stage = Path(temp)
        staged_clean = stage / clean.name
        staged_dlq = stage / dlq.name
        replacements = []
        if not clean.exists() or not any(clean.glob("event_date=*")):
            # Initial load or one-time migration from the original flat layout.
            combined = incoming
            if clean.exists():
                combined = spark.read.parquet(str(clean)).unionByName(incoming)
            winners = deduplicate_events(combined)
            if winners.isEmpty():
                # Spark needs a file carrying the schema for an empty table.
                winners.write.parquet(str(staged_clean))
            else:
                winners.write.partitionBy("event_date").parquet(str(staged_clean))
            replacements.append((clean, staged_clean))
        else:
            existing = spark.read.parquet(str(clean))
            # Search across dates because a correction can move an event.
            matches = existing.join(incoming.select("event_id"), "event_id", "left_semi")
            ranked = deduplicate_events(
                matches.withColumn("_existing", F.lit(True)).unionByName(
                    incoming.withColumn("_existing", F.lit(False))
                ),
                prefer_existing=True,
            )
            changes = ranked.filter(~F.col("_existing")).drop("_existing").persist()
            try:
                changed_ids = changes.select("event_id")
                old = matches.join(changed_ids, "event_id", "left_semi")
                dates = changes.select("event_date").union(old.select("event_date"))
                affected = [r.event_date for r in dates.distinct().collect()]
                if affected:
                    keep = existing.filter(F.col("event_date").isin(affected)).join(
                        changed_ids, "event_id", "left_anti"
                    )
                    keep.unionByName(changes).write.partitionBy("event_date").parquet(str(staged_clean))
                    for day in affected:
                        name = f"event_date={day}"
                        # A missing staged date means its last event moved away.
                        replacements.append((clean / name, staged_clean / name))
            finally:
                changes.unpersist()

        pending.write.json(str(staged_dlq))
        replacements.append((dlq, staged_dlq))
        # Roll back completed moves in reverse order on a publication error.
        backups = clean.parent / ".etl-backups"
        backups.mkdir()
        undo = []
        try:
            for target, source in replacements:
                if target.exists():
                    backup = backups / target.name
                    target.rename(backup)
                    undo.append((backup, target))
                if source.exists():
                    source.rename(target)
                    undo.append((target, source))
        except BaseException:
            for current, previous in reversed(undo):
                current.rename(previous)
            backups.rmdir()
            raise
        backups.rename(stage / "previous")


def run_pipeline(input_jsonl: Path, output_dir: Path) -> None:
    if not input_jsonl.exists():
        raise FileNotFoundError(f"Input file not found: {input_jsonl}")

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    raw_df = spark.read.json(str(input_jsonl))
    clean_candidates, dlq_df = validate_events(raw_df)
    output_dir.mkdir(parents=True, exist_ok=True)
    valid_out = output_dir / "clean_events_parquet"
    dlq_out = output_dir / "dlq_events_jsonl"
    if dlq_out.exists():
        previous = spark.read.schema(dlq_df.schema).json(str(dlq_out))
        # Retain unrelated failures and avoid adding a second copy on retry.
        dlq_df = previous.unionByName(dlq_df.exceptAll(previous))
    publish_outputs(valid_out, clean_candidates, dlq_out, dlq_df)
    deduped_df = spark.read.parquet(str(valid_out))
    dlq_df = spark.read.text(str(dlq_out))
    clean_count = deduped_df.count()
    dlq_count = dlq_df.count()
    total_dur = (
        deduped_df.agg(F.round(F.sum("duration_sec"), 2).alias("s")).first()["s"] or 0.0
    )
    unique_sessions = deduped_df.select("session_id").distinct().count()

    print(f"Clean deduplicated events: {clean_count}")
    print(f"DLQ quarantined records:   {dlq_count}")
    print(f"Unique sessions:           {unique_sessions}")
    print(f"Total duration_sec:        {total_dur}")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Validate, quarantine to DLQ, and deduplicate IVR events."
    )
    parser.add_argument(
        "--input", type=Path, required=True, help="Path to input events.jsonl"
    )
    parser.add_argument(
        "--out-dir", type=Path, default=Path("data/output_01"), help="Output directory"
    )
    args = parser.parse_args()
    run_pipeline(args.input, args.out_dir)


if __name__ == "__main__":
    main()