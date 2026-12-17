from pathlib import Path
import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    session = (
        SparkSession.builder.appName("ivr-pipeline-tests")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    return session


@pytest.fixture
def batch_0d1_paths() -> tuple[Path, Path]:
    base = Path(__file__).resolve().parent.parent
    return (
        base / "data" / "batch_0D1" / "events.jsonl",
        base / "data" / "batch_0D1" / "ground_truth.json",
    )