import json

from benchmarks.run import percentiles, read_metrics


def test_nearest_rank():
    assert percentiles(range(100, 0, -1)) == {"p50": 50, "p95": 95, "p99": 99}
    assert percentiles([7]) == {"p50": 7, "p95": 7, "p99": 7}


def test_metrics_attribute_reused_stage_to_original_job():
    events = [
        {"Event": "SparkListenerJobStart", "Stage IDs": [1],
         "Properties": {"spark.jobGroup.id": "ingest"}},
        {"Event": "SparkListenerJobStart", "Stage IDs": [1, 2], "Properties": {}},
        {"Event": "SparkListenerTaskEnd", "Stage ID": 1, "Task Metrics": {
            "Input Metrics": {"Bytes Read": 100},
            "Shuffle Write Metrics": {"Shuffle Bytes Written": 50},
            "Disk Bytes Spilled": 12, "Memory Bytes Spilled": 24,
        }},
        {"Event": "SparkListenerStageCompleted", "Stage Info": {
            "Stage ID": 1, "Submission Time": 10, "Completion Time": 35,
        }},
    ]
    row = dict(input_bytes=0, shuffle_write_bytes=0, disk_spill_bytes=0, memory_spill_bytes=0)
    read_metrics(map(json.dumps, events), {"ingest": row})
    assert row == dict(input_bytes=100, shuffle_write_bytes=50, disk_spill_bytes=12,
                       memory_spill_bytes=24, stages=1, stage_ms=percentiles([25]))
