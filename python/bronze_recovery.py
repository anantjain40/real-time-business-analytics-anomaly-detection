import json
import re
import hashlib

from pathlib import Path
from collections import Counter, defaultdict

from pyspark.sql import SparkSession

from streaming_pipeline import (
    verify_environment,
    export_snapshot,
    read_json,
    save_json,
    sha256,
    utc_now
)


ROOT = Path(__file__).resolve().parents[1]

OUTPUT = ROOT / "output"
REPORTS = OUTPUT / "reports"

RUN_ID = "df7d725150a94194a26ecd57c4e85771"

RUN_DIR = OUTPUT / "replays" / RUN_ID

NATIVE_ROOT = (
    Path("/stream-state/business") / RUN_ID
)

BRONZE = NATIVE_ROOT / "bronze"

CHECKPOINT = NATIVE_ROOT / "checkpoints/bronze"

SNAPSHOT = ROOT / "lakehouse/bronze" / RUN_ID

REPORT = REPORTS / f"bronze_{RUN_ID}.json"

LOG = REPORTS / "bronze_streaming.log"

CHECKS = {}


def check(name, condition):

    status = "PASS" if bool(condition) else "FAIL"

    CHECKS[name] = status

    print(
        f"{len(CHECKS):02d}. "
        f"{name:<53} | {status}"
    )

    assert condition, name


def main():

    print("\n===== BRONZE COMMITTED OUTPUT RECOVERY =====")

    verify_environment()

    producer = read_json(
        RUN_DIR / "producer_manifest.json"
    )

    consumer = read_json(
        RUN_DIR / "consumer_qa.json"
    )

    check(
        "Original replay evidence",
        producer["status"] == "PASS"
        and consumer["overall_status"] == "PASS"
        and producer["run_id"] == RUN_ID
        and consumer["run_id"] == RUN_ID
    )

    check(
        "Native Bronze directory exists",
        BRONZE.is_dir()
    )

    check(
        "Original checkpoint exists",
        CHECKPOINT.is_dir()
    )

    check(
        "Parquet sink metadata exists",
        (BRONZE / "_spark_metadata").is_dir()
    )

    check(
        "Original checkpoint metadata exists",
        (CHECKPOINT / "metadata").is_file()
    )

    check(
        "No existing snapshot or report overwritten",
        not SNAPSHOT.exists()
        and not REPORT.exists()
    )


    # 1. Read actual execution evidence.

    log_text = LOG.read_text(
        encoding="utf-8",
        errors="replace"
    )

    matches = re.findall(
        r"Batch:\s*(\d+)\s*"
        r"\|\s*Input rows:\s*(\d+)\s*"
        r"\|\s*Duration ms:\s*(\d+)",
        log_text
    )

    progress = [
        {
            "batchId": int(batch),
            "numInputRows": int(rows),
            "batchDuration": int(duration)
        }
        for batch, rows, duration in matches
    ]

    check(
        "Original micro-batch evidence recovered",
        [p["batchId"] for p in progress] == [0, 1, 2]
    )

    check(
        "Original micro-batch input counts",
        [p["numInputRows"] for p in progress]
        == [39, 39, 22]
    )

    input_rows = sum(
        p["numInputRows"]
        for p in progress
    )

    check(
        "Original 100 streaming input records",
        input_rows == producer["acknowledged"] == 100
    )

    query_ids = re.findall(
        r"Streaming query ID:\s*([a-f0-9-]+)",
        log_text
    )

    check(
        "Original streaming query identity recovered",
        len(query_ids) == 1
    )

    query_id = query_ids[0]

    checkpoint_metadata = read_json(
        CHECKPOINT / "metadata"
    )

    check(
        "Checkpoint query identity reconciliation",
        checkpoint_metadata["id"] == query_id
    )


    # 2. Verify actual committed micro-batches.

    commits = sorted(
        int(path.name)
        for path in (CHECKPOINT / "commits").iterdir()
        if path.name.isdigit()
    )

    print("Actual committed batches:", commits)

    check(
        "All three original batches committed",
        commits == [0, 1, 2]
    )

    offset_batches = sorted(
        int(path.name)
        for path in (CHECKPOINT / "offsets").iterdir()
        if path.name.isdigit()
    )

    check(
        "All committed offset logs exist",
        offset_batches == commits
    )


    # 3. Establish expected offset ranges.

    receipts = {
        (item["partition"], item["offset"]): item
        for item in producer["receipts"]
    }

    offsets = defaultdict(list)

    for partition, offset in receipts:

        offsets[partition].append(offset)

    expected_start = {
        "sales-events": {
            str(partition): min(values)
            for partition, values in offsets.items()
        }
    }

    expected_end = {
        "sales-events": {
            str(partition): max(values) + 1
            for partition, values in offsets.items()
        }
    }


    # 4. Read actual committed end offsets.
    # Spark 4.0.4 checkpoint offset log format.

    last_offset_file = (
        CHECKPOINT / "offsets" / str(commits[-1])
    )

    offset_lines = (
        last_offset_file
        .read_text(encoding="utf-8")
        .splitlines()
    )

    check(
        "Checkpoint offset log format",
        len(offset_lines) == 3
        and offset_lines[0] == "v1"
    )

    actual_end = json.loads(offset_lines[2])

    print("Committed ending offsets:", actual_end)

    check(
        "Actual committed ending offsets reconcile",
        actual_end == expected_end
    )


    # 5. Read committed native Parquet.

    spark = (
        SparkSession.builder
        .appName("Project15BronzeRecovery")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        check(
            "Frozen Spark runtime",
            spark.version == "4.0.4"
        )

        check(
            "UTC Spark session",
            spark.conf.get(
                "spark.sql.session.timeZone"
            ) == "UTC"
        )

        result = spark.read.parquet(str(BRONZE))

        records = result.collect()

        check(
            "Committed Bronze record count",
            len(records) == 100
        )

        expected_columns = {
            "topic",
            "partition",
            "offset",
            "kafka_timestamp",
            "kafka_timestamp_type",
            "message_key",
            "raw_value",
            "raw_json",
            "payload_sha256",
            "ingested_at_utc"
        }

        check(
            "Complete Bronze schema",
            set(result.columns) == expected_columns
        )

        actual_positions = set()

        partition_counts = Counter()

        event_ids = set()

        for row in records:

            position = (
                row["partition"],
                row["offset"]
            )

            assert position not in actual_positions

            actual_positions.add(position)

            receipt = receipts[position]

            raw = bytes(row["raw_value"])

            fingerprint = hashlib.sha256(
                raw
            ).hexdigest()

            assert (
                fingerprint
                == row["payload_sha256"]
                == receipt["payload_sha256"]
            ), (
                "Payload hash mismatch",
                position,
                fingerprint,
                row["payload_sha256"],
                receipt["payload_sha256"]
            )

            assert row["topic"] == "sales-events"

            assert raw.decode("utf-8") == row["raw_json"]

            event = json.loads(raw)

            assert event["event_id"] == receipt["event_id"]

            assert event["order_id"] == receipt["order_id"]

            assert event["replay_run_id"] == RUN_ID

            assert bytes(
                row["message_key"]
            ).decode("utf-8") == event["order_id"]

            assert row["kafka_timestamp"] is not None

            assert row["ingested_at_utc"] is not None

            partition_counts[row["partition"]] += 1

            event_ids.add(event["event_id"])

        check(
            "All original Kafka payload hashes reconcile",
            len(actual_positions) == 100
        )

        check(
            "Exact acknowledged Kafka positions",
            actual_positions == set(receipts)
        )

        check(
            "Unique business events",
            len(event_ids) == 100
        )

        check(
            "Kafka message keys and metadata",
            len(records) == 100
        )

        check(
            "Exact partition distribution",
            dict(partition_counts) == {0: 47, 1: 53}
        )


        # 6. Export verified committed files.

        exported = export_snapshot(
            result,
            SNAPSHOT
        )

        check(
            "Committed Parquet snapshot exported",
            len(exported) > 0
        )

        check(
            "Exported snapshot fingerprints",
            all(
                sha256(SNAPSHOT / name) == fingerprint
                for name, fingerprint in exported.items()
            )
        )


        # 7. Generate missing Bronze report.

        batch_duration_ms = sum(
            p["batchDuration"]
            for p in progress
        )

        report = {
            "project": 15,
            "phase": 3,
            "layer": "bronze",
            "run_id": RUN_ID,
            "recovered_at_utc": utc_now(),
            "spark_version": spark.version,
            "source_topic": "sales-events",
            "source_sha256": producer["source_sha256"],
            "streaming_source": True,
            "trigger": "availableNow",
            "max_offsets_per_trigger": 40,
            "query_id": query_id,
            "query_run_id": None,
            "starting_offsets": expected_start,
            "ending_offsets_exclusive": actual_end,
            "input_rows": input_rows,
            "bronze_rows": len(records),
            "unique_kafka_positions": len(
                actual_positions
            ),
            "partition_counts": dict(partition_counts),
            "micro_batch_count": len(progress),
            "progress": progress,
            "progress_source": (
                "Original Spark execution log"
            ),
            "checkpoint_commits": commits,
            "checkpoint_path": str(CHECKPOINT),
            "native_bronze_path": str(BRONZE),
            "snapshot_path": str(
                SNAPSHOT.relative_to(ROOT)
            ),
            "snapshot_files_sha256": exported,
            "sum_batch_duration_ms": batch_duration_ms,
            "streaming_elapsed_seconds": None,
            "observed_catchup_events_per_second": None,
            "payload_reconciliation": True,
            "offset_reconciliation": True,
            "metadata_reconciliation": True,
            "recovery": {
                "required": True,
                "failure": "JSONDecodeError in progress parsing",
                "strategy": (
                    "Verify and export existing committed output"
                ),
                "kafka_messages_republished": 0,
                "streaming_query_reexecuted": False,
                "checkpoint_deleted": False,
                "original_log_sha256": sha256(LOG),
                "limitations": (
                    "Original full progress JSON, query run ID "
                    "and wall-clock streaming duration "
                    "were not preserved before the error."
                )
            },
            "checks": CHECKS,
            "checks_passed": len(CHECKS),
            "checks_failed": 0,
            "overall_status": "PASS"
        }

        save_json(REPORT, report)

        print("\n===== BRONZE RECOVERY SUMMARY =====")

        print("Checks passed:", len(CHECKS))
        print("Checks failed: 0")
        print("Original Kafka input records:", input_rows)
        print("Recovered Bronze records:", len(records))
        print("Partition counts:", dict(partition_counts))
        print("Committed micro-batches:", commits)
        print("Exported Parquet files:", len(exported))
        print("Sum of batch durations (ms):", batch_duration_ms)
        print("Kafka events republished: 0")
        print("Streaming query rerun: NO")
        print("Checkpoint deleted: NO")
        print("Report:", REPORT)

        print("\n===== BRONZE RECOVERY: PASS =====")

    finally:

        spark.stop()

        print("Spark resources released.")


if __name__ == "__main__":
    main()