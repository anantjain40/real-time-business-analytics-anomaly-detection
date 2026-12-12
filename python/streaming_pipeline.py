import argparse
import hashlib
import json
import shutil
import time
import uuid

from pathlib import Path
from datetime import datetime, timezone
from collections import defaultdict, Counter
from urllib.parse import urlparse, unquote

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


ROOT = Path(__file__).resolve().parents[1]

OUTPUT = ROOT / "output"
REPORTS = OUTPUT / "reports"

STATE_ROOT = Path("/stream-state/business")

DEFAULT_RUN_ID = (
    "df7d725150a94194a26ecd57c4e85771"
)


def sha256(path):

    return hashlib.sha256(
        path.read_bytes()
    ).hexdigest()


def read_json(path):

    return json.loads(
        path.read_text(encoding="utf-8-sig")
    )


def save_json(path, data):

    path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    temporary = path.with_name(
        path.name + ".tmp"
    )

    temporary.write_text(
        json.dumps(data, indent=2, default=str),
        encoding="utf-8"
    )

    temporary.replace(path)


def utc_now():

    return datetime.now(
        timezone.utc
    ).isoformat()


def local_file(uri):

    parsed = urlparse(uri)

    assert parsed.scheme in ("file", "")

    return Path(
        unquote(parsed.path)
    )


def verify_environment():

    manifest = read_json(
        OUTPUT / "dependency_manifest.json"
    )

    environment = read_json(
        OUTPUT / "environment_qa_report.json"
    )

    phase2 = read_json(
        OUTPUT / "phase2_completion_report.json"
    )

    assert environment["overall_status"] == "PASS"

    assert phase2["overall_status"] == "PASS"

    assert sha256(
        OUTPUT / "dependency_manifest.json"
    ) == environment[
        "dependency_manifest_sha256"
    ]

    assert sha256(
        ROOT / "compose.yaml"
    ) == manifest[
        "linux_runtime"
    ]["compose_sha256"]

    assert sha256(
        ROOT / "data/sales_transactions.csv"
    ) == phase2["source_sha256"]

    assert sha256(
        ROOT / "requirements.txt"
    ) == manifest[
        "windows_python"
    ]["requirements_sha256"]

    assert sha256(
        ROOT / "requirements-lock.txt"
    ) == manifest[
        "windows_python"
    ]["requirements_lock_sha256"]

    print("Frozen environment and source | PASS")


def build_bronze_stream(
    spark,
    starting_offsets,
    max_offsets
):

    topic = "sales-events"

    partitions = sorted(
        int(p)
        for p in starting_offsets[topic]
    )

    stream = (
        spark.readStream
        .format("kafka")
        .option(
            "kafka.bootstrap.servers",
            "kafka:29092"
        )
        .option(
            "assign",
            json.dumps({
                topic: partitions
            })
        )
        .option(
            "startingOffsets",
            json.dumps(starting_offsets)
        )
        .option(
            "maxOffsetsPerTrigger",
            max_offsets
        )
        .option(
            "failOnDataLoss",
            "true"
        )
        .load()
    )

    bronze = stream.select(
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),

        F.col("timestamp").alias(
            "kafka_timestamp"
        ),

        F.col("timestampType").alias(
            "kafka_timestamp_type"
        ),

        F.col("key").alias(
            "message_key"
        ),

        F.col("value").alias(
            "raw_value"
        ),

        F.col("value").cast("string").alias(
            "raw_json"
        ),

        F.sha2("value", 256).alias(
            "payload_sha256"
        ),

        F.current_timestamp().alias(
            "ingested_at_utc"
        )
    )

    assert bronze.isStreaming

    return bronze


def export_snapshot(
    frame,
    destination
):

    assert not destination.exists()

    staging = destination.parent / (
        destination.name
        + ".staging-"
        + uuid.uuid4().hex
    )

    staging.mkdir(
        parents=True,
        exist_ok=False
    )

    files = sorted(
        frame.inputFiles()
    )

    assert files

    exported = {}

    for uri in files:

        source = local_file(uri)

        assert source.is_file()
        assert source.suffix == ".parquet"

        target = staging / source.name

        assert not target.exists()

        shutil.copyfile(source, target)

        fingerprint = sha256(target)

        assert fingerprint == sha256(source)

        exported[target.name] = fingerprint

    # Publish only after all files are copied
    # and verified.

    staging.rename(destination)

    return exported


def run_bronze(args):

    print("\n===== BRONZE STRUCTURED STREAMING =====")

    verify_environment()

    assert args.max_offsets > 0

    run_id = args.run_id

    run_dir = (
        OUTPUT / "replays" / run_id
    )

    producer = read_json(
        run_dir / "producer_manifest.json"
    )

    consumer = read_json(
        run_dir / "consumer_qa.json"
    )

    assert producer["run_id"] == run_id
    assert consumer["run_id"] == run_id

    assert producer["status"] == "PASS"
    assert consumer["overall_status"] == "PASS"

    assert producer["topic"] == "sales-events"

    assert (
        producer["source_sha256"]
        == consumer["source_sha256"]
        == sha256(
            ROOT / "data/sales_transactions.csv"
        )
    )

    expected_count = producer["acknowledged"]

    assert expected_count == (
        consumer["verified_events"]
    )

    receipts = producer["receipts"]

    expected_positions = {
        (
            item["partition"],
            item["offset"]
        ): item
        for item in receipts
    }

    assert len(expected_positions) == expected_count

    offsets = defaultdict(list)

    for item in receipts:

        offsets[item["partition"]].append(
            item["offset"]
        )

    for values in offsets.values():

        assert sorted(values) == list(
            range(min(values), max(values) + 1)
        )

    starting_offsets = {
        "sales-events": {
            str(partition): min(values)
            for partition, values in offsets.items()
        }
    }

    expected_end_offsets = {
        "sales-events": {
            str(partition): max(values) + 1
            for partition, values in offsets.items()
        }
    }

    native_root = STATE_ROOT / run_id

    bronze_path = native_root / "bronze"

    checkpoint = (
        native_root / "checkpoints/bronze"
    )

    export_path = (
        ROOT / "lakehouse/bronze" / run_id
    )

    report_path = (
        REPORTS / f"bronze_{run_id}.json"
    )

    # This first implementation is a fresh run.
    # Existing state must not be overwritten.

    assert not native_root.exists(), (
        f"Existing native state: {native_root}"
    )

    assert not export_path.exists(), (
        f"Existing snapshot: {export_path}"
    )

    assert not report_path.exists()

    native_root.mkdir(
        parents=True,
        exist_ok=False
    )

    spark = (
        SparkSession.builder
        .appName("Project15BronzeStreaming")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    query = None

    try:

        assert spark.version == "4.0.4"

        assert spark.conf.get(
            "spark.sql.session.timeZone"
        ) == "UTC"

        bronze = build_bronze_stream(
            spark,
            starting_offsets,
            args.max_offsets
        )

        print("\n===== BRONZE STREAM SCHEMA =====")

        bronze.printSchema()

        print("\nStreaming DataFrame:", bronze.isStreaming)

        print("Starting offsets:", starting_offsets)

        print(
            "Expected ending offsets:",
            expected_end_offsets
        )

        print("Native Bronze path:", bronze_path)
        print("Checkpoint:", checkpoint)

        started_at = utc_now()

        timer = time.monotonic()

        query = (
            bronze.writeStream
            .format("parquet")
            .outputMode("append")
            .option(
                "path",
                str(bronze_path)
            )
            .option(
                "checkpointLocation",
                str(checkpoint)
            )
            .trigger(availableNow=True)
            .queryName("project15_bronze")
            .start()
        )

        print("Streaming query ID:", query.id)

        terminated = query.awaitTermination(180)

        assert terminated, (
            "Bronze query exceeded 180 seconds"
        )

        assert not query.isActive

        elapsed = time.monotonic() - timer

        progress = [json.loads(batch.json) for batch in query.recentProgress]

        assert progress

        input_rows = sum(
            batch["numInputRows"]
            for batch in progress
        )

        assert input_rows == expected_count, (
            "Unexpected Kafka input population"
        )

        print("\n===== ACTUAL MICRO-BATCHES =====")

        for batch in progress:

            print(
                "Batch:", batch["batchId"],
                "| Input rows:", batch["numInputRows"],
                "| Duration ms:", batch["batchDuration"]
            )

        last_end_offsets = (
            progress[-1]["sources"][0]["endOffset"]
        )

        if isinstance(last_end_offsets, str):

            last_end_offsets = json.loads(
                last_end_offsets
            )

        assert last_end_offsets == expected_end_offsets

        assert (
            checkpoint / "metadata"
        ).is_file()

        commit_dir = checkpoint / "commits"

        commits = sorted(
            int(path.name)
            for path in commit_dir.iterdir()
            if path.name.isdigit()
        )

        assert commits

        assert (
            bronze_path / "_spark_metadata"
        ).is_dir()

        print("\nStreaming execution | PASS")
        print("Input population reconciliation | PASS")
        print("Checkpoint commits | PASS")
        print("Parquet sink metadata | PASS")


        # Read committed output independently
        # from the completed streaming query.

        result = spark.read.parquet(
            str(bronze_path)
        )

        records = result.collect()

        assert len(records) == expected_count

        actual_positions = set()

        partition_counts = Counter()

        for record in records:

            position = (
                record["partition"],
                record["offset"]
            )

            assert position not in actual_positions

            actual_positions.add(position)

            receipt = expected_positions[position]

            payload = bytes(
                record["raw_value"]
            )

            fingerprint = hashlib.sha256(
                payload
            ).hexdigest()

            assert (
                fingerprint
                == receipt["payload_sha256"]
                == record["payload_sha256"]
            ), (
                "Payload hash mismatch",
                position,
                fingerprint,
                record["payload_sha256"],
                receipt["payload_sha256"]
            )

            assert bytes(
                record["message_key"]
            ).decode("utf-8") == receipt["order_id"]

            assert record["topic"] == producer["topic"]

            assert record["kafka_timestamp"] is not None

            assert record["ingested_at_utc"] is not None

            assert payload.decode("utf-8") == (
                record["raw_json"]
            )

            partition_counts[
                record["partition"]
            ] += 1

        assert actual_positions == set(
            expected_positions
        )

        print("Committed Bronze rows | PASS")
        print("Exact Kafka positions | PASS")
        print("Original payload preservation | PASS")
        print("Message keys and metadata | PASS")

        print("\n===== BRONZE SAMPLE =====")

        result.select(
            "topic",
            "partition",
            "offset",
            "kafka_timestamp",
            "ingested_at_utc"
        ).orderBy(
            "partition", "offset"
        ).show(5, truncate=False)


        # Export committed Parquet files.
        # Hadoop does not write directly to NTFS.

        exported = export_snapshot(
            result,
            export_path
        )

        assert len(exported) > 0

        print("Committed Parquet export | PASS")

        report = {
            "project": 15,
            "phase": 3,
            "layer": "bronze",
            "run_id": run_id,
            "started_at_utc": started_at,
            "completed_at_utc": utc_now(),
            "spark_version": spark.version,
            "source_topic": producer["topic"],
            "source_sha256": producer["source_sha256"],
            "streaming_source": True,
            "trigger": "availableNow",
            "max_offsets_per_trigger": args.max_offsets,
            "query_id": str(query.id),
            "query_run_id": str(query.runId),
            "starting_offsets": starting_offsets,
            "ending_offsets_exclusive": last_end_offsets,
            "input_rows": input_rows,
            "bronze_rows": len(records),
            "unique_kafka_positions": len(
                actual_positions
            ),
            "partition_counts": dict(partition_counts),
            "micro_batch_count": len(progress),
            "progress": progress,
            "checkpoint_commits": commits,
            "checkpoint_path": str(checkpoint),
            "native_bronze_path": str(bronze_path),
            "snapshot_path": str(
                export_path.relative_to(ROOT)
            ),
            "snapshot_files_sha256": exported,
            "streaming_elapsed_seconds": elapsed,
            "observed_catchup_events_per_second": (
                input_rows / elapsed
            ),
            "payload_reconciliation": True,
            "offset_reconciliation": True,
            "metadata_reconciliation": True,
            "overall_status": "PASS"
        }

        save_json(report_path, report)

        print("\n===== BRONZE STREAMING SUMMARY =====")

        print("Run ID:", run_id)
        print("Kafka input rows:", input_rows)
        print("Committed Bronze rows:", len(records))
        print("Partition counts:", dict(partition_counts))
        print("Micro-batches:", len(progress))
        print("Checkpoint commits:", commits)
        print("Exported Parquet files:", len(exported))

        print(
            "Streaming duration:",
            round(elapsed, 3),
            "seconds"
        )

        print(
            "Catch-up processing rate:",
            round(input_rows / elapsed, 3),
            "events/second"
        )

        print("Report:", report_path)

        print("\n===== BRONZE STREAMING: PASS =====")

    finally:

        if query is not None and query.isActive:

            query.stop()

        spark.stop()

        print("Spark resources released.")


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--stage",
        choices=["bronze"],
        default="bronze"
    )

    parser.add_argument(
        "--run-id",
        default=DEFAULT_RUN_ID
    )

    parser.add_argument(
        "--max-offsets",
        type=int,
        default=40
    )

    args = parser.parse_args()

    if args.stage == "bronze":

        run_bronze(args)


if __name__ == "__main__":
    main()