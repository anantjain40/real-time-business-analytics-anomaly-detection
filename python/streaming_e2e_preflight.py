import json
import sys

from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType
)


ROOT = Path(__file__).resolve().parents[1]

MANIFEST = (
    ROOT
    / "output"
    / "reports"
    / "streaming_preflight_current.json"
)

manifest = json.loads(
    MANIFEST.read_text(encoding="utf-8")
)

stage = sys.argv[1]

assert stage in {"stage1", "stage2"}

RUN_ID = manifest["run_id"]

TOPIC = manifest["topic"]

RUN_DIR = (
    ROOT / "output" / "preflight_streaming" / RUN_ID
)

RUN_DIR.mkdir(parents=True, exist_ok=True)

STATE_DIR = Path("/stream-state") / "preflight" / RUN_ID
STATE_DIR.mkdir(parents=True, exist_ok=True)
CHECKPOINT = STATE_DIR / "checkpoint"

PARQUET = STATE_DIR / "parquet"

REPORT = RUN_DIR / f"{stage}_report.json"

assert not REPORT.exists(), (
    f"{stage} already completed. "
    "Do not rerun blindly."
)

if stage == "stage1":

    assert not manifest["control_records"]
    assert not CHECKPOINT.exists()

else:

    assert len(manifest["control_records"]) == 1
    assert CHECKPOINT.exists()


print("\n===== END-TO-END SPARK STREAMING QA =====")

print("Stage:", stage)
print("Run ID:", RUN_ID)
print("Topic:", TOPIC)


spark = (
    SparkSession.builder
    .appName("Project15StreamingPreflight")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

query = None

try:

    # ==========================================
    # 1. Define JSON event schema
    # ==========================================

    schema = StructType([
        StructField("run_id", StringType()),
        StructField("event_id", StringType()),
        StructField("event_timestamp", StringType()),
        StructField("region", StringType()),
        StructField("revenue", LongType()),
        StructField("event_type", StringType())
    ])

    print("\n01. Event schema defined | PASS")


    # ==========================================
    # 2. Connect actual Kafka streaming source
    # ==========================================

    raw = (
        spark.readStream
        .format("kafka")
        .option(
            "kafka.bootstrap.servers",
            "kafka:29092"
        )
        .option("subscribe", TOPIC)
        .option(
            "startingOffsets",
            json.dumps(manifest["starting_offsets"])
        )
        .option("failOnDataLoss", "true")
        .load()
    )

    assert raw.isStreaming

    print("02. Kafka streaming source | PASS")


    # ==========================================
    # 3. Decode JSON and parse timestamps
    # ==========================================

    parsed = (
        raw.select(
            F.from_json(
                F.col("value").cast("string"),
                schema
            ).alias("event")
        )
        .select("event.*")
        .filter(F.col("run_id") == RUN_ID)
        .withColumn(
            "event_time",
            F.to_timestamp("event_timestamp")
        )
        .filter(
            F.col("event_time").isNotNull()
            & F.col("revenue").isNotNull()
            & F.col("region").isNotNull()
        )
    )

    assert parsed.isStreaming

    parsed.printSchema()

    print("03. JSON parsing transformation | READY")


    # ==========================================
    # 4. Event-time window aggregation
    # ==========================================

    aggregated = (
        parsed
        .withWatermark("event_time", "2 minutes")
        .groupBy(
            F.window(
                F.col("event_time"),
                "5 minutes"
            ),
            "region",
            "event_type"
        )
        .agg(
            F.count("*").alias("event_count"),
            F.sum("revenue").alias("total_revenue"),
            F.avg("revenue").alias("average_revenue")
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "region",
            "event_type",
            "event_count",
            "total_revenue",
            "average_revenue"
        )
    )

    assert aggregated.isStreaming

    print("04. Streaming aggregation defined | READY")


    # ==========================================
    # 5. Execute actual streaming query
    # ==========================================

    query = (
        aggregated.writeStream
        .format("parquet")
        .outputMode("append")
        .option(
            "checkpointLocation",
            str(CHECKPOINT)
        )
        .trigger(availableNow=True)
        .start(str(PARQUET))
    )

    print("\n05. Actual streaming query started")

    print("Query ID:", query.id)
    print("Run ID:", query.runId)

    terminated = query.awaitTermination(180)

    if not terminated:

        query.stop()

        raise TimeoutError(
            "Streaming query exceeded 180 seconds."
        )

    progress = query.recentProgress

    input_rows = sum(
        item["numInputRows"]
        for item in progress
    )

    print("\n06. Actual micro-batch evidence")

    for item in progress:

        print(
            "Batch:",
            item["batchId"],
            "| Input rows:",
            item["numInputRows"],
            "| Watermark:",
            item.get("eventTime", {}).get(
                "watermark", "N/A"
            )
        )

    expected_input = 4 if stage == "stage1" else 1

    assert input_rows == expected_input, (
        f"Expected {expected_input} input rows, "
        f"observed {input_rows}"
    )

    print("Kafka streaming event ingestion | PASS")

    assert CHECKPOINT.exists()
    assert (CHECKPOINT / "offsets").exists()
    assert (CHECKPOINT / "commits").exists()
    assert (CHECKPOINT / "state").exists()

    assert any(
        p.name.isdigit()
        for p in (CHECKPOINT / "commits").iterdir()
    )

    print("Checkpoint persistence | PASS")


    # ==========================================
    # 6. Verify checkpoint recovery and output
    # ==========================================

    output_rows = []

    if stage == "stage2":

        previous = json.loads(
            (RUN_DIR / "stage1_report.json")
            .read_text(encoding="utf-8")
        )

        assert str(query.id) == previous["query_id"]

        assert str(query.runId) != previous["query_run_id"]

        print("Checkpoint query identity | PASS")
        print("New execution identity | PASS")

        result = spark.read.parquet(str(PARQUET))

        result.show(truncate=False)

        rows = result.collect()

        assert len(rows) == 2

        actual = {
            row["region"]: (
                row["event_count"],
                row["total_revenue"],
                row["average_revenue"]
            )
            for row in rows
        }

        expected = {
            "North": (2, 400, 200.0),
            "South": (2, 600, 300.0)
        }

        assert actual == expected

        assert all(
            row["event_type"] == "sale"
            for row in rows
        )

        assert sum(
            row["event_count"] for row in rows
        ) == 4

        assert sum(
            row["total_revenue"] for row in rows
        ) == 1000

        output_rows = [
            row.asDict(recursive=True)
            for row in rows
        ]

        print("Finalized window aggregation | PASS")
        from shutil import copyfile
        from urllib.parse import urlparse, unquote

        export_dir = RUN_DIR / "parquet"

        export_dir.mkdir(
            parents=True,
            exist_ok=False
        )

        files = [
            Path(unquote(urlparse(uri).path))
            for uri in result.inputFiles()
        ]

        assert files, "No committed Parquet files found."

        for file in files:

            assert file.is_file()
            assert file.suffix == ".parquet"
            assert file.parent.resolve() == PARQUET.resolve()

            destination = export_dir / file.name

            copyfile(file, destination)

            assert destination.stat().st_size == file.stat().st_size

        print("Exported Parquet files:", len(files))
        print("Windows Parquet export | PASS")

        print("Parquet output reconciliation | PASS")

    else:

        print(
            "Stage 1 complete: aggregation state "
            "persisted for subsequent watermark advancement."
        )


    # ==========================================
    # 7. Persist actual technical QA evidence
    # ==========================================

    report = {
        "stage": stage,
        "run_id": RUN_ID,
        "query_id": str(query.id),
        "query_run_id": str(query.runId),
        "spark_version": spark.version,
        "streaming_source": True,
        "input_rows": input_rows,
        "expected_input_rows": expected_input,
        "checkpoint": str(CHECKPOINT),
        "parquet": str(PARQUET),
        "progress": progress,
        "output_rows": output_rows,
        "status": "PASS"
    }

    REPORT.write_text(
        json.dumps(report, indent=2, default=str),
        encoding="utf-8"
    )

    print("\nQA report:", REPORT)
    print("\n===== STREAMING PREFLIGHT:", stage, "PASS =====")

finally:

    if query is not None and query.isActive:
        query.stop()

    spark.stop()

    print("Spark resources released.")