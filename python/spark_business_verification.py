import csv
import json
import hashlib

from pathlib import Path
from datetime import datetime, timezone
from decimal import Decimal
from collections import defaultdict

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType
)


ROOT = Path(__file__).resolve().parents[1]
OUTPUT = ROOT / "output"
REPORTS = OUTPUT / "reports"

SOURCE = ROOT / "data/sales_transactions.csv"

REPLAY_ID = "df7d725150a94194a26ecd57c4e85771"

RUN_DIR = OUTPUT / "replays" / REPLAY_ID

CHECKS = {}

MONEY_COLUMNS = [
    "unit_price_inr",
    "discount_amount_inr",
    "order_value_inr"
]

METRICS = [
    "valid_orders",
    "successful_orders",
    "failed_orders",
    "ordered_quantity",
    "total_order_value_paise",
    "successful_value_paise",
    "failed_value_paise"
]


def read_json(path):

    return json.loads(
        path.read_text(encoding="utf-8-sig")
    )


def save_json(path, data):

    path.write_text(
        json.dumps(data, indent=2, default=str),
        encoding="utf-8"
    )


def sha256(path):

    return hashlib.sha256(
        path.read_bytes()
    ).hexdigest()


def check(name, condition):

    status = "PASS" if bool(condition) else "FAIL"

    CHECKS[name] = status

    print(
        f"{len(CHECKS):02d}. "
        f"{name:<52} | {status}"
    )

    assert condition, name


def normalize(frame):

    result = frame.withColumn(
        "quantity",
        F.col("quantity").cast("long")
    )

    result = result.withColumn(
        "event_time",
        F.to_timestamp("event_timestamp")
    )

    mappings = {
        "unit_price_inr": "unit_price_paise",
        "discount_amount_inr": "discount_paise",
        "order_value_inr": "order_value_paise"
    }

    for original, target in mappings.items():

        result = result.withColumn(
            target,
            (
                F.col(original).cast("decimal(18,2)")
                * F.lit(100)
            ).cast("long")
        )

    return result


def calculate_sql(spark, table, dimension=None):

    dimension_sql = (
        f"{dimension}," if dimension else ""
    )

    group_sql = (
        f"GROUP BY {dimension}"
        if dimension else ""
    )

    query = f"""
        SELECT
            {dimension_sql}

            COUNT(*) AS valid_orders,

            COUNT(DISTINCT event_id)
                AS unique_event_ids,

            COUNT(DISTINCT order_id)
                AS unique_order_ids,

            SUM(
                CASE
                    WHEN payment_status = 'Successful'
                    THEN 1 ELSE 0
                END
            ) AS successful_orders,

            SUM(
                CASE
                    WHEN payment_status = 'Failed'
                    THEN 1 ELSE 0
                END
            ) AS failed_orders,

            SUM(quantity) AS ordered_quantity,

            SUM(order_value_paise)
                AS total_order_value_paise,

            SUM(
                CASE
                    WHEN payment_status = 'Successful'
                    THEN order_value_paise ELSE 0
                END
            ) AS successful_value_paise,

            SUM(
                CASE
                    WHEN payment_status = 'Failed'
                    THEN order_value_paise ELSE 0
                END
            ) AS failed_value_paise

        FROM {table}

        {group_sql}
    """

    return spark.sql(query)


def add_rates(record):

    result = dict(record)

    orders = result["valid_orders"]

    successful = result["successful_orders"]

    result["payment_success_rate_pct"] = (
        successful / orders * 100
        if orders else None
    )

    result["payment_failure_rate_pct"] = (
        result["failed_orders"] / orders * 100
        if orders else None
    )

    result["successful_value_inr"] = (
        result["successful_value_paise"] / 100
    )

    result["failed_value_inr"] = (
        result["failed_value_paise"] / 100
    )

    result["average_successful_order_value_inr"] = (
        result["successful_value_paise"]
        / (100 * successful)
        if successful else None
    )

    return result


def print_metrics(title, metrics):

    print(f"\n===== {title} =====")

    for name, value in metrics.items():

        if isinstance(value, float):

            print(f"{name:<45}: {value:,.2f}")

        else:

            print(f"{name:<45}: {value}")


def main():

    print("\n===== SPARK BUSINESS ANALYTICAL QA =====")

    # 1. Verify frozen source and environment.

    freeze = read_json(
        OUTPUT / "dataset_freeze_manifest.json"
    )

    baseline = read_json(
        REPORTS / "source_baseline_kpis.json"
    )

    manifest = read_json(
        OUTPUT / "dependency_manifest.json"
    )

    environment = read_json(
        OUTPUT / "environment_qa_report.json"
    )

    producer = read_json(
        RUN_DIR / "producer_manifest.json"
    )

    consumer = read_json(
        RUN_DIR / "consumer_qa.json"
    )

    check(
        "Frozen environment manifest",
        manifest["overall_status"] == "PASS"
        and environment["overall_status"] == "PASS"
        and sha256(OUTPUT / "dependency_manifest.json")
        == environment["dependency_manifest_sha256"]
    )

    check(
        "Frozen source dataset",
        freeze["overall_status"] == "PASS"
        and sha256(SOURCE) == freeze["source_sha256"]
    )

    check(
        "Frozen Docker Compose configuration",
        sha256(ROOT / "compose.yaml")
        == manifest["linux_runtime"]["compose_sha256"]
    )

    check(
        "Successful business replay evidence",
        producer["status"] == "PASS"
        and consumer["overall_status"] == "PASS"
        and producer["run_id"] == REPLAY_ID
        and consumer["run_id"] == REPLAY_ID
    )

    check(
        "Replay and source identity",
        producer["source_sha256"]
        == consumer["source_sha256"]
        == freeze["source_sha256"]
    )

    columns = freeze["columns"]

    spark = (
        SparkSession.builder
        .appName("Project15BusinessVerification")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    source = None
    replay = None
    raw = None

    try:

        check(
            "Spark runtime version",
            spark.version == "4.0.4"
        )

        check(
            "UTC Spark session",
            spark.conf.get(
                "spark.sql.session.timeZone"
            ) == "UTC"
        )

        # 2. Read complete frozen CSV.

        source_schema = StructType([
            StructField(name, StringType(), True)
            for name in columns
        ])

        original = (
            spark.read
            .option("header", "true")
            .option("mode", "FAILFAST")
            .option("enforceSchema", "false")
            .schema(source_schema)
            .csv(str(SOURCE))
        )

        check(
            "Explicit CSV schema",
            original.columns == columns
        )

        source = normalize(original).cache()

        check(
            "Complete Spark source record count",
            source.count() == 15000
        )

        print("\n===== SPARK DATAFRAME SCHEMA =====")

        source.printSchema()

        print("\n===== SPARK DATAFRAME SAMPLE =====")

        source.select(
            "event_id",
            "event_time",
            "region",
            "payment_status",
            "quantity",
            "order_value_paise"
        ).show(5, truncate=False)

        # 3. Verify numerical and timestamp transformations.

        invalid = source.filter(
            F.col("event_time").isNull()
            | F.col("quantity").isNull()
            | F.col("unit_price_paise").isNull()
            | F.col("discount_paise").isNull()
            | F.col("order_value_paise").isNull()
            | (F.col("quantity") <= 0)
            | (F.col("unit_price_paise") <= 0)
            | (F.col("discount_paise") < 0)
            | (F.col("order_value_paise") < 0)
            | (
                F.col("quantity")
                * F.col("unit_price_paise")
                - F.col("discount_paise")
                != F.col("order_value_paise")
            )
            | F.col("payment_status").isNull()
            | ~F.col("payment_status").isin(
                "Successful", "Failed"
            )
        )

        check(
            "Exact currency and timestamp transformations",
            invalid.count() == 0
        )

        source.createOrReplaceTempView(
            "source_transactions"
        )

        # 4. Spark SQL historical baseline.

        source_result = calculate_sql(
            spark, "source_transactions"
        ).first().asDict()

        check(
            "Unique source event identifiers",
            source_result["unique_event_ids"] == 15000
        )

        check(
            "Unique source order identifiers",
            source_result["unique_order_ids"] == 15000
        )

        for metric in METRICS:

            check(
                f"Full source: {metric}",
                source_result[metric] == baseline[metric]
            )

        source_result = add_rates(source_result)

        print_metrics(
            "SPARK FULL SOURCE KPIS",
            source_result
        )

        # 5. Reconcile all four business dimensions.

        segment_results = {}

        for dimension in [
            "region",
            "product_category",
            "sales_channel",
            "payment_method"
        ]:

            actual_rows = calculate_sql(
                spark,
                "source_transactions",
                dimension
            ).collect()

            actual = {
                row[dimension]: row.asDict()
                for row in actual_rows
            }

            with (
                REPORTS
                / f"source_baseline_{dimension}.csv"
            ).open(
                encoding="utf-8",
                newline=""
            ) as handle:

                expected = {
                    row[dimension]: row
                    for row in csv.DictReader(handle)
                }

            check(
                f"{dimension}: dimension membership",
                set(actual) == set(expected)
            )

            matches = all(
                actual[name][metric]
                == int(
                    Decimal(expected[name][metric])
                )
                for name in expected
                for metric in METRICS
            )

            check(
                f"{dimension}: exact KPI reconciliation",
                matches
            )

            segment_results[dimension] = [
                add_rates(row)
                for row in actual.values()
            ]

        # 6. Prepare exact Kafka offset ranges.

        receipts = producer["receipts"]

        positions = {
            (item["partition"], item["offset"]): item
            for item in receipts
        }

        check(
            "100 distinct acknowledged Kafka positions",
            len(positions) == len(receipts) == 100
        )

        offsets = defaultdict(list)

        for item in receipts:

            offsets[item["partition"]].append(
                item["offset"]
            )

        topic = producer["topic"]

        start_offsets = {
            topic: {
                str(partition): min(values)
                for partition, values in offsets.items()
            }
        }

        end_offsets = {
            topic: {
                str(partition): max(values) + 1
                for partition, values in offsets.items()
            }
        }

        check(
            "Contiguous acknowledged offset ranges",
            all(
                sorted(values)
                == list(range(min(values), max(values) + 1))
                for values in offsets.values()
            )
        )

        print("\n===== KAFKA BATCH OFFSET RANGES =====")

        print("Starting offsets:", start_offsets)
        print("Ending offsets:", end_offsets)

        # 7. Read actual Kafka records using Spark.

        raw = (
            spark.read
            .format("kafka")
            .option(
                "kafka.bootstrap.servers",
                "kafka:29092"
            )
            .option(
                "assign",
                json.dumps({
                    topic: sorted(offsets)
                })
            )
            .option(
                "startingOffsets",
                json.dumps(start_offsets)
            )
            .option(
                "endingOffsets",
                json.dumps(end_offsets)
            )
            .option("failOnDataLoss", "true")
            .load()
            .cache()
        )

        check(
            "Actual Spark Kafka batch records",
            not raw.isStreaming and raw.count() == 100
        )

        event_fields = [
            StructField(
                name,
                LongType() if name == "quantity"
                else StringType(),
                True
            )
            for name in columns
        ]

        event_fields.extend([
            StructField("replay_run_id", StringType()),
            StructField("producer_timestamp_utc", StringType()),
            StructField("schema_version", StringType()),
            StructField("replay_mode", StringType()),
            StructField("source_row_number", LongType())
        ])

        event_schema = StructType(event_fields)

        parsed = raw.select(
            "partition",
            "offset",
            F.col("key").cast("string").alias("order_key"),
            F.sha2("value", 256).alias("payload_sha256"),
            F.from_json(
                F.col("value").cast("string"),
                event_schema
            ).alias("event")
        )

        records = parsed.collect()

        # 8. Reconcile against diagnostic consumer evidence.

        with (
            RUN_DIR / "verified_events.jsonl"
        ).open(encoding="utf-8") as handle:

            verified = {
                event["event_id"]: event
                for event in (
                    json.loads(line)
                    for line in handle
                    if line.strip()
                )
            }

        actual_positions = set()
        actual_ids = set()

        payload_matches = True
        key_matches = True
        event_matches = True

        for record in records:

            position = (
                record["partition"],
                record["offset"]
            )

            actual_positions.add(position)

            receipt = positions[position]

            event = record["event"].asDict(
                recursive=True
            )

            event_id = event["event_id"]

            actual_ids.add(event_id)

            payload_matches &= (
                record["payload_sha256"]
                == receipt["payload_sha256"]
            )

            key_matches &= (
                record["order_key"]
                == event["order_id"]
                == receipt["order_id"]
            )

            event_matches &= (
                event == verified[event_id]
                and event["replay_run_id"] == REPLAY_ID
            )

        check(
            "Kafka partition and offset reconciliation",
            actual_positions == set(positions)
        )

        check(
            "Kafka payload SHA-256 reconciliation",
            payload_matches
        )

        check(
            "Kafka order key reconciliation",
            key_matches
        )

        check(
            "All 19 event fields reconciled",
            event_matches
            and len(event_schema.fields) == 19
        )

        check(
            "Unique replay event identities",
            len(records) == len(actual_ids) == 100
            and actual_ids == set(verified)
        )

        # 9. Independently calculate replay KPIs in Spark SQL.

        replay = normalize(
            parsed.select("event.*")
        ).cache()

        replay.createOrReplaceTempView(
            "replay_transactions"
        )

        replay_result = calculate_sql(
            spark, "replay_transactions"
        ).first().asDict()

        expected_replay = {
            "valid_orders": 100,
            "unique_event_ids": 100,
            "unique_order_ids": 100,
            "successful_orders":
                consumer["successful_orders"],
            "failed_orders":
                consumer["failed_orders"],
            "successful_value_paise":
                consumer["successful_value_paise"],
            "failed_value_paise":
                consumer["failed_value_paise"]
        }

        for metric, expected in expected_replay.items():

            check(
                f"Kafka replay: {metric}",
                replay_result[metric] == expected
            )

        check(
            "Replay total order value reconciliation",
            replay_result["total_order_value_paise"]
            == (
                consumer["successful_value_paise"]
                + consumer["failed_value_paise"]
            )
        )

        replay_result = add_rates(replay_result)

        print_metrics(
            "SPARK KAFKA REPLAY KPIS",
            replay_result
        )

        # 10. Compare replay to equivalent CSV population.

        subset = source.filter(
            F.col("event_id").isin(sorted(actual_ids))
        )

        subset.createOrReplaceTempView(
            "equivalent_source_subset"
        )

        subset_result = calculate_sql(
            spark, "equivalent_source_subset"
        ).first().asDict()

        check(
            "Equivalent source subset reconciliation",
            all(
                subset_result[metric]
                == replay_result[metric]
                for metric in METRICS
            )
        )

        check(
            "Frozen source unchanged after Spark QA",
            sha256(SOURCE) == freeze["source_sha256"]
        )

        # 11. Preserve results.

        report = {
            "project": 15,
            "verified_at_utc": datetime.now(
                timezone.utc
            ).isoformat(),
            "spark_version": spark.version,
            "source_sha256": freeze["source_sha256"],
            "replay_run_id": REPLAY_ID,
            "source_kpis": source_result,
            "replay_kpis": replay_result,
            "segment_results": segment_results,
            "starting_offsets": start_offsets,
            "ending_offsets_exclusive": end_offsets,
            "checks": CHECKS,
            "checks_passed": len(CHECKS),
            "checks_failed": 0,
            "overall_status": "PASS"
        }

        destination = (
            REPORTS / "spark_business_verification.json"
        )

        save_json(destination, report)

        print("\n===== SPARK BUSINESS QA SUMMARY =====")

        print("Checks passed:", len(CHECKS))
        print("Checks failed: 0")
        print("Complete source records: 15000")
        print("Actual Kafka records: 100")
        print("Segment dimensions reconciled: 4")
        print("Report:", destination)

        print(
            "\n===== SPARK BUSINESS VERIFICATION: PASS ====="
        )

    finally:

        for frame in [replay, raw, source]:

            if frame is not None:
                frame.unpersist()

        spark.stop()

        print("Spark resources released.")


if __name__ == "__main__":
    main()