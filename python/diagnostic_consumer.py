import argparse
import csv
import hashlib
import json
import time

from collections import Counter
from datetime import datetime
from decimal import Decimal
from pathlib import Path

from kafka import KafkaConsumer, TopicPartition


ROOT = Path(__file__).resolve().parents[1]

OUTPUT = ROOT / "output"
REPORTS = OUTPUT / "reports"

SOURCE = ROOT / "data/sales_transactions.csv"

MONEY_COLUMNS = {
    "unit_price_inr",
    "discount_amount_inr",
    "order_value_inr"
}

METADATA_COLUMNS = {
    "replay_run_id",
    "producer_timestamp_utc",
    "schema_version",
    "replay_mode",
    "source_row_number"
}


def read_json(path):

    return json.loads(
        path.read_text(encoding="utf-8")
    )


def sha256(path):

    return hashlib.sha256(
        path.read_bytes()
    ).hexdigest()


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--manifest",
        required=True
    )

    args = parser.parse_args()

    manifest_path = Path(
        args.manifest
    ).resolve()

    manifest = read_json(manifest_path)

    assert manifest["status"] == "PASS"

    freeze = read_json(
        OUTPUT / "dataset_freeze_manifest.json"
    )

    
    assert (
        sha256(SOURCE)
        == manifest["source_sha256"]
        == freeze["source_sha256"]
    )

    with SOURCE.open(
        encoding="utf-8",
        newline=""
    ) as handle:

        reader = csv.DictReader(handle)

        source_columns = set(reader.fieldnames)

        source_rows = list(reader)

    receipts = manifest["receipts"]

    expected_count = manifest["acknowledged"]

    assert expected_count == manifest["planned_events"]

    expected_positions = {
        (item["partition"], item["offset"]): item
        for item in receipts
    }

    assert len(expected_positions) == expected_count

    expected_ids = {
        item["event_id"]
        for item in receipts
    }

    assert len(expected_ids) == expected_count

    partition_offsets = {}

    for item in receipts:

        partition_offsets.setdefault(
            item["partition"],
            []
        ).append(item["offset"])

    received = {}
    seen_ids = set()
    consumer = None

    print("\n===== BUSINESS DIAGNOSTIC CONSUMER =====")

    print("Run ID:", manifest["run_id"])
    print("Expected events:", expected_count)

    try:

        consumer = KafkaConsumer(
            bootstrap_servers=[
                manifest["bootstrap_server"]
            ],
            bootstrap_timeout_ms=10000,
            request_timeout_ms=60000,
            group_id=None,
            enable_auto_commit=False,
            auto_offset_reset="none"
        )

        topic_partitions = [
            TopicPartition(
                manifest["topic"],
                partition
            )
            for partition in partition_offsets
        ]

        consumer.assign(topic_partitions)

        for tp in topic_partitions:

            offset = min(
                partition_offsets[tp.partition]
            )

            consumer.seek(tp, offset)

            print(
                f"Partition {tp.partition}"
                f" | Start offset {offset}"
            )

        print("Consumer initialization | PASS")

        deadline = time.monotonic() + 60

        while (
            len(received) < expected_count
            and time.monotonic() < deadline
        ):

            batches = consumer.poll(
                timeout_ms=1000,
                max_records=500
            )

            for records in batches.values():

                for record in records:

                    position = (
                        record.partition,
                        record.offset
                    )

                    if position not in expected_positions:
                        continue

                    assert position not in received

                    receipt = expected_positions[position]

                    assert hashlib.sha256(
                        record.value
                    ).hexdigest() == (
                        receipt["payload_sha256"]
                    )

                    event = json.loads(
                        record.value.decode("utf-8")
                    )

                    assert set(event) == (
                        source_columns
                        | METADATA_COLUMNS
                    )

                    assert event["event_id"] == (
                        receipt["event_id"]
                    )

                    assert event["order_id"] == (
                        receipt["order_id"]
                    )

                    assert record.key.decode("utf-8") == (
                        event["order_id"]
                    )

                    assert event["replay_run_id"] == (
                        manifest["run_id"]
                    )

                    assert event["schema_version"] == "1.0"

                    assert event["replay_mode"] == "normal"

                    assert event["source_row_number"] == (
                        receipt["source_row_number"]
                    )

                    produced_at = datetime.fromisoformat(
                        event["producer_timestamp_utc"]
                    )

                    assert produced_at.utcoffset() is not None

                    row = source_rows[
                        event["source_row_number"] - 1
                    ]

                    # Independently compare every
                    # business field against the source.

                    for column in source_columns:

                        if column == "quantity":

                            assert type(event[column]) is int

                            assert event[column] == int(
                                row[column]
                            )

                        elif column in MONEY_COLUMNS:

                            assert isinstance(
                                event[column], str
                            )

                            assert Decimal(
                                event[column]
                            ) == Decimal(
                                row[column]
                            )

                        else:

                            assert event[column] == row[column]

                    assert event["event_id"] not in seen_ids

                    seen_ids.add(event["event_id"])

                    received[position] = event

                    if (
                        len(received) == 1
                        or len(received) % 25 == 0
                        or len(received) == expected_count
                    ):

                        print(
                            f"Verified "
                            f"{len(received)}/{expected_count}"
                            f" | {event['event_id']}"
                        )

    finally:

        if consumer is not None:

            consumer.close(
                autocommit=False,
                timeout_ms=10000
            )

    assert len(received) == expected_count

    assert set(received) == set(expected_positions)

    assert seen_ids == expected_ids

    print("\nAcknowledged offset reconciliation | PASS")
    print("Event identity reconciliation | PASS")
    print("Payload hash reconciliation | PASS")
    print("Business source field reconciliation | PASS")
    print("Message schema verification | PASS")

    events = sorted(
        received.values(),
        key=lambda item: item["source_row_number"]
    )

    successful = [
        event for event in events
        if event["payment_status"] == "Successful"
    ]

    failed = [
        event for event in events
        if event["payment_status"] == "Failed"
    ]

    assert len(successful) + len(failed) == expected_count

    success_paise = sum(
        int(Decimal(event["order_value_inr"]) * 100)
        for event in successful
    )

    failed_paise = sum(
        int(Decimal(event["order_value_inr"]) * 100)
        for event in failed
    )

    assert len(successful) == (
        manifest["expected_successful_orders"]
    )

    assert len(failed) == (
        manifest["expected_failed_orders"]
    )

    assert success_paise == (
        manifest["expected_successful_value_paise"]
    )

    assert failed_paise == (
        manifest["expected_failed_value_paise"]
    )

    assert sha256(SOURCE) == freeze["source_sha256"]

    partition_counts = Counter(
        partition
        for partition, offset in received
    )

    expected_partition_counts = {
        int(partition): count
        for partition, count in
        manifest["partition_counts"].items()
    }

    assert dict(partition_counts) == (
        expected_partition_counts
    )

    delivery_pct = (
        len(received) / expected_count * 100
    )

    report = {
        "run_id": manifest["run_id"],
        "topic": manifest["topic"],
        "source_sha256": freeze["source_sha256"],
        "acknowledged_events": expected_count,
        "verified_events": len(received),
        "unique_event_ids": len(seen_ids),
        "missing_acknowledged_events": (
            expected_count - len(received)
        ),
        "verified_delivery_pct": delivery_pct,
        "partition_counts": dict(partition_counts),
        "successful_orders": len(successful),
        "failed_orders": len(failed),
        "successful_value_paise": success_paise,
        "failed_value_paise": failed_paise,
        "payment_failure_rate_pct": (
            len(failed) / expected_count * 100
        ),
        "payload_reconciliation": True,
        "source_field_reconciliation": True,
        "offset_reconciliation": True,
        "schema_reconciliation": True,
        "overall_status": "PASS"
    }

    run_dir = manifest_path.parent

    report_path = run_dir / "consumer_qa.json"

    report_path.write_text(
        json.dumps(report, indent=2),
        encoding="utf-8"
    )

    with (run_dir / "verified_events.jsonl").open(
        "w",
        encoding="utf-8"
    ) as handle:

        for event in events:

            handle.write(
                json.dumps(event) + "\n"
            )

    print("\n===== FIRST VERIFIED BUSINESS EVENT =====")

    print(json.dumps(events[0], indent=2))

    print("\n===== CONSUMER QA SUMMARY =====")

    print("Acknowledged events:", expected_count)
    print("Verified events:", len(received))
    print("Unique event IDs:", len(seen_ids))
    print("Missing acknowledged events:", 0)
    print("Verified delivery rate:", delivery_pct, "%")
    print("Partition counts:", dict(partition_counts))
    print("Successful orders:", len(successful))
    print("Failed orders:", len(failed))

    print(
        "Successful transaction value:",
        f"{Decimal(success_paise) / 100:,.2f}"
    )

    print(
        "Failed-payment order value:",
        f"{Decimal(failed_paise) / 100:,.2f}"
    )

    print("Independent financial reconciliation | PASS")
    print("Partition reconciliation | PASS")
    print("Frozen source integrity | PASS")

    print("\nQA report:", report_path)

    print("\n===== BUSINESS DIAGNOSTIC CONSUMER: PASS =====")


if __name__ == "__main__":
    main()