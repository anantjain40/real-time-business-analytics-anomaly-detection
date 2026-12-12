import argparse
import csv
import hashlib
import json
import time
import uuid

from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

from dotenv import dotenv_values
from kafka import KafkaProducer


ROOT = Path(__file__).resolve().parents[1]

SOURCE = ROOT / "data/sales_transactions.csv"
OUTPUT = ROOT / "output"
REPORTS = OUTPUT / "reports"
REPLAYS = OUTPUT / "replays"

MONEY_COLUMNS = [
    "unit_price_inr",
    "discount_amount_inr",
    "order_value_inr"
]


def sha256(path):

    return hashlib.sha256(
        path.read_bytes()
    ).hexdigest()


def utc_now():

    return datetime.now(timezone.utc).isoformat()


def save_json(path, value):

    temporary = path.with_suffix(".tmp")

    temporary.write_text(
        json.dumps(value, indent=2),
        encoding="utf-8"
    )

    temporary.replace(path)


def load_source():

    freeze = json.loads(
        (OUTPUT / "dataset_freeze_manifest.json")
        .read_text(encoding="utf-8")
    )

    assert freeze["overall_status"] == "PASS"

    assert sha256(SOURCE) == freeze["source_sha256"]

    with SOURCE.open(
        encoding="utf-8",
        newline=""
    ) as handle:

        reader = csv.DictReader(handle)

        assert reader.fieldnames == freeze["columns"]

        rows = list(reader)

    assert len(rows) == freeze["validated_rows"]

    return rows, freeze


def make_event(row, row_number, run_id):

    event = dict(row)

    event["quantity"] = int(
        event["quantity"]
    )

    for name in MONEY_COLUMNS:

        event[name] = format(
            Decimal(event[name]),
            ".2f"
        )

    event.update({
        "replay_run_id": run_id,
        "producer_timestamp_utc": utc_now(),
        "schema_version": "1.0",
        "replay_mode": "normal",
        "source_row_number": row_number
    })

    return event


def main():

    config = dotenv_values(ROOT / ".env")

    parser = argparse.ArgumentParser(
        description="Replay frozen business transactions"
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=100
    )

    parser.add_argument(
        "--start-row",
        type=int,
        default=1
    )

    parser.add_argument(
        "--rate",
        type=float,
        default=float(
            config.get("EVENTS_PER_SECOND", "10")
        )
    )

    args = parser.parse_args()

    assert args.limit > 0
    assert args.start_row >= 1
    assert 0 < args.rate <= 20

    rows, freeze = load_source()

    start = args.start_row - 1
    end = start + args.limit

    assert end <= len(rows)

    selected = rows[start:end]

    topic = config.get(
        "KAFKA_TOPIC",
        "sales-events"
    )

    bootstrap = config.get(
        "KAFKA_BOOTSTRAP_SERVERS",
        "127.0.0.1:9092"
    )

    assert topic == "sales-events"
    assert bootstrap == "127.0.0.1:9092"

    run_id = uuid.uuid4().hex

    run_dir = REPLAYS / run_id
    run_dir.mkdir(parents=True, exist_ok=False)

    REPORTS.mkdir(parents=True, exist_ok=True)

    manifest_path = run_dir / "producer_manifest.json"
    receipt_path = run_dir / "receipts.jsonl"

    expected_success = sum(
        row["payment_status"] == "Successful"
        for row in selected
    )

    expected_success_paise = sum(
        int(Decimal(row["order_value_inr"]) * 100)
        for row in selected
        if row["payment_status"] == "Successful"
    )

    expected_failed_paise = sum(
        int(Decimal(row["order_value_inr"]) * 100)
        for row in selected
        if row["payment_status"] == "Failed"
    )

    manifest = {
        "run_id": run_id,
        "schema_version": "1.0",
        "replay_mode": "normal",
        "topic": topic,
        "bootstrap_server": bootstrap,
        "source_sha256": freeze["source_sha256"],
        "first_source_row": args.start_row,
        "last_source_row": end,
        "planned_events": len(selected),
        "target_events_per_second": args.rate,
        "first_event_time": selected[0]["event_timestamp"],
        "last_event_time": selected[-1]["event_timestamp"],
        "expected_successful_orders": expected_success,
        "expected_failed_orders": (
            len(selected) - expected_success
        ),
        "expected_successful_value_paise": (
            expected_success_paise
        ),
        "expected_failed_value_paise": (
            expected_failed_paise
        ),
        "attempted": 0,
        "acknowledged": 0,
        "unconfirmed": 0,
        "status": "RUNNING"
    }

    save_json(manifest_path, manifest)

    producer = None

    receipts = []
    started = None
    error = None

    print("\n===== BUSINESS TRANSACTION REPLAY =====")
    print("Run ID:", run_id)
    print("Topic:", topic)
    print("Selected transactions:", len(selected))
    print("Target events/second:", args.rate)

    try:

        producer = KafkaProducer(
            bootstrap_servers=[bootstrap],
            bootstrap_timeout_ms=10000,
            max_block_ms=15000,
            request_timeout_ms=10000,
            acks="all"
        )

        assert producer.partitions_for(topic) == {0, 1}

        print("Business topic metadata | PASS")

        started = time.monotonic()

        with receipt_path.open(
            "x",
            encoding="utf-8"
        ) as receipt_file:

            for index, row in enumerate(selected):

                scheduled = started + index / args.rate

                delay = scheduled - time.monotonic()

                if delay > 0:
                    time.sleep(delay)

                event = make_event(
                    row,
                    args.start_row + index,
                    run_id
                )

                payload = json.dumps(
                    event,
                    separators=(",", ":"),
                    ensure_ascii=False
                ).encode("utf-8")

                key = event["order_id"].encode("utf-8")

                manifest["attempted"] += 1

                before_send = time.monotonic()

                metadata = producer.send(
                    topic,
                    key=key,
                    value=payload
                ).get(timeout=20)

                ack_latency_ms = (
                    time.monotonic() - before_send
                ) * 1000

                receipt = {
                    "event_id": event["event_id"],
                    "order_id": event["order_id"],
                    "source_row_number": (
                        event["source_row_number"]
                    ),
                    "partition": metadata.partition,
                    "offset": metadata.offset,
                    "payload_sha256": hashlib.sha256(
                        payload
                    ).hexdigest(),
                    "ack_latency_ms": ack_latency_ms
                }

                receipts.append(receipt)

                receipt_file.write(
                    json.dumps(receipt) + "\n"
                )

                receipt_file.flush()

                manifest["acknowledged"] += 1

                if (
                    index == 0
                    or (index + 1) % 25 == 0
                    or index + 1 == len(selected)
                ):

                    print(
                        f"Acknowledged "
                        f"{index + 1}/{len(selected)}"
                        f" | {event['event_id']}"
                        f" | Partition {metadata.partition}"
                        f" | Offset {metadata.offset}"
                    )

        producer.flush(timeout=15)

        assert len(receipts) == len(selected)

        assert len({
            item["event_id"]
            for item in receipts
        }) == len(selected)

        assert sha256(SOURCE) == freeze["source_sha256"]

    except BaseException as exc:

        error = repr(exc)

        raise

    finally:

        elapsed = (
            time.monotonic() - started
            if started is not None
            else 0
        )

        manifest["elapsed_seconds"] = elapsed

        manifest["effective_events_per_second"] = (
            len(receipts) / elapsed
            if elapsed > 0
            else 0
        )

        manifest["unconfirmed"] = (
            manifest["attempted"]
            - manifest["acknowledged"]
        )

        manifest["partition_counts"] = dict(
            Counter(
                item["partition"]
                for item in receipts
            )
        )

        manifest["receipts"] = receipts

        manifest["error"] = error

        if producer is not None:

            try:
                producer.close(timeout=10)

            except Exception as exc:
                error = error or repr(exc)
                manifest["error"] = error

        manifest["status"] = (
            "PASS"
            if (
                error is None
                and len(receipts) == len(selected)
                and manifest["unconfirmed"] == 0
            )
            else "FAIL"
        )

        save_json(manifest_path, manifest)

        if manifest["status"] == "PASS":

            save_json(
                REPORTS / "latest_business_replay.json",
                {
                    "run_id": run_id,
                    "manifest": str(
                        manifest_path.relative_to(ROOT)
                    )
                }
            )

        print("\n===== PRODUCER SUMMARY =====")

        print("Run ID:", run_id)
        print("Attempted:", manifest["attempted"])
        print("Acknowledged:", manifest["acknowledged"])
        print("Unconfirmed:", manifest["unconfirmed"])

        print(
            "Partition counts:",
            manifest["partition_counts"]
        )

        print(
            "Replay duration:",
            round(elapsed, 3),
            "seconds"
        )

        print(
            "Effective events/second:",
            round(
                manifest["effective_events_per_second"],
                3
            )
        )

        print("Manifest:", manifest_path)
        print("Status:", manifest["status"])

    assert manifest["status"] == "PASS"

    print("\n===== BUSINESS PRODUCER QA: PASS =====")


if __name__ == "__main__":
    main()