import json
import time
import uuid

from datetime import datetime, timezone
from pathlib import Path
from collections import Counter

from kafka import (
    KafkaProducer,
    KafkaConsumer,
    TopicPartition
)


ROOT = Path(__file__).resolve().parents[1]

REPORT_DIR = ROOT / "output" / "reports"
REPORT_DIR.mkdir(parents=True, exist_ok=True)

BOOTSTRAP_SERVER = "127.0.0.1:9092"
TOPIC = "project15-preflight"

RUN_ID = uuid.uuid4().hex

producer = None
consumer = None


def serialize(value):
    return json.dumps(value).encode("utf-8")


def deserialize(value):
    return json.loads(value.decode("utf-8"))


def main():

    global producer, consumer

    print("\n===== KAFKA PYTHON INTEGRATION QA =====")

    print(f"Bootstrap server: {BOOTSTRAP_SERVER}")
    print(f"Topic: {TOPIC}")
    print(f"Run ID: {RUN_ID}")

    events = []

    for index, (region, revenue) in enumerate(
        [
            ("North", 100),
            ("South", 200),
            ("North", 300),
            ("South", 400)
        ],
        start=1
    ):

        events.append({
            "run_id": RUN_ID,
            "event_id": f"E{index:03d}",
            "event_type": "technical_preflight",
            "event_timestamp": (
                datetime.now(timezone.utc).isoformat()
            ),
            "region": region,
            "revenue": revenue
        })

    expected = {
        event["event_id"]: event
        for event in events
    }

    try:

        # ==========================================
        # 1. Initialize producer
        # ==========================================

        print("\n01. Initialize Kafka producer")

        producer = KafkaProducer(
            bootstrap_servers=[BOOTSTRAP_SERVER],
            
            
            acks="all",
            max_block_ms=15000,
            request_timeout_ms=10000,
            bootstrap_timeout_ms=10000
        )

        partitions = producer.partitions_for(TOPIC)

        assert partitions == {0, 1}, (
            f"Unexpected partitions: {partitions}"
        )

        print(f"Available partitions: {sorted(partitions)}")
        print("Kafka producer initialization | PASS")


        # ==========================================
        # 2. Publish controlled test events
        # ==========================================

        print("\n02. Publish test events")

        sent = []

        for index, event in enumerate(events):

            partition = index % 2

            metadata = producer.send(
                TOPIC,
                key=event["event_id"].encode("utf-8"),
                value=serialize(event),
                partition=partition
            ).get(timeout=20)

            sent.append({
                "event_id": event["event_id"],
                "topic": metadata.topic,
                "partition": metadata.partition,
                "offset": metadata.offset
            })

            print(
                f"{event['event_id']} | "
                f"Partition: {metadata.partition} | "
                f"Offset: {metadata.offset} | "
                f"Revenue: {event['revenue']}"
            )

        producer.flush(timeout=15)

        assert len(sent) == 4

        print("Kafka event production | PASS")


        # ==========================================
        # 3. Initialize diagnostic consumer
        # ==========================================

        print("\n03. Initialize diagnostic consumer")

        consumer = KafkaConsumer(
            bootstrap_servers=[BOOTSTRAP_SERVER],
            
            
            group_id=None,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            request_timeout_ms=60000,
            bootstrap_timeout_ms=10000
        )

        topic_partitions = [
            TopicPartition(TOPIC, 0),
            TopicPartition(TOPIC, 1)
        ]

        consumer.assign(topic_partitions)

        # Start from the exact offsets produced
        # in this particular test execution.

        for tp in topic_partitions:

            offsets = [
                item["offset"]
                for item in sent
                if item["partition"] == tp.partition
            ]

            consumer.seek(tp, min(offsets))

        print("Kafka consumer initialization | PASS")


        # ==========================================
        # 4. Retrieve and verify test events
        # ==========================================

        print("\n04. Retrieve published events")

        received = {}
        received_metadata = []

        deadline = time.monotonic() + 30

        while (
            len(received) < len(events)
            and time.monotonic() < deadline
        ):

            batches = consumer.poll(
                timeout_ms=1000,
                max_records=100
            )

            for records in batches.values():

                for record in records:

                    value = deserialize(record.value)

                    if value.get("run_id") != RUN_ID:
                        continue

                    event_id = value["event_id"]

                    assert event_id not in received, (
                        f"Duplicate event: {event_id}"
                    )

                    assert record.key.decode("utf-8") == event_id

                    received[event_id] = value

                    received_metadata.append({
                        "event_id": event_id,
                        "partition": record.partition,
                        "offset": record.offset
                    })

                    print(
                        f"{event_id} | "
                        f"Partition: {record.partition} | "
                        f"Offset: {record.offset} | "
                        f"Revenue: {value['revenue']}"
                    )

        assert len(received) == 4, (
            f"Expected 4 events, received {len(received)}"
        )

        assert received == expected, (
            "Event payload reconciliation failed"
        )

        print("Kafka event consumption | PASS")
        print("JSON payload reconciliation | PASS")


        # ==========================================
        # 5. Reconcile partitions and offsets
        # ==========================================

        print("\n05. Partition and offset verification")

        sent_positions = {
            item["event_id"]: (
                item["partition"],
                item["offset"]
            )
            for item in sent
        }

        received_positions = {
            item["event_id"]: (
                item["partition"],
                item["offset"]
            )
            for item in received_metadata
        }

        assert sent_positions == received_positions

        partition_counts = Counter(
            item["partition"]
            for item in received_metadata
        )

        assert partition_counts == {0: 2, 1: 2}

        print(f"Partition counts: {dict(partition_counts)}")
        print("Partition reconciliation | PASS")
        print("Offset reconciliation | PASS")


        # ==========================================
        # 6. Numerical business reconciliation
        # ==========================================

        print("\n06. Numerical reconciliation")

        total_revenue = sum(
            event["revenue"]
            for event in received.values()
        )

        average_revenue = (
            total_revenue / len(received)
        )

        region_revenue = {}

        for event in received.values():

            region = event["region"]

            region_revenue[region] = (
                region_revenue.get(region, 0)
                + event["revenue"]
            )

        assert total_revenue == 1000
        assert average_revenue == 250

        assert region_revenue == {
            "North": 400,
            "South": 600
        }

        print(f"Events sent       : {len(sent)}")
        print(f"Events received   : {len(received)}")
        print(f"Total revenue     : {total_revenue}")
        print(f"Average revenue   : {average_revenue:.2f}")
        print(f"Regional revenue  : {region_revenue}")

        print("Numerical reconciliation | PASS")


        # ==========================================
        # 7. Save technical QA evidence
        # ==========================================

        report = {
            "run_id": RUN_ID,
            "bootstrap_server": BOOTSTRAP_SERVER,
            "topic": TOPIC,
            "events_sent": len(sent),
            "events_received": len(received),
            "payload_reconciliation": True,
            "partition_reconciliation": True,
            "offset_reconciliation": True,
            "partition_counts": dict(partition_counts),
            "total_revenue": total_revenue,
            "average_revenue": average_revenue,
            "regional_revenue": region_revenue,
            "sent_metadata": sent,
            "received_metadata": received_metadata,
            "events": events,
            "overall_status": "PASS"
        }

        report_path = (
            REPORT_DIR
            / f"kafka_preflight_{RUN_ID}.json"
        )

        report_path.write_text(
            json.dumps(report, indent=2),
            encoding="utf-8"
        )

        print(f"\nQA report: {report_path}")

        print(
            "\n===== KAFKA PYTHON INTEGRATION QA: PASS ====="
        )

    finally:

        if consumer is not None:
            consumer.close(autocommit=False, timeout_ms=10000)

        if producer is not None:
            producer.close(timeout=10)

        print("Kafka client resources released.")


if __name__ == "__main__":
    main()