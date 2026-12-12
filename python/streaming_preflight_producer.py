import json
import sys
import uuid

from pathlib import Path
from kafka import KafkaProducer


ROOT = Path(__file__).resolve().parents[1]

REPORTS = ROOT / "output" / "reports"
REPORTS.mkdir(parents=True, exist_ok=True)

MANIFEST = REPORTS / "streaming_preflight_current.json"

TOPIC = "project15-preflight"

stage = sys.argv[1] if len(sys.argv) > 1 else ""

assert stage in {"data", "control"}, (
    "Specify either data or control."
)


if stage == "data":

    run_id = uuid.uuid4().hex

    fixtures = [
        ("S001", "10:00:10", "North", 100, 0),
        ("S002", "10:01:10", "South", 200, 1),
        ("S003", "10:02:10", "North", 300, 0),
        ("S004", "10:03:10", "South", 400, 1)
    ]

    manifest = {
        "run_id": run_id,
        "topic": TOPIC,
        "starting_offsets": {},
        "data_records": [],
        "control_records": []
    }

else:

    manifest = json.loads(
        MANIFEST.read_text(encoding="utf-8")
    )

    run_id = manifest["run_id"]

    run_dir = (
        ROOT / "output" / "preflight_streaming" / run_id
    )

    stage1_path = run_dir / "stage1_report.json"

    assert stage1_path.exists(), (
        "First Spark streaming stage has not completed."
    )

    stage1 = json.loads(
        stage1_path.read_text(encoding="utf-8")
    )

    assert stage1["status"] == "PASS"

    assert not manifest["control_records"], (
        "Control event already published."
    )

    fixtures = [
        ("CONTROL", "10:10:00", "__control__", 0, 0)
    ]


print("\n===== STREAMING FIXTURE PRODUCTION =====")

print("Stage:", stage)
print("Run ID:", run_id)
print("Topic:", TOPIC)


producer = KafkaProducer(
    bootstrap_servers=["127.0.0.1:9092"],
    bootstrap_timeout_ms=10000,
    max_block_ms=15000,
    request_timeout_ms=10000,
    acks="all"
)

try:

    assert producer.partitions_for(TOPIC) == {0, 1}

    records = []

    for event_id, event_time, region, revenue, partition in fixtures:

        event = {
            "run_id": run_id,
            "event_id": event_id,
            "event_timestamp": (
                f"2026-10-01T{event_time}Z"
            ),
            "region": region,
            "revenue": revenue,
            "event_type": (
                "control" if stage == "control" else "sale"
            )
        }

        metadata = producer.send(
            TOPIC,
            partition=partition,
            key=event_id.encode("utf-8"),
            value=json.dumps(event).encode("utf-8")
        ).get(timeout=20)

        records.append({
            "event": event,
            "partition": metadata.partition,
            "offset": metadata.offset
        })

        print(
            f"{event_id} | "
            f"Partition={metadata.partition} | "
            f"Offset={metadata.offset} | "
            f"Revenue={revenue}"
        )

    producer.flush(timeout=15)

finally:

    producer.close(timeout=10)


if stage == "data":

    manifest["data_records"] = records

    manifest["starting_offsets"] = {
        TOPIC: {
            str(partition): min(
                item["offset"]
                for item in records
                if item["partition"] == partition
            )
            for partition in [0, 1]
        }
    }

    assert len(records) == 4

    assert sum(
        item["event"]["revenue"]
        for item in records
    ) == 1000

else:

    assert len(records) == 1

    manifest["control_records"] = records


MANIFEST.write_text(
    json.dumps(manifest, indent=2),
    encoding="utf-8"
)

print("\nPublished events:", len(records))
print("Manifest:", MANIFEST)
print("\n===== STREAMING FIXTURE PRODUCTION: PASS =====")