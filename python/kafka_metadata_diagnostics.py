import logging
import socket
import traceback

from pathlib import Path
from importlib.metadata import version

from kafka import KafkaProducer


ROOT = Path(__file__).resolve().parents[1]

REPORT_DIR = ROOT / "output" / "reports"
REPORT_DIR.mkdir(parents=True, exist_ok=True)

LOG_PATH = REPORT_DIR / "kafka_metadata_debug.log"

logging.basicConfig(
    filename=LOG_PATH,
    filemode="w",
    level=logging.DEBUG,
    format=(
        "%(asctime)s | %(levelname)s | "
        "%(name)s | %(message)s"
    )
)

TOPIC = "project15-preflight"

print("\n===== KAFKA METADATA DIAGNOSTICS =====")

print("Kafka Python:", version("kafka-python"))

print("\nLocalhost resolution:")

for address in socket.getaddrinfo(
    "localhost",
    9092,
    type=socket.SOCK_STREAM
):
    print(address)


results = {}


for endpoint in [
    "127.0.0.1:9092",
    "localhost:9092"
]:

    print(f"\n===== TEST: {endpoint} =====")

    producer = None

    logging.info(
        "Starting diagnostic for %s",
        endpoint
    )

    try:

        producer = KafkaProducer(
            bootstrap_servers=[endpoint],
            bootstrap_timeout_ms=10000,
            max_block_ms=15000,
            request_timeout_ms=10000,
            allow_auto_create_topics=False
        )

        print("Producer initialization | PASS")

        partitions = producer.partitions_for(
            TOPIC
        )

        print(
            "Available partitions:",
            partitions
        )

        assert partitions == {0, 1}

        print("Topic metadata | PASS")

        results[endpoint] = "PASS"

    except Exception as exc:

        results[endpoint] = "FAIL"

        print(
            f"Exception type: "
            f"{type(exc).__name__}"
        )

        print(f"Exception: {exc}")

        logging.exception(
            "Metadata request failed for %s",
            endpoint
        )

        traceback.print_exc()

    finally:

        if producer is not None:

            try:
                producer.close(timeout=5)

            except Exception as exc:
                print("Cleanup warning:", exc)


print("\n===== METADATA DIAGNOSTIC SUMMARY =====")

for endpoint, status in results.items():

    print(f"{endpoint:<25} | {status}")


print(f"\nDebug log: {LOG_PATH}")

print("\n===== DIAGNOSTICS FINISHED =====")