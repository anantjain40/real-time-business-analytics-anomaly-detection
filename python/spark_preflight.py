import sys
import pyspark

from pyspark.sql import SparkSession


def main():

    print("\n===== SPARK FUNCTIONAL PREFLIGHT =====")

    print(f"Python version: {sys.version.split()[0]}")
    print(f"PySpark version: {pyspark.__version__}")

    assert pyspark.__version__ == "4.0.4"

    spark = (
        SparkSession.builder
        .appName("Project15SparkPreflight")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        print("\n01. SparkSession initialization")

        print(f"Spark version: {spark.version}")
        print(f"Spark master: {spark.sparkContext.master}")

        assert spark.version == "4.0.4"

        print("SparkSession | PASS")

        print("\n02. PySpark DataFrame functionality")

        df = spark.createDataFrame(
            [(1, 100), (2, 200), (3, 300)],
            ["order_id", "order_value"]
        )

        df.show()

        assert df.count() == 3

        print("PySpark DataFrame | PASS")

        print("\n03. Spark SQL functionality")

        df.createOrReplaceTempView("test_orders")

        result = spark.sql("""
            SELECT
                COUNT(*) AS total_orders,
                SUM(order_value) AS total_value,
                AVG(order_value) AS average_value
            FROM test_orders
        """)

        result.show()

        row = result.first()

        assert row["total_orders"] == 3
        assert row["total_value"] == 600
        assert row["average_value"] == 200

        print("Spark SQL | PASS")

        print("\n04. Kafka connector and broker access")

        kafka_df = (
            spark.read
            .format("kafka")
            .option(
                "kafka.bootstrap.servers",
                "kafka:29092"
            )
            .option(
                "subscribe",
                "project15-preflight"
            )
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .load()
        )

        kafka_df.printSchema()

        event_count = kafka_df.count()

        print(f"Kafka topic event count: {event_count}")
        print("Spark Kafka batch connectivity | PASS")

        print("\n05. Streaming DataFrame initialization")

        stream_df = (
            spark.readStream
            .format("kafka")
            .option(
                "kafka.bootstrap.servers",
                "kafka:29092"
            )
            .option(
                "subscribe",
                "project15-preflight"
            )
            .option("startingOffsets", "earliest")
            .load()
        )

        assert stream_df.isStreaming

        stream_df.printSchema()

        print("Streaming source initialization | PASS")

        print("\n===== SPARK FUNCTIONAL PREFLIGHT: PASS =====")

    finally:

        spark.stop()

        print("SparkSession stopped successfully.")


if __name__ == "__main__":
    main()
