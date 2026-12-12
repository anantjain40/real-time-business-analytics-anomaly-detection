#!/usr/bin/env bash
set -euo pipefail
cd "$1"
case "$2" in
  broker)
    pwd
    systemctl is-active --quiet docker || systemctl start docker
    docker compose up -d kafka
    docker compose ps
    # Wait for actual broker metadata, not only an open TCP port.
    for ((i=0;i<60;i++)); do
      if docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic sales-events; then exit 0; fi
      sleep 2
    done
    echo 'Kafka metadata not ready' >&2; exit 1
    ;;
  spark)
    [[ "$3" =~ ^[a-f0-9]{32}$ ]] || exit 2
    exec docker compose run --rm --no-deps -T --name "p15-live-$3" \
      -e TZ=UTC --entrypoint /opt/spark/bin/spark-submit spark \
      --master 'local[2]' --driver-memory 768m \
      --conf spark.sql.shuffle.partitions=2 --conf spark.sql.session.timeZone=UTC \
      --conf spark.ui.enabled=false --conf spark.jars.ivy=/tmp/spark-ivy \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.4 \
      /project/python/continuous_stream.py
    ;;
  stop-owned)
    [[ "$3" =~ ^[a-f0-9]{32}$ ]] || exit 2
    name="p15-live-$3"
    if docker container inspect "$name" >/dev/null 2>&1; then docker stop --time 15 "$name"; fi
    ;;
  *) exit 2;;
esac
