#!/usr/bin/env sh
# Один раз перед `docker compose up`: коннектор Flink-Kafka и kjar правил Drools.
set -e
cd "$(dirname "$0")/.."
mkdir -p deploy/flink-lib
J=deploy/flink-lib/flink-sql-connector-kafka-3.3.0-1.20.jar
P=org/apache/flink/flink-sql-connector-kafka/3.3.0-1.20/flink-sql-connector-kafka-3.3.0-1.20.jar
# Maven Central, при отказе (например, 429) — официальное зеркало в Google Cloud Storage
[ -f "$J" ] || curl -fsSL -o "$J" "https://repo1.maven.org/maven2/$P" || curl -fsSL -o "$J" "https://maven-central.storage-download.googleapis.com/maven2/$P"
M2_REPO="$PWD/deploy/m2" rules/drools/kjar/build.sh
