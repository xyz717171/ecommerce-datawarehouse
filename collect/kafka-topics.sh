#!/usr/bin/env bash
# 创建 Kafka 行为日志 Topic（方案二：Kafka 采集通道）
set -e
KAFKA_HOME=${KAFKA_HOME:-/opt/module/kafka}
BOOTSTRAP=${BOOTSTRAP:-localhost:9092}

"$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" \
  --create --if-not-exists --topic ods_user_behavior \
  --partitions 12 --replication-factor 1 \
  --config retention.ms=604800000 \
  --config cleanup.policy=delete

"$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --describe --topic ods_user_behavior
