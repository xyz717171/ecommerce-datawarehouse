#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
将生成的 JSON 行为日志推送至 Kafka（方案二：Kafka -> Flume/HDFS 或 Kafka Connect -> HDFS）。

依赖：pip install kafka-python
用法：
    python data-generator/kafka_ingest.py --file data/raw/behavior_logs.jsonl \
        --bootstrap-servers localhost:9092 --topic ods_user_behavior
"""

import argparse
import json
import time
from kafka import KafkaProducer


def main():
    parser = argparse.ArgumentParser(description="推送行为日志到 Kafka")
    parser.add_argument("--file", default="data/raw/behavior_logs.jsonl")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--topic", default="ods_user_behavior")
    parser.add_argument("--rate", type=int, default=5000, help="每秒发送条数，0 表示不限速")
    args = parser.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_servers.split(","),
        value_serializer=lambda v: v.encode("utf-8"),
        acks="all",
        retries=3,
        compression_type="gzip",
        batch_size=65536,
        linger_ms=20,
    )
    sent = 0
    t0 = time.time()
    with open(args.file, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            # 以 event_id 哈希作为 key，保证同一事件落在固定分区，便于后续去重
            try:
                key = json.loads(line).get("event_id", "")
            except json.JSONDecodeError:
                key = str(sent)
            producer.send(args.topic, key=key.encode("utf-8"), value=line)
            sent += 1
            if args.rate > 0 and sent % args.rate == 0:
                time.sleep(1.0)
            if sent % 10000 == 0:
                print(f"sent={sent}, elapsed={time.time() - t0:.1f}s", flush=True)
    producer.flush()
    print(f"DONE: sent={sent}, elapsed={time.time() - t0:.1f}s")


if __name__ == "__main__":
    main()
