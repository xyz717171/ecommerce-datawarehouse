#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
按事件日期拆分原始行为日志，生成「每日一份」的落盘结构，供 Flume spooldir 逐日采集。

背景：
  generate_behavior_logs.py 一次性生成 14 天的日志并整体打乱写入单个
  behavior_logs.jsonl；而生产环境是每天一个文件到达采集目录。为了让
  Flume → HDFS → Hive ODS（dt 分区）与按日调度的 ETL 跑通，这里按事件
  时间（Asia/Shanghai）把日志拆分到 dt=YYYY-MM-DD 子目录。

规则：
  - 时间字段合法（整数毫秒，落在 2020-01-01 ~ 当前时间+1天）的行，按事件
    时间所属自然日归类；
  - 脏数据（非法 JSON、缺失/越界 event_time 等）无法判定事件日期，归入
    「扫描到该行时最近一个有效日期」分区（等价于脏数据随到达当天的采集
    批次落地）；它们在 DWD 清洗阶段会被剔除，不影响指标。

产出：
  data/raw/behavior_logs/dt=YYYY-MM-DD/behavior.jsonl
  data/raw/behavior_logs/split_summary.json

用法：
  python scripts/split_logs_by_date.py
"""

import argparse
import json
import os
import time
from collections import Counter
from datetime import datetime, timedelta, timezone

CST = timezone(timedelta(hours=8))
MIN_TS = 1577836800000          # 2020-01-01 00:00:00 UTC
MAX_FUTURE_MS = 86400000        # 允许未来 1 天

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def ts_to_day(ts):
    """毫秒时间戳 → 东八区日期字符串；非法返回 None。"""
    if not isinstance(ts, int) or isinstance(ts, bool):
        return None
    if ts < MIN_TS or ts > int(time.time() * 1000) + MAX_FUTURE_MS:
        return None
    return datetime.fromtimestamp(ts / 1000, tz=CST).strftime("%Y-%m-%d")


def main():
    parser = argparse.ArgumentParser(description="按事件日期拆分行为日志，便于 Flume 逐日采集")
    parser.add_argument("--src", default=os.path.join(BASE, "data", "raw", "behavior_logs.jsonl"))
    parser.add_argument("--out-dir", default=os.path.join(BASE, "data", "raw", "behavior_logs"))
    args = parser.parse_args()

    if not os.path.isfile(args.src):
        raise SystemExit(f"未找到原始日志：{args.src}，请先运行 data-generator/generate_behavior_logs.py")

    buckets = {}          # dt -> [line, ...]
    day_count = Counter()
    fallback_count = 0
    dirty_no_date = 0
    last_valid_day = None
    max_seen_day = None

    with open(args.src, encoding="utf-8") as f:
        for line in f:
            line = line.rstrip("\n")
            if not line.strip():
                continue
            day = None
            try:
                rec = json.loads(line)
                if isinstance(rec, dict):
                    day = ts_to_day(rec.get("event_time"))
            except json.JSONDecodeError:
                day = None
            if day is None:
                # 脏数据：沿用最近的有效日期（无有效日期时暂放桶占位，最后归到最大日期）
                dirty_no_date += 1
                if last_valid_day is not None:
                    day = last_valid_day
                    fallback_count += 1
                else:
                    day = "__PENDING__"
            else:
                last_valid_day = day
                if max_seen_day is None or day > max_seen_day:
                    max_seen_day = day
            buckets.setdefault(day, []).append(line)
            day_count[day] += 1

    # 位于文件最开头、尚无有效日期的脏行，统一归入最大日期分区
    pending = buckets.pop("__PENDING__", [])
    if pending:
        target = max_seen_day or datetime.now(tz=CST).strftime("%Y-%m-%d")
        buckets.setdefault(target, []).extend(pending)
        day_count[target] += len(pending)
        day_count.pop("__PENDING__", None)
        fallback_count += len(pending)

    os.makedirs(args.out_dir, exist_ok=True)
    for day in sorted(buckets):
        day_dir = os.path.join(args.out_dir, f"dt={day}")
        os.makedirs(day_dir, exist_ok=True)
        with open(os.path.join(day_dir, "behavior.jsonl"), "w", encoding="utf-8") as f:
            f.write("\n".join(buckets[day]) + "\n")

    summary = {
        "source": args.src,
        "out_dir": args.out_dir,
        "total_lines": sum(day_count.values()),
        "days": len(day_count),
        "per_day": dict(sorted(day_count.items())),
        "dirty_lines_without_date": dirty_no_date,
        "assigned_to_last_valid_day": fallback_count,
    }
    with open(os.path.join(args.out_dir, "split_summary.json"), "w", encoding="utf-8") as f:
        json.dump(summary, f, ensure_ascii=False, indent=2)
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
