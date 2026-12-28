#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
电商平台用户行为日志模拟生成器（任务一：离线数仓）

功能：
1. 生成不少于 10 万条 JSON 格式的用户行为日志（view/click/cart/order/pay）；
2. 模拟真实业务特征：早晚高峰、用户转化漏斗、新用户与留存衰减、热门商品数据倾斜；
3. 按 1.5% 比例注入脏数据（重复 event_id、空 user_id、非法事件类型、越界时间、
   负值停留时长、非法 JSON 行），用于验证 ODS -> DWD 清洗规则；
4. 同步生成用户/商品/品类维度数据，供 Hive/Spark 维度表装载。

用法：
    python data-generator/generate_behavior_logs.py \
        --out-dir data/raw --days 14 --target-events 120000 --seed 20261228
"""

import argparse
import csv
import json
import math
import os
import random
from collections import Counter
from datetime import date, datetime, timedelta, timezone

CST = timezone(timedelta(hours=8))

CATEGORIES = [
    ("C01", "手机数码", "0"),
    ("C02", "家用电器", "0"),
    ("C03", "服饰鞋包", "0"),
    ("C04", "美妆个护", "0"),
    ("C05", "食品生鲜", "0"),
    ("C06", "家居家装", "0"),
    ("C07", "运动户外", "0"),
    ("C08", "母婴玩具", "0"),
]

CITIES = ["北京", "上海", "广州", "深圳", "杭州", "成都", "武汉", "南京", "西安", "重庆"]
DEVICES = ["iOS", "Android", "Web", "MiniProgram"]
BRANDS = ["HUAWEI", "XIAOMI", "APPLE", "Midea", "Nike", "L'Oreal", "Haier", "Lenovo"]
EVENT_TYPES = ["view", "click", "cart", "order", "pay"]


PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def parse_args():
    parser = argparse.ArgumentParser(description="生成电商用户行为日志与维度数据")
    parser.add_argument("--out-dir", default=os.path.join(PROJECT_ROOT, "data", "raw"),
                        help="原始数据输出目录")
    parser.add_argument("--days", type=int, default=14, help="行为日志覆盖天数")
    parser.add_argument("--start-date", default="2026-12-15", help="行为起始日期")
    parser.add_argument("--target-events", type=int, default=120000, help="目标有效日志条数")
    parser.add_argument("--users", type=int, default=8000, help="用户维度规模")
    parser.add_argument("--products", type=int, default=1200, help="商品维度规模")
    parser.add_argument("--dirty-ratio", type=float, default=0.015, help="脏数据注入比例")
    parser.add_argument("--seed", type=int, default=20261228, help="随机种子")
    return parser.parse_args()


def gen_dimensions(args, rng):
    """生成用户、商品、品类维度数据。"""
    start_day = date.fromisoformat(args.start_date)
    # 用户注册日期分布在行为窗口开始前 30 天 ~ 窗口结束日，保证既有老用户也有每日新增用户
    users = []
    for i in range(1, args.users + 1):
        offset = rng.randint(-30, args.days - 1)
        reg_date = start_day + timedelta(days=offset)
        users.append({
            "user_id": f"U{i:06d}",
            "user_name": f"user_{i:06d}",
            "register_date": reg_date.isoformat(),
            "gender": rng.choice(["M", "F", "UNKNOWN"]),
            "age": rng.randint(18, 55),
            "city": rng.choice(CITIES),
            "device_type": rng.choice(DEVICES),
        })

    categories = [
        {"category_id": cid, "category_name": name, "parent_id": pid}
        for cid, name, pid in CATEGORIES
    ]

    products = []
    for i in range(1, args.products + 1):
        cid = CATEGORIES[(i - 1) % len(CATEGORIES)][0]
        products.append({
            "product_id": f"P{i:06d}",
            "product_name": f"{BRANDS[i % len(BRANDS)]}_商品_{i:06d}",
            "category_id": cid,
            "brand": BRANDS[i % len(BRANDS)],
            "price": round(rng.uniform(19.9, 3999.0), 2),
            "shelf_date": (start_day - timedelta(days=rng.randint(10, 180))).isoformat(),
        })

    # 热门商品：前 3 个商品承接约 22% 的点击流量，用于复现数据倾斜场景
    hot_products = products[:3]
    return users, products, categories, hot_products


def pick_product(rng, products, hot_products):
    """按 Zipf 类似分布抽样商品，制造热门商品点击倾斜。"""
    if rng.random() < 0.22:
        return rng.choice(hot_products)
    if rng.random() < 0.55:
        return products[rng.randint(0, min(120, len(products)) - 1)]
    return rng.choice(products)


def day_weight(hour):
    """一天内活跃权重：午间小高峰 + 晚间主高峰。"""
    if 9 <= hour <= 11:
        return 1.2
    if 12 <= hour <= 14:
        return 1.6
    if 19 <= hour <= 23:
        return 2.5
    return 0.6


def make_events_for_user_day(rng, user, day_offset, start_day, products_by_cat,
                             hot_products, event_seq):
    """模拟单个用户单日的完整行为漏斗。"""
    event_day = start_day + timedelta(days=day_offset)
    reg_day = date.fromisoformat(user["register_date"])
    age_days = (event_day - reg_day).days
    if age_days < 0:
        return []

    # 注册当日高活跃，之后按指数衰减；老用户有稳定基线
    base = 0.095 + 0.29 * math.exp(-age_days / 9.0)
    if age_days == 0:
        base = 0.85
    if rng.random() > base:
        return []

    # 选择 19:00-22:00 高概率的小时
    hour = rng.choices(range(24), weights=[day_weight(h) for h in range(24)], k=1)[0]
    minute = rng.randint(0, 59)
    second = rng.randint(0, 59)
    base_ts = int(datetime(event_day.year, event_day.month, event_day.day,
                           hour, minute, second, tzinfo=CST).timestamp() * 1000)

    session_id = f"S{user['user_id'][1:]}_{day_offset:02d}_{rng.randint(0, 9999):04d}"
    hot_ids = {p["product_id"] for p in hot_products}
    events = []

    def append_event(event_type, product, delta_ms, duration_ms):
        nonlocal event_seq
        event_seq += 1
        events.append({
            "event_id": f"E{event_seq:09d}",
            "user_id": user["user_id"],
            "product_id": product["product_id"],
            "category_id": product["category_id"],
            "event_type": event_type,
            "event_time": base_ts + delta_ms,
            "page_duration_ms": duration_ms,
            "session_id": session_id,
            "device_type": user["device_type"],
            "city": user["city"],
            "client_ip": f"10.{rng.randint(0, 255)}.{rng.randint(0, 255)}.{rng.randint(1, 254)}",
            "properties": {
                "source": rng.choice(["home", "search", "recommend", "category", "cart"]),
                "page_no": rng.randint(1, 8),
                "is_hot_item": product["product_id"] in hot_ids,
            },
        })

    # 浏览 -> 点击 -> 加购 -> 下单 -> 支付 漏斗
    n_view = rng.randint(3, 6)
    cursor = 0
    for _ in range(n_view):
        p = pick_product(rng, products_by_cat["ALL"], hot_products)
        cursor += rng.randint(5000, 25000)
        append_event("view", p, cursor, rng.randint(800, 12000))
        if rng.random() < 0.42:
            cursor += rng.randint(1500, 6000)
            append_event("click", p, cursor, rng.randint(300, 8000))

    # 额外点击（热门商品倾斜的主要来源）
    if rng.random() < 0.30:
        p = pick_product(rng, products_by_cat["ALL"], hot_products)
        cursor += rng.randint(2000, 12000)
        append_event("click", p, cursor, rng.randint(300, 6000))

    # 选取一个主商品完成后续漏斗
    target = pick_product(rng, products_by_cat["ALL"], hot_products)
    cat_pool = products_by_cat[target["category_id"]]
    if rng.random() < 0.42:
        cursor += rng.randint(1000, 5000)
        append_event("cart", target, cursor, rng.randint(1000, 9000))
        if rng.random() < 0.55:
            cursor += rng.randint(2000, 15000)
            append_event("order", target, cursor, rng.randint(500, 5000))
            if rng.random() < 0.86:
                cursor += rng.randint(1000, 8000)
                append_event("pay", target, cursor, rng.randint(200, 3000))
    elif rng.random() < 0.18:
        # 同品类比价后再下单
        target2 = rng.choice(cat_pool)
        cursor += rng.randint(1000, 5000)
        append_event("cart", target2, cursor, rng.randint(1000, 9000))
        if rng.random() < 0.6:
            cursor += rng.randint(2000, 15000)
            append_event("order", target2, cursor, rng.randint(500, 5000))
            if rng.random() < 0.86:
                cursor += rng.randint(1000, 8000)
                append_event("pay", target2, cursor, rng.randint(200, 3000))
    return events


def inject_dirty(raw_lines, valid_records, ratio, rng):
    """按指定比例注入 6 类脏数据，覆盖去重/空值/异常值校验场景。"""
    n_dirty = max(1, int(len(valid_records) * ratio))
    dirty = []
    kinds = ["duplicate", "null_user", "bad_event", "bad_time", "negative_duration", "malformed_json"]
    for i in range(n_dirty):
        kind = kinds[i % len(kinds)]
        base = dict(rng.choice(valid_records))
        if kind == "duplicate":
            # 重复事件：event_id 与原始记录完全一致
            dirty.append(json.dumps(base, ensure_ascii=False))
        elif kind == "null_user":
            base["user_id"] = None
            dirty.append(json.dumps(base, ensure_ascii=False))
        elif kind == "bad_event":
            base["event_type"] = rng.choice(["unknown", "REFUND", "login", ""])
            dirty.append(json.dumps(base, ensure_ascii=False))
        elif kind == "bad_time":
            base["event_time"] = rng.choice([0, -1, 9999999999999999])
            dirty.append(json.dumps(base, ensure_ascii=False))
        elif kind == "negative_duration":
            base["page_duration_ms"] = rng.randint(-90000, -1)
            dirty.append(json.dumps(base, ensure_ascii=False))
        else:
            # 截断 JSON 制造解析失败
            s = json.dumps(base, ensure_ascii=False)
            dirty.append(s[: len(s) // 2])
    raw_lines.extend(dirty)
    return Counter(kinds[i % len(kinds)] for i in range(n_dirty))


def write_csv(path, fieldnames, rows):
    with open(path, "w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def main():
    args = parse_args()
    rng = random.Random(args.seed)
    start_day = date.fromisoformat(args.start_date)

    users, products, categories, hot_products = gen_dimensions(args, rng)
    products_by_cat = {"ALL": products}
    for c in categories:
        products_by_cat[c["category_id"]] = [
            p for p in products if p["category_id"] == c["category_id"]
        ]

    event_seq = 0
    valid_records = []
    # 按天、按用户循环，直到生成目标事件数
    for day_offset in range(args.days):
        for user in users:
            evs = make_events_for_user_day(
                rng, user, day_offset, start_day, products_by_cat, hot_products, event_seq
            )
            if evs:
                event_seq = int(evs[-1]["event_id"][1:])
                valid_records.extend(evs)

    # 过滤跨午夜溢出的日志，保证严格落在指定日期窗口内
    end_ts = int(datetime.combine(start_day + timedelta(days=args.days - 1),
                                  datetime.max.time(), tzinfo=CST).timestamp() * 1000)
    start_ts = int(datetime.combine(start_day, datetime.min.time(), tzinfo=CST).timestamp() * 1000)
    valid_records = [r for r in valid_records if start_ts <= r["event_time"] <= end_ts]
    # 均匀抽样到目标条数（而非按时间截断），保证每日流量分布不失真
    if len(valid_records) > args.target_events:
        valid_records = rng.sample(valid_records, args.target_events)
    valid_records.sort(key=lambda x: (x["event_time"], x["event_id"]))
    raw_lines = [json.dumps(r, ensure_ascii=False) for r in valid_records]
    dirty_counter = inject_dirty(raw_lines, valid_records, args.dirty_ratio, rng)

    os.makedirs(args.out_dir, exist_ok=True)
    os.makedirs(os.path.join(args.out_dir, "dim"), exist_ok=True)
    raw_path = os.path.join(args.out_dir, "behavior_logs.jsonl")
    # 脏数据插入后按随机位置打散，更贴近真实采集顺序
    rng.shuffle(raw_lines)
    with open(raw_path, "w", encoding="utf-8") as f:
        f.write("\n".join(raw_lines) + "\n")

    write_csv(os.path.join(args.out_dir, "dim", "dim_user.csv"),
              ["user_id", "user_name", "register_date", "gender", "age", "city", "device_type"], users)
    write_csv(os.path.join(args.out_dir, "dim", "dim_product.csv"),
              ["product_id", "product_name", "category_id", "brand", "price", "shelf_date"], products)
    write_csv(os.path.join(args.out_dir, "dim", "dim_category.csv"),
              ["category_id", "category_name", "parent_id"], categories)

    sample_dir = os.path.join(os.path.dirname(args.out_dir), "sample")
    os.makedirs(sample_dir, exist_ok=True)
    with open(raw_path, "r", encoding="utf-8") as fin, \
            open(os.path.join(sample_dir, "behavior_logs_sample.jsonl"), "w", encoding="utf-8") as fout:
        for _, line in zip(range(500), fin):
            fout.write(line)

    event_counter = Counter(r["event_type"] for r in valid_records)
    hot_ids = {p["product_id"] for p in hot_products}
    hot_clicks = sum(1 for r in valid_records
                     if r["event_type"] == "click" and r["product_id"] in hot_ids)
    total_clicks = sum(1 for r in valid_records if r["event_type"] == "click")
    summary = {
        "valid_events": len(valid_records),
        "dirty_events": sum(dirty_counter.values()),
        "total_lines": len(raw_lines),
        "dirty_breakdown": dict(dirty_counter),
        "event_type_distribution": dict(event_counter),
        "users": len(users),
        "products": len(products),
        "categories": len(categories),
        "hot_products": sorted(hot_ids),
        "hot_product_click_share": round(hot_clicks / max(total_clicks, 1), 4),
        "date_range": [start_day.isoformat(), (start_day + timedelta(days=args.days - 1)).isoformat()],
        "raw_file": raw_path,
    }
    with open(os.path.join(os.path.dirname(args.out_dir), "generate_summary.json"),
              "w", encoding="utf-8") as f:
        json.dump(summary, f, ensure_ascii=False, indent=2)
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
