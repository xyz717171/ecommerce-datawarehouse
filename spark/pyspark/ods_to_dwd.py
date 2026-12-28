#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
ODS -> DWD：行为日志清洗（去重/空值/异常值）+ 维度打宽（PySpark 版）。
用法：spark-submit --master yarn spark/pyspark/ods_to_dwd.py 2026-12-28
"""
import sys
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType, IntegerType, BooleanType
)
from config import build_spark, WAREHOUSE, DWD_DB

BEHAVIOR_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("user_id", StringType()),
    StructField("product_id", StringType()),
    StructField("category_id", StringType()),
    StructField("event_type", StringType()),
    StructField("event_time", LongType()),
    StructField("page_duration_ms", LongType()),
    StructField("session_id", StringType()),
    StructField("device_type", StringType()),
    StructField("city", StringType()),
    StructField("client_ip", StringType()),
    StructField("properties", StructType([
        StructField("source", StringType()),
        StructField("page_no", IntegerType()),
        StructField("is_hot_item", BooleanType()),
    ])),
])

MIN_EVENT_TS = 1577836800000  # 2020-01-01 00:00:00 UTC
VALID_EVENTS = ("view", "click", "cart", "order", "pay")


def clean(raw, biz_date, spark):
    """执行清洗规则并派生标准化字段。"""
    raw.createOrReplaceTempView("ods_behavior_raw")
    max_ts = int(spark.sql("SELECT unix_timestamp() * 1000 + 86400000").first()[0])
    return spark.sql(f"""
        WITH valid_src AS (
            SELECT * FROM ods_behavior_raw
            WHERE event_id IS NOT NULL AND event_id <> ''
              AND user_id IS NOT NULL AND user_id <> ''
              AND product_id IS NOT NULL AND product_id <> ''
              AND event_type IS NOT NULL
              AND LOWER(TRIM(event_type)) IN ('view','click','cart','order','pay')
              AND event_time IS NOT NULL
              AND event_time >= {MIN_EVENT_TS} AND event_time <= {max_ts}
              AND page_duration_ms IS NOT NULL
              AND page_duration_ms >= 0 AND page_duration_ms <= 3600000
        ),
        dedup AS (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY event_time DESC) AS rn
            FROM valid_src
        ),
        cleaned AS (
            SELECT event_id, user_id, product_id, category_id,
                   LOWER(TRIM(event_type)) AS event_type,
                   event_time, page_duration_ms,
                   COALESCE(NULLIF(session_id, ''), 'UNKNOWN') AS session_id,
                   COALESCE(NULLIF(device_type, ''), 'UNKNOWN') AS device_type,
                   COALESCE(NULLIF(city, ''), 'UNKNOWN') AS city,
                   client_ip, properties.source AS source,
                   properties.page_no AS page_no,
                   IF(properties.is_hot_item, 1, 0) AS is_hot_item
            FROM dedup WHERE rn = 1
        )
        SELECT event_id, user_id, product_id, category_id, event_type,
               TO_TIMESTAMP(CAST(event_time / 1000 AS BIGINT)) AS event_time,
               event_time AS event_ts, page_duration_ms, session_id,
               device_type, city, client_ip,
               COALESCE(source, 'UNKNOWN') AS source, page_no, is_hot_item,
               CURRENT_TIMESTAMP() AS etl_time, '{biz_date}' AS dt
        FROM cleaned
    """)


def build_wide(detail, biz_date, spark):
    """ Broadcast Join 打宽事实表。"""
    detail.createOrReplaceTempView("dwd_detail")
    spark.table("ecom_dim.dim_user").where(F.col("dt") == biz_date) \
        .select("user_id", "user_name", "register_date", "gender", "age") \
        .createOrReplaceTempView("dim_user_v")
    spark.table("ecom_dim.dim_product").where(F.col("dt") == biz_date) \
        .select("product_id", "product_name", "brand", "price") \
        .createOrReplaceTempView("dim_product_v")
    spark.table("ecom_dim.dim_category").where(F.col("dt") == biz_date) \
        .select("category_id", "category_name", "parent_id") \
        .createOrReplaceTempView("dim_category_v")
    return spark.sql(f"""
        SELECT /*+ BROADCAST(u) BROADCAST(p) BROADCAST(c) */
          f.event_id, f.user_id, u.user_name, u.register_date, u.gender, u.age,
          f.city, f.device_type, IF(u.register_date = '{biz_date}', 1, 0) AS is_new_user,
          f.product_id, p.product_name, p.brand, p.price,
          f.category_id, c.category_name, c.parent_id,
          f.event_type, f.event_time, f.event_ts, HOUR(f.event_time) AS hh,
          f.page_duration_ms, f.session_id, f.client_ip, f.source, f.page_no,
          f.is_hot_item, '{biz_date}' AS dt
        FROM dwd_detail f
        LEFT JOIN dim_user_v u ON f.user_id = u.user_id
        LEFT JOIN dim_product_v p ON f.product_id = p.product_id
        LEFT JOIN dim_category_v c ON f.category_id = c.category_id
    """)


def main():
    biz_date = sys.argv[1] if len(sys.argv) > 1 else "2026-12-28"
    spark = build_spark("OdsToDwdJob-PySpark")
    raw = spark.read.schema(BEHAVIOR_SCHEMA).json(
        f"{WAREHOUSE}/ods/ods_user_behavior_log/dt={biz_date}"
    )
    detail = clean(raw, biz_date, spark)
    detail.write.mode("overwrite").format("orc").option("compression", "snappy") \
        .partitionBy("dt").saveAsTable(f"{DWD_DB}.dwd_user_behavior_detail")
    wide = build_wide(detail, biz_date, spark)
    wide.write.mode("overwrite").format("orc").option("compression", "snappy") \
        .partitionBy("dt").saveAsTable(f"{DWD_DB}.dwd_user_behavior_wide")
    print(f"[OdsToDwdJob] bizDate={biz_date} raw={raw.count()} detail={detail.count()} wide={wide.count()}")
    spark.stop()


if __name__ == "__main__":
    main()
