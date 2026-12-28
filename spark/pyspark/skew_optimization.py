#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""热门商品数据倾斜优化对比：直接聚合 vs 加盐两阶段聚合（PySpark 版）。"""
import time
from pyspark.sql import functions as F
from config import build_spark, SALT_NUM


def main():
    spark = build_spark("SkewOptimizationDemo-PySpark")
    clicks = spark.table("ecom_dwd.dwd_user_behavior_detail") \
        .where("event_type = 'click'").select("product_id", "user_id").repartition(200)

    t0 = time.time()
    naive = clicks.groupBy("product_id").count().cache()
    naive.count()
    naive_ms = (time.time() - t0) * 1000

    t1 = time.time()
    salted = (clicks
              .withColumn("salt", F.floor(F.rand() * F.lit(SALT_NUM)))
              .groupBy("product_id", "salt").count()
              .groupBy("product_id").agg(F.sum("count").alias("cnt"))
              .cache())
    salted.count()
    salted_ms = (time.time() - t1) * 1000

    a = naive.alias("a").withColumnRenamed("count", "naive_cnt")
    b = salted.alias("b")
    diff = a.join(b, F.col("a.product_id") == F.col("b.product_id"), "full_outer") \
        .filter(F.coalesce("naive_cnt", F.lit(0)) != F.coalesce("cnt", F.lit(0))).count()

    print(f"[SkewOptimizationDemo] saltNum={SALT_NUM} naive={naive_ms:.0f}ms "
          f"salted={salted_ms:.0f}ms speedup={naive_ms / max(salted_ms, 1):.2f}x diffRows={diff}")
    naive.unpersist()
    salted.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
