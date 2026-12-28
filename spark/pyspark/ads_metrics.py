#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""ADS 应用层指标计算并导出 MySQL（PySpark 版）。"""
import sys
from pyspark.sql import functions as F
from config import build_spark, write_mysql


def main():
    biz_date = sys.argv[1] if len(sys.argv) > 1 else "2026-12-28"
    spark = build_spark("AdsMetricsJob-PySpark")

    dau_dnu = spark.sql("""
        SELECT dt,
               COUNT(DISTINCT user_id) AS dau,
               COUNT(DISTINCT IF(is_new_user=1, user_id, NULL)) AS dnu,
               SUM(view_cnt + click_cnt + cart_cnt + order_cnt + pay_cnt) AS total_pv,
               COUNT(DISTINCT IF(pay_cnt > 0, user_id, NULL)) AS pay_users,
               SUM(pay_amount) AS pay_amount,
               CURRENT_TIMESTAMP() AS etl_time
        FROM ecom_dws.dws_user_daily_summary GROUP BY dt ORDER BY dt
    """)
    dau_dnu.write.mode("overwrite").format("orc").saveAsTable("ecom_ads.ads_dau_dnu")
    write_mysql(dau_dnu, "ads_dau_dnu")

    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW daily_order_user AS
        SELECT category_id, user_id FROM ecom_dwd.dwd_user_behavior_wide
        WHERE dt = '{biz_date}' AND event_type = 'order' GROUP BY category_id, user_id
    """)
    spark.sql("""
        CREATE OR REPLACE TEMP VIEW category_repurchase AS
        SELECT r.category_id, r.user_id
        FROM ecom_dws.dws_user_product_repurchase r
        JOIN daily_order_user o ON r.category_id = o.category_id AND r.user_id = o.user_id
        WHERE r.is_repurchase = 1 GROUP BY r.category_id, r.user_id
    """)
    category_metrics = spark.sql(f"""
        SELECT '{biz_date}' AS dt, c.category_id, c.category_name,
               c.view_cnt, c.click_cnt, c.order_cnt, c.pay_cnt,
               ROUND(c.click_cnt / GREATEST(c.view_cnt, 1), 4) AS click_rate,
               ROUND(c.pay_cnt / GREATEST(c.click_cnt, 1), 4) AS conversion_rate,
               ROUND(COUNT(DISTINCT rp.user_id) / GREATEST(COUNT(DISTINCT o.user_id), 1), 4) AS repurchase_rate,
               COUNT(DISTINCT o.user_id) AS order_user_cnt,
               COUNT(DISTINCT rp.user_id) AS repurchase_user_cnt,
               c.pay_amount, CURRENT_TIMESTAMP() AS etl_time
        FROM ecom_dws.dws_category_daily_summary c
        LEFT JOIN daily_order_user o ON c.category_id = o.category_id
        LEFT JOIN category_repurchase rp ON c.category_id = rp.category_id
        WHERE c.dt = '{biz_date}'
        GROUP BY c.category_id, c.category_name, c.view_cnt, c.click_cnt,
                 c.order_cnt, c.pay_cnt, c.pay_amount
    """)
    category_metrics.write.mode("overwrite").format("orc").saveAsTable("ecom_ads.ads_category_metrics")
    write_mysql(category_metrics, "ads_category_metrics")

    # 成熟度口径与 Hive / Scala 版本一致：观测窗口之外的留存日输出 NULL 而非 0
    retention = spark.sql(f"""
        WITH bounds AS (
          SELECT MIN(dt) AS min_dt, MAX(dt) AS max_dt FROM ecom_dws.dws_user_retention_daily
        ),
        cohort AS (
          SELECT register_date AS cohort_date, COUNT(DISTINCT user_id) AS cohort_size
          FROM ecom_dim.dim_user WHERE dt = '{biz_date}' GROUP BY register_date
        ),
        active AS (
          SELECT register_date AS cohort_date,
                 COUNT(DISTINCT IF(day_diff=1, user_id, NULL)) AS d1_cnt,
                 COUNT(DISTINCT IF(day_diff=2, user_id, NULL)) AS d2_cnt,
                 COUNT(DISTINCT IF(day_diff=3, user_id, NULL)) AS d3_cnt,
                 COUNT(DISTINCT IF(day_diff=4, user_id, NULL)) AS d4_cnt,
                 COUNT(DISTINCT IF(day_diff=5, user_id, NULL)) AS d5_cnt,
                 COUNT(DISTINCT IF(day_diff=6, user_id, NULL)) AS d6_cnt,
                 COUNT(DISTINCT IF(day_diff=7, user_id, NULL)) AS d7_cnt
          FROM ecom_dws.dws_user_retention_daily
          WHERE day_diff BETWEEN 1 AND 7 GROUP BY register_date
        )
        SELECT c.cohort_date, c.cohort_size,
               CASE WHEN DATE_ADD(TO_DATE(c.cohort_date), 1) BETWEEN TO_DATE(b.min_dt) AND TO_DATE(b.max_dt)
                    THEN COALESCE(a.d1_cnt, 0) END AS d1_cnt,
               CASE WHEN DATE_ADD(TO_DATE(c.cohort_date), 1) BETWEEN TO_DATE(b.min_dt) AND TO_DATE(b.max_dt)
                    THEN ROUND(COALESCE(a.d1_cnt, 0) / GREATEST(c.cohort_size, 1), 4) END AS d1_rate,
               CASE WHEN DATE_ADD(TO_DATE(c.cohort_date), 7) BETWEEN TO_DATE(b.min_dt) AND TO_DATE(b.max_dt)
                    THEN COALESCE(a.d7_cnt, 0) END AS d7_cnt,
               CASE WHEN DATE_ADD(TO_DATE(c.cohort_date), 7) BETWEEN TO_DATE(b.min_dt) AND TO_DATE(b.max_dt)
                    THEN ROUND(COALESCE(a.d7_cnt, 0) / GREATEST(c.cohort_size, 1), 4) END AS d7_rate,
               CASE WHEN DATE_ADD(TO_DATE(c.cohort_date), 2) BETWEEN TO_DATE(b.min_dt) AND TO_DATE(b.max_dt)
                    THEN ROUND(COALESCE(a.d2_cnt, 0) / GREATEST(c.cohort_size, 1), 4) END AS d2_rate,
               CASE WHEN DATE_ADD(TO_DATE(c.cohort_date), 3) BETWEEN TO_DATE(b.min_dt) AND TO_DATE(b.max_dt)
                    THEN ROUND(COALESCE(a.d3_cnt, 0) / GREATEST(c.cohort_size, 1), 4) END AS d3_rate,
               CASE WHEN DATE_ADD(TO_DATE(c.cohort_date), 4) BETWEEN TO_DATE(b.min_dt) AND TO_DATE(b.max_dt)
                    THEN ROUND(COALESCE(a.d4_cnt, 0) / GREATEST(c.cohort_size, 1), 4) END AS d4_rate,
               CASE WHEN DATE_ADD(TO_DATE(c.cohort_date), 5) BETWEEN TO_DATE(b.min_dt) AND TO_DATE(b.max_dt)
                    THEN ROUND(COALESCE(a.d5_cnt, 0) / GREATEST(c.cohort_size, 1), 4) END AS d5_rate,
               CASE WHEN DATE_ADD(TO_DATE(c.cohort_date), 6) BETWEEN TO_DATE(b.min_dt) AND TO_DATE(b.max_dt)
                    THEN ROUND(COALESCE(a.d6_cnt, 0) / GREATEST(c.cohort_size, 1), 4) END AS d6_rate,
               CURRENT_TIMESTAMP() AS etl_time
        FROM cohort c CROSS JOIN bounds b
        LEFT JOIN active a ON c.cohort_date = a.cohort_date ORDER BY c.cohort_date
    """)
    retention.write.mode("overwrite").format("orc").saveAsTable("ecom_ads.ads_user_retention")
    write_mysql(retention, "ads_user_retention")
    print(f"[AdsMetricsJob] bizDate={biz_date} exported to MySQL")
    spark.stop()


if __name__ == "__main__":
    main()
