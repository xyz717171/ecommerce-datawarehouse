#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""DWD -> DWS 轻度汇总层（PySpark 版）。"""
import sys
from pyspark.sql import functions as F
from config import build_spark

VALID_EVENTS = ("view", "click", "cart", "order", "pay")


def main():
    biz_date = sys.argv[1] if len(sys.argv) > 1 else "2026-12-28"
    spark = build_spark("DwdToDwsJob-PySpark")
    wide = spark.table("ecom_dwd.dwd_user_behavior_wide").where(F.col("dt") == biz_date)
    wide.createOrReplaceTempView("wide_today")

    spark.sql(f"""
        INSERT OVERWRITE TABLE ecom_dws.dws_user_daily_summary PARTITION (dt='{biz_date}')
        SELECT user_id,
               SUM(IF(event_type='view', 1, 0)) AS view_cnt,
               SUM(IF(event_type='click', 1, 0)) AS click_cnt,
               SUM(IF(event_type='cart', 1, 0)) AS cart_cnt,
               SUM(IF(event_type='order', 1, 0)) AS order_cnt,
               SUM(IF(event_type='pay', 1, 0)) AS pay_cnt,
               SUM(IF(event_type='pay', price, 0)) AS pay_amount,
               MIN(event_time) AS first_event_time,
               MAX(event_time) AS last_event_time,
               MAX(is_new_user) AS is_new_user,
               MAX(device_type) AS device_type
        FROM wide_today GROUP BY user_id
    """)

    spark.sql(f"""
        INSERT OVERWRITE TABLE ecom_dws.dws_category_daily_summary PARTITION (dt='{biz_date}')
        SELECT category_id, MAX(category_name) AS category_name,
               SUM(IF(event_type='view', 1, 0)) AS view_cnt,
               SUM(IF(event_type='click', 1, 0)) AS click_cnt,
               SUM(IF(event_type='cart', 1, 0)) AS cart_cnt,
               SUM(IF(event_type='order', 1, 0)) AS order_cnt,
               SUM(IF(event_type='pay', 1, 0)) AS pay_cnt,
               COUNT(DISTINCT IF(event_type='click', user_id, NULL)) AS click_user_cnt,
               COUNT(DISTINCT IF(event_type='order', user_id, NULL)) AS order_user_cnt,
               COUNT(DISTINCT IF(event_type='pay', user_id, NULL)) AS pay_user_cnt,
               SUM(IF(event_type='pay', price, 0)) AS pay_amount
        FROM wide_today GROUP BY category_id
    """)

    spark.sql(f"""
        INSERT OVERWRITE TABLE ecom_dws.dws_user_product_repurchase PARTITION (dt='{biz_date}')
        SELECT user_id, category_id, MAX(category_name) AS category_name,
               SUM(IF(event_type='order', 1, 0)) AS order_cnt,
               SUM(IF(event_type='pay', 1, 0)) AS pay_cnt,
               MIN(IF(event_type='pay', dt, NULL)) AS first_pay_dt,
               MAX(IF(event_type='pay', dt, NULL)) AS last_pay_dt,
               IF(SUM(IF(event_type='pay', 1, 0)) >= 2, 1, 0) AS is_repurchase
        FROM ecom_dwd.dwd_user_behavior_wide
        WHERE dt <= '{biz_date}' AND event_type IN ('order','pay')
        GROUP BY user_id, category_id
    """)

    spark.sql(f"""
        INSERT OVERWRITE TABLE ecom_dws.dws_user_retention_daily PARTITION (dt='{biz_date}')
        SELECT a.user_id, u.register_date, a.dt AS active_date,
               DATEDIFF(a.dt, u.register_date) AS day_diff
        FROM (SELECT DISTINCT user_id FROM ecom_dwd.dwd_user_behavior_detail WHERE dt='{biz_date}') a
        JOIN ecom_dim.dim_user u ON a.user_id = u.user_id AND u.dt = '{biz_date}'
        WHERE u.register_date <= '{biz_date}'
    """)
    print(f"[DwdToDwsJob] bizDate={biz_date} finished")
    spark.stop()


if __name__ == "__main__":
    main()
