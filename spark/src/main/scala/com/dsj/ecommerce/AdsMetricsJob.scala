package com.dsj.ecommerce

import org.apache.spark.sql.SparkSession

/**
  * ADS 应用层核心指标计算 + MySQL 导出。
  *
  * 指标口径：
  *  - DAU：当日有效行为去重用户数；DNU：注册日=当日且当日活跃的用户数；
  *  - 品类点击率 CTR = click_cnt / view_cnt；
  *  - 品类转化率 CVR = pay_cnt / click_cnt；
  *  - 品类复购率 = 当日该品类下单用户中，截止当日累计支付>=2 次的用户占比；
  *  - 次日留存 D1 / 7日留存 D7 = 注册队列在第 1/7 天活跃用户数 / 队列规模。
  */
object AdsMetricsJob {

  def main(args: Array[String]): Unit = {
    val bizDate = if (args.nonEmpty) args(0) else "2026-12-28"
    val spark = SparkSessionUtils.create("AdsMetricsJob")

    // 1) DAU & DNU
    val dauDnu = spark.sql(
      """
        |SELECT dt,
        |       COUNT(DISTINCT user_id) AS dau,
        |       COUNT(DISTINCT IF(is_new_user=1, user_id, NULL)) AS dnu,
        |       SUM(view_cnt + click_cnt + cart_cnt + order_cnt + pay_cnt) AS total_pv,
        |       COUNT(DISTINCT IF(pay_cnt > 0, user_id, NULL)) AS pay_users,
        |       SUM(pay_amount) AS pay_amount,
        |       CURRENT_TIMESTAMP() AS etl_time
        |FROM ecom_dws.dws_user_daily_summary
        |GROUP BY dt ORDER BY dt
        |""".stripMargin)
    dauDnu.write.mode("overwrite").format("orc").saveAsTable("ecom_ads.ads_dau_dnu")
    SparkSessionUtils.writeToMysql(dauDnu, "ads_dau_dnu")

    // 2) 品类点击率、转化率、复购率
    spark.sql(
      s"""
         |CREATE OR REPLACE TEMP VIEW daily_order_user AS
         |SELECT '$bizDate' AS dt, category_id, user_id
         |FROM ecom_dwd.dwd_user_behavior_wide
         |WHERE dt = '$bizDate' AND event_type = 'order'
         |GROUP BY category_id, user_id
         |""".stripMargin)
    spark.sql(
      s"""
         |CREATE OR REPLACE TEMP VIEW category_repurchase AS
         |SELECT r.category_id, r.user_id
         |FROM ecom_dws.dws_user_product_repurchase r
         |JOIN daily_order_user o ON r.category_id = o.category_id AND r.user_id = o.user_id
         |WHERE r.dt = '$bizDate' AND r.is_repurchase = 1
         |GROUP BY r.category_id, r.user_id
         |""".stripMargin)

    val categoryMetrics = spark.sql(
      s"""
         |SELECT '$bizDate' AS dt, c.category_id, c.category_name,
         |       c.view_cnt, c.click_cnt, c.order_cnt, c.pay_cnt,
         |       ROUND(c.click_cnt / GREATEST(c.view_cnt, 1), 4)  AS click_rate,
         |       ROUND(c.pay_cnt / GREATEST(c.click_cnt, 1), 4)   AS conversion_rate,
         |       ROUND(COUNT(DISTINCT rp.user_id) / GREATEST(COUNT(DISTINCT o.user_id), 1), 4) AS repurchase_rate,
         |       COUNT(DISTINCT o.user_id) AS order_user_cnt,
         |       COUNT(DISTINCT rp.user_id) AS repurchase_user_cnt,
         |       c.pay_amount, CURRENT_TIMESTAMP() AS etl_time
         |FROM ecom_dws.dws_category_daily_summary c
         |LEFT JOIN daily_order_user o    ON c.category_id = o.category_id
         |LEFT JOIN category_repurchase rp ON c.category_id = rp.category_id
         |WHERE c.dt = '$bizDate'
         |GROUP BY c.category_id, c.category_name, c.view_cnt, c.click_cnt,
         |         c.order_cnt, c.pay_cnt, c.pay_amount
         |""".stripMargin)
    categoryMetrics.write.mode("overwrite").format("orc").saveAsTable("ecom_ads.ads_category_metrics")
    SparkSessionUtils.writeToMysql(categoryMetrics, "ads_category_metrics")

    // 3) 用户留存率（次日 / 7日）
    //    成熟度口径：仅当「注册日 + N 天」落在实际观测窗口 [min_dt, max_dt] 内才计算，
    //    窗口之外的日期输出 NULL 而非 0，避免未到期队列拉低均值（与 Hive / 本地验证一致）。
    val retention = spark.sql(
      s"""
         |WITH bounds AS (
         |  SELECT MIN(dt) AS min_dt, MAX(dt) AS max_dt
         |  FROM ecom_dws.dws_user_retention_daily
         |),
         |cohort AS (
         |  SELECT register_date AS cohort_date, COUNT(DISTINCT user_id) AS cohort_size
         |  FROM ecom_dim.dim_user WHERE dt = '$bizDate' GROUP BY register_date
         |),
         |active AS (
         |  SELECT register_date AS cohort_date,
         |         COUNT(DISTINCT IF(day_diff=1, user_id, NULL)) AS d1_cnt,
         |         COUNT(DISTINCT IF(day_diff=2, user_id, NULL)) AS d2_cnt,
         |         COUNT(DISTINCT IF(day_diff=3, user_id, NULL)) AS d3_cnt,
         |         COUNT(DISTINCT IF(day_diff=4, user_id, NULL)) AS d4_cnt,
         |         COUNT(DISTINCT IF(day_diff=5, user_id, NULL)) AS d5_cnt,
         |         COUNT(DISTINCT IF(day_diff=6, user_id, NULL)) AS d6_cnt,
         |         COUNT(DISTINCT IF(day_diff=7, user_id, NULL)) AS d7_cnt
         |  FROM ecom_dws.dws_user_retention_daily
         |  WHERE day_diff BETWEEN 1 AND 7 GROUP BY register_date
         |)
         |SELECT c.cohort_date, c.cohort_size,
         |       CASE WHEN DATE_ADD(TO_DATE(c.cohort_date), 1) BETWEEN TO_DATE(b.min_dt) AND TO_DATE(b.max_dt)
         |            THEN COALESCE(a.d1_cnt, 0) END AS d1_cnt,
         |       CASE WHEN DATE_ADD(TO_DATE(c.cohort_date), 1) BETWEEN TO_DATE(b.min_dt) AND TO_DATE(b.max_dt)
         |            THEN ROUND(COALESCE(a.d1_cnt, 0) / GREATEST(c.cohort_size, 1), 4) END AS d1_rate,
         |       CASE WHEN DATE_ADD(TO_DATE(c.cohort_date), 7) BETWEEN TO_DATE(b.min_dt) AND TO_DATE(b.max_dt)
         |            THEN COALESCE(a.d7_cnt, 0) END AS d7_cnt,
         |       CASE WHEN DATE_ADD(TO_DATE(c.cohort_date), 7) BETWEEN TO_DATE(b.min_dt) AND TO_DATE(b.max_dt)
         |            THEN ROUND(COALESCE(a.d7_cnt, 0) / GREATEST(c.cohort_size, 1), 4) END AS d7_rate,
         |       CASE WHEN DATE_ADD(TO_DATE(c.cohort_date), 2) BETWEEN TO_DATE(b.min_dt) AND TO_DATE(b.max_dt)
         |            THEN ROUND(COALESCE(a.d2_cnt, 0) / GREATEST(c.cohort_size, 1), 4) END AS d2_rate,
         |       CASE WHEN DATE_ADD(TO_DATE(c.cohort_date), 3) BETWEEN TO_DATE(b.min_dt) AND TO_DATE(b.max_dt)
         |            THEN ROUND(COALESCE(a.d3_cnt, 0) / GREATEST(c.cohort_size, 1), 4) END AS d3_rate,
         |       CASE WHEN DATE_ADD(TO_DATE(c.cohort_date), 4) BETWEEN TO_DATE(b.min_dt) AND TO_DATE(b.max_dt)
         |            THEN ROUND(COALESCE(a.d4_cnt, 0) / GREATEST(c.cohort_size, 1), 4) END AS d4_rate,
         |       CASE WHEN DATE_ADD(TO_DATE(c.cohort_date), 5) BETWEEN TO_DATE(b.min_dt) AND TO_DATE(b.max_dt)
         |            THEN ROUND(COALESCE(a.d5_cnt, 0) / GREATEST(c.cohort_size, 1), 4) END AS d5_rate,
         |       CASE WHEN DATE_ADD(TO_DATE(c.cohort_date), 6) BETWEEN TO_DATE(b.min_dt) AND TO_DATE(b.max_dt)
         |            THEN ROUND(COALESCE(a.d6_cnt, 0) / GREATEST(c.cohort_size, 1), 4) END AS d6_rate,
         |       CURRENT_TIMESTAMP() AS etl_time
         |FROM cohort c CROSS JOIN bounds b LEFT JOIN active a ON c.cohort_date = a.cohort_date
         |ORDER BY c.cohort_date
         |""".stripMargin)
    retention.write.mode("overwrite").format("orc").saveAsTable("ecom_ads.ads_user_retention")
    SparkSessionUtils.writeToMysql(retention, "ads_user_retention")

    println(s"[AdsMetricsJob] bizDate=$bizDate exported to MySQL")
    spark.stop()
  }
}
