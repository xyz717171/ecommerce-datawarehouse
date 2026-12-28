package com.dsj.ecommerce

import org.apache.spark.sql.SparkSession

/**
  * DWD -> DWS 轻度汇总层作业：生成用户日汇总、品类日汇总、复购特征与留存中间表。
  */
object DwdToDwsJob {

  def main(args: Array[String]): Unit = {
    val bizDate = if (args.nonEmpty) args(0) else "2026-12-28"
    val spark = SparkSessionUtils.create("DwdToDwsJob")
    spark.sql(s"USE ecom_dwd")

    val wide = spark.table("ecom_dwd.dwd_user_behavior_wide").where(s"dt = '$bizDate'")
    wide.createOrReplaceTempView("wide_today")

    // 1) 用户 × 日 汇总
    spark.sql(
      s"""
         |INSERT OVERWRITE TABLE ecom_dws.dws_user_daily_summary PARTITION (dt='$bizDate')
         |SELECT user_id,
         |       SUM(IF(event_type='view', 1, 0))  AS view_cnt,
         |       SUM(IF(event_type='click', 1, 0)) AS click_cnt,
         |       SUM(IF(event_type='cart', 1, 0))  AS cart_cnt,
         |       SUM(IF(event_type='order', 1, 0)) AS order_cnt,
         |       SUM(IF(event_type='pay', 1, 0))   AS pay_cnt,
         |       SUM(IF(event_type='pay', price, 0)) AS pay_amount,
         |       MIN(event_time) AS first_event_time,
         |       MAX(event_time) AS last_event_time,
         |       MAX(is_new_user) AS is_new_user,
         |       MAX(device_type) AS device_type
         |FROM wide_today GROUP BY user_id
         |""".stripMargin)

    // 2) 品类 × 日 汇总（热门品类存在倾斜，Spark AQE 自动拆分倾斜分区）
    spark.sql(
      s"""
         |INSERT OVERWRITE TABLE ecom_dws.dws_category_daily_summary PARTITION (dt='$bizDate')
         |SELECT category_id, MAX(category_name) AS category_name,
         |       SUM(IF(event_type='view', 1, 0))  AS view_cnt,
         |       SUM(IF(event_type='click', 1, 0)) AS click_cnt,
         |       SUM(IF(event_type='cart', 1, 0))  AS cart_cnt,
         |       SUM(IF(event_type='order', 1, 0)) AS order_cnt,
         |       SUM(IF(event_type='pay', 1, 0))   AS pay_cnt,
         |       COUNT(DISTINCT IF(event_type='click', user_id, NULL)) AS click_user_cnt,
         |       COUNT(DISTINCT IF(event_type='order', user_id, NULL)) AS order_user_cnt,
         |       COUNT(DISTINCT IF(event_type='pay', user_id, NULL))   AS pay_user_cnt,
         |       SUM(IF(event_type='pay', price, 0)) AS pay_amount
         |FROM wide_today GROUP BY category_id
         |""".stripMargin)

    // 3) 用户 × 品类累计支付特征（复购判定基础）
    spark.sql(
      s"""
         |INSERT OVERWRITE TABLE ecom_dws.dws_user_product_repurchase PARTITION (dt='$bizDate')
         |SELECT user_id, category_id, MAX(category_name) AS category_name,
         |       SUM(IF(event_type='order', 1, 0)) AS order_cnt,
         |       SUM(IF(event_type='pay', 1, 0))   AS pay_cnt,
         |       MIN(IF(event_type='pay', dt, NULL)) AS first_pay_dt,
         |       MAX(IF(event_type='pay', dt, NULL)) AS last_pay_dt,
         |       IF(SUM(IF(event_type='pay', 1, 0)) >= 2, 1, 0) AS is_repurchase
         |FROM ecom_dwd.dwd_user_behavior_wide
         |WHERE dt <= '$bizDate' AND event_type IN ('order','pay')
         |GROUP BY user_id, category_id
         |""".stripMargin)

    // 4) 留存中间表（活跃用户 × 注册队列日期差）
    spark.sql(
      s"""
         |INSERT OVERWRITE TABLE ecom_dws.dws_user_retention_daily PARTITION (dt='$bizDate')
         |SELECT a.user_id, u.register_date, a.dt AS active_date,
         |       DATEDIFF(a.dt, u.register_date) AS day_diff
         |FROM (SELECT DISTINCT user_id FROM ecom_dwd.dwd_user_behavior_detail WHERE dt='$bizDate') a
         |JOIN ecom_dim.dim_user u ON a.user_id = u.user_id AND u.dt = '$bizDate'
         |WHERE u.register_date <= '$bizDate'
         |""".stripMargin)

    println(s"[DwdToDwsJob] bizDate=$bizDate finished")
    spark.stop()
  }
}
