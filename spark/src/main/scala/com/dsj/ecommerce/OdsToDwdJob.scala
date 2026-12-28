package com.dsj.ecommerce

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

/**
  * ODS -> DWD 清洗与宽表构建作业。
  *
  * 执行示例：
  *   spark-submit --master yarn --class com.dsj.ecommerce.OdsToDwdJob \
  *     spark-ecommerce-dw-1.0.0.jar 2026-12-28
  */
object OdsToDwdJob {

  /** 显式 Schema，避免 Spark 自动推断将脏数据中的数字/空值类型判错。 */
  val behaviorSchema: StructType = StructType(Seq(
    StructField("event_id", StringType),
    StructField("user_id", StringType),
    StructField("product_id", StringType),
    StructField("category_id", StringType),
    StructField("event_type", StringType),
    StructField("event_time", LongType),
    StructField("page_duration_ms", LongType),
    StructField("session_id", StringType),
    StructField("device_type", StringType),
    StructField("city", StringType),
    StructField("client_ip", StringType),
    StructField("properties", StructType(Seq(
      StructField("source", StringType),
      StructField("page_no", IntegerType),
      StructField("is_hot_item", BooleanType)
    )))
  ))

  def main(args: Array[String]): Unit = {
    val bizDate = if (args.nonEmpty) args(0) else "2026-12-28"
    val spark = SparkSessionUtils.create("OdsToDwdJob")
    import spark.implicits._

    val raw = spark.read
      .schema(behaviorSchema)
      .json(s"/warehouse/ecommerce/ods/ods_user_behavior_log/dt=$bizDate")
      .withColumn("dt", lit(bizDate))

    val detail = clean(raw, bizDate, spark)
    detail.write.mode("overwrite").format("orc").option("compression", "snappy")
      .partitionBy("dt").saveAsTable("ecom_dwd.dwd_user_behavior_detail")

    val wide = buildWideTable(detail, bizDate, spark)
    wide.write.mode("overwrite").format("orc").option("compression", "snappy")
      .partitionBy("dt").saveAsTable("ecom_dwd.dwd_user_behavior_wide")

    println(s"[OdsToDwdJob] bizDate=$bizDate raw=${raw.count()} detail=${detail.count()} wide=${wide.count()}")
    spark.stop()
  }

  /**
    * 数据清洗：去重 + 空值处理 + 异常值过滤 + 标准化。
    * 用 Spark SQL 的 window 函数实现幂等去重（同一 event_id 仅保留最新一条）。
    */
  def clean(raw: DataFrame, bizDate: String, spark: SparkSession): DataFrame = {
    raw.createOrReplaceTempView("ods_behavior_raw")
    val minTs = SparkSessionUtils.config.getLong("clean.min-event-ts")
    val maxTs = System.currentTimeMillis() + 86400000L

    val sql =
      s"""
         |WITH valid_src AS (
         |  -- 先过滤非法记录再去重，避免脏数据抢占 event_id 去重窗口
         |  SELECT * FROM ods_behavior_raw
         |  WHERE event_id IS NOT NULL AND event_id <> ''
         |    AND user_id IS NOT NULL AND user_id <> ''
         |    AND product_id IS NOT NULL AND product_id <> ''
         |    AND event_type IS NOT NULL
         |    AND LOWER(TRIM(event_type)) IN ('view','click','cart','order','pay')
         |    AND event_time IS NOT NULL
         |    AND event_time >= $minTs AND event_time <= $maxTs
         |    AND page_duration_ms IS NOT NULL
         |    AND page_duration_ms >= 0 AND page_duration_ms <= 3600000
         |),
         |dedup AS (
         |  SELECT *, ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY event_time DESC) AS rn
         |  FROM valid_src
         |),
         |cleaned AS (
         |  SELECT
         |    event_id, user_id, product_id, category_id,
         |    LOWER(TRIM(event_type)) AS event_type, event_time, page_duration_ms,
         |    COALESCE(NULLIF(session_id, ''), 'UNKNOWN') AS session_id,
         |    COALESCE(NULLIF(device_type, ''), 'UNKNOWN') AS device_type,
         |    COALESCE(NULLIF(city, ''), 'UNKNOWN') AS city,
         |    client_ip, properties.source AS source,
         |    properties.page_no AS page_no,
         |    IF(properties.is_hot_item, 1, 0) AS is_hot_item
         |  FROM dedup WHERE rn = 1
         |)
         |SELECT
         |  event_id, user_id, product_id, category_id, event_type,
         |  TO_TIMESTAMP(CAST(event_time / 1000 AS BIGINT)) AS event_time,
         |  event_time AS event_ts,
         |  page_duration_ms, session_id, device_type, city, client_ip,
         |  COALESCE(source, 'UNKNOWN') AS source, page_no, is_hot_item,
         |  CURRENT_TIMESTAMP() AS etl_time, '$bizDate' AS dt
         |FROM cleaned
         |""".stripMargin
    spark.sql(sql)
  }

  /**
    * 事实表打宽：关联用户/商品/品类三个小维表。
    * 使用 BROADCAST hint 强制广播，避免大事实表被 shuffle。
    */
  def buildWideTable(detail: DataFrame, bizDate: String, spark: SparkSession): DataFrame = {
    detail.createOrReplaceTempView("dwd_detail")
    val dimUser = spark.table("ecom_dim.dim_user").where(col("dt") === bizDate)
      .select("user_id", "user_name", "register_date", "gender", "age")
    val dimProduct = spark.table("ecom_dim.dim_product").where(col("dt") === bizDate)
      .select("product_id", "product_name", "brand", "price")
    val dimCategory = spark.table("ecom_dim.dim_category").where(col("dt") === bizDate)
      .select("category_id", "category_name", "parent_id")

    dimUser.createOrReplaceTempView("dim_user_v")
    dimProduct.createOrReplaceTempView("dim_product_v")
    dimCategory.createOrReplaceTempView("dim_category_v")

    spark.sql(
      s"""
         |SELECT /*+ BROADCAST(u) BROADCAST(p) BROADCAST(c) */
         |  f.event_id, f.user_id, u.user_name, u.register_date, u.gender, u.age,
         |  f.city, f.device_type,
         |  IF(u.register_date = '$bizDate', 1, 0) AS is_new_user,
         |  f.product_id, p.product_name, p.brand, p.price,
         |  f.category_id, c.category_name, c.parent_id,
         |  f.event_type, f.event_time, f.event_ts, HOUR(f.event_time) AS hh,
         |  f.page_duration_ms, f.session_id, f.client_ip, f.source, f.page_no, f.is_hot_item,
         |  '$bizDate' AS dt
         |FROM dwd_detail f
         |LEFT JOIN dim_user_v u     ON f.user_id = u.user_id
         |LEFT JOIN dim_product_v p  ON f.product_id = p.product_id
         |LEFT JOIN dim_category_v c ON f.category_id = c.category_id
         |""".stripMargin)
  }
}
