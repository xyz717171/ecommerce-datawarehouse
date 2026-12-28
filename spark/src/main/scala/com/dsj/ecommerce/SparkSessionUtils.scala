package com.dsj.ecommerce

import com.typesafe.config.{Config, ConfigFactory}
import org.apache.spark.sql.{SparkSession, SaveMode}

/**
  * SparkSession 工厂与全局调优配置。
  *
  * 关键参数说明：
  *  - AQE（自适应查询执行）：运行时根据 shuffle 统计动态合并分区、自动拆分倾斜分区；
  *  - skewJoin.enabled：AQE 自动识别倾斜 join key 并对大分区加盐拆分；
  *  - autoBroadcastJoinThreshold：小维表（用户/商品/品类）强制走 Broadcast Join，避免 shuffle；
  *  - ORC + Snappy：高压缩比 + 列裁剪 + 谓词下推。
  */
object SparkSessionUtils {

  lazy val config: Config = ConfigFactory.load()

  def create(appName: String, hiveSupport: Boolean = true): SparkSession = {
    val builder = SparkSession.builder()
      .appName(appName)
      .config("spark.sql.shuffle.partitions", config.getInt("spark.shuffle.partitions"))
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
      .config("spark.sql.adaptive.skewJoin.enabled", "true")
      .config("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "5")
      .config("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "256MB")
      .config("spark.sql.autoBroadcastJoinThreshold", config.getString("spark.broadcast.threshold"))
      .config("spark.sql.files.maxPartitionBytes", "128MB")
      .config("spark.sql.parquet.compression.codec", "snappy")
      .config("spark.sql.orc.compression.codec", "snappy")
      // 动态分区覆盖：按 dt 增量写入时只覆盖本次涉及的 dt 分区，保留历史分区数据
      .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .config("spark.sql.session.timeZone", "Asia/Shanghai")

    if (hiveSupport) {
      builder.config("spark.sql.catalogImplementation", "hive")
        .config("hive.metastore.uris", config.getString("hive.metastore"))
        .enableHiveSupport()
    }
    builder.getOrCreate()
  }

  /** 将 ADS DataFrame 幂等写入 MySQL（truncate=true 保证重复调度不产生重复行）。 */
  def writeToMysql(df: org.apache.spark.sql.DataFrame, table: String): Unit = {
    df.write
      .format("jdbc")
      .option("url", config.getString("mysql.url"))
      .option("dbtable", s"ecommerce_ads.$table")
      .option("user", config.getString("mysql.user"))
      .option("password", config.getString("mysql.password"))
      .option("driver", "com.mysql.cj.jdbc.Driver")
      .option("truncate", "true")
      .mode(SaveMode.Overwrite)
      .save()
  }
}
