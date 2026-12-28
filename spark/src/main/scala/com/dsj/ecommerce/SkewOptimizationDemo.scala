package com.dsj.ecommerce

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

/**
  * 数据倾斜优化对比示例：热门商品（P000001~P000003）承接 ~22% 点击流量。
  *
  * 对比两种实现：
  *  1) Naive：直接 groupBy("product_id").count()，单个 Reduce Task 处理热点 key；
  *  2) Salted：给热点 key 加随机盐 -> 第一阶段局部聚合 -> 去掉盐二次聚合，
  *     将单个热点 Task 打散到 N 个 Task 并行处理（配合 AQE 效果更佳）。
  *
  * 运行结果会输出两种方案的耗时与结果一致性校验。
  */
object SkewOptimizationDemo {

  def main(args: Array[String]): Unit = {
    val spark = SparkSessionUtils.create("SkewOptimizationDemo")
    import spark.implicits._
    val saltNum = SparkSessionUtils.config.getInt("spark.salt.num")

    val df = spark.table("ecom_dwd.dwd_user_behavior_detail")
      .where("event_type = 'click'")
      .select("product_id", "user_id")
      .repartition(200) // 模拟上游 200 个 shuffle 分区

    // 方案一：直接聚合（热点商品全部落到同一分区）
    val t0 = System.nanoTime()
    val naive = df.groupBy("product_id").agg(count("*").as("cnt")).cache()
    naive.count()
    val naiveMs = (System.nanoTime() - t0) / 1000000L

    // 方案二：加盐两阶段聚合
    val t1 = System.nanoTime()
    val salted = df
      .withColumn("salt", floor(rand() * lit(saltNum)))
      .groupBy("product_id", "salt")
      .agg(count("*").as("partial_cnt"))
      .groupBy("product_id")
      .agg(sum("partial_cnt").as("cnt"))
      .cache()
    salted.count()
    val saltedMs = (System.nanoTime() - t1) / 1000000L

    // 正确性校验：两阶段聚合结果与直接聚合完全一致
    val diffCount = naive.alias("a")
      .join(salted.alias("b"), $"a.product_id" === $"b.product_id", "full_outer")
      .filter(coalesce($"a.cnt", lit(0)) =!= coalesce($"b.cnt", lit(0))).count()

    println(s"[SkewOptimizationDemo] saltNum=$saltNum naive=${naiveMs}ms salted=${saltedMs}ms " +
      s"speedup=${naiveMs.toDouble / math.max(saltedMs, 1)}x diffRows=$diffCount")
    naive.unpersist()
    salted.unpersist()
    spark.stop()
  }
}
