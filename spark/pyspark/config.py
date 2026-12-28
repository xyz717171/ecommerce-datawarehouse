#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""PySpark 作业公共配置：SparkSession 构建与 MySQL 写出。"""

from pyspark.sql import SparkSession

ODS_DB = "ecom_ods"
DIM_DB = "ecom_dim"
DWD_DB = "ecom_dwd"
DWS_DB = "ecom_dws"
ADS_DB = "ecom_ads"
WAREHOUSE = "/warehouse/ecommerce"

MYSQL_URL = ("jdbc:mysql://localhost:3306/ecommerce_ads"
             "?useUnicode=true&characterEncoding=utf8&useSSL=false&serverTimezone=Asia/Shanghai")
MYSQL_USER = "root"
MYSQL_PASSWORD = "root"
SALT_NUM = 20


def build_spark(app_name: str, hive_support: bool = True) -> SparkSession:
    """创建开启 AQE / 倾斜 Join 优化 / 广播 Join 的 SparkSession。"""
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.shuffle.partitions", "200")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "5")
        .config("spark.sql.autoBroadcastJoinThreshold", str(64 * 1024 * 1024))
        .config("spark.sql.orc.compression.codec", "snappy")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.session.timeZone", "Asia/Shanghai")
    )
    if hive_support:
        builder.config("spark.sql.catalogImplementation", "hive").enableHiveSupport()
    return builder.getOrCreate()


def write_mysql(df, table: str) -> None:
    """幂等写入 MySQL（truncate + overwrite，避免重复调度产生重复数据）。"""
    (df.write.format("jdbc")
     .option("url", MYSQL_URL)
     .option("dbtable", f"ecommerce_ads.{table}")
     .option("user", MYSQL_USER)
     .option("password", MYSQL_PASSWORD)
     .option("driver", "com.mysql.cj.jdbc.Driver")
     .option("truncate", "true")
     .mode("overwrite")
     .save())
