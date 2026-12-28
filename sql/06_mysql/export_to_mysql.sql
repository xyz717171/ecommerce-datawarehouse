-- ============================================================================
-- Spark SQL 直接通过 JDBC 将 ADS 结果表写入 MySQL（幂等覆盖分区）
-- 等价命令：
-- spark-sql --jars mysql-connector-j-8.3.0.jar -f sql/06_mysql/export_to_mysql.sql
-- 说明：生产中使用 Spark DataFrameWriter.mode("overwrite") + 临时分区表，
--       避免 Hive 表直接创建 JDBC 外部表时的事务冲突。
-- ============================================================================
CREATE TEMPORARY VIEW ads_dau_dnu_mysql
USING org.apache.spark.sql.jdbc
OPTIONS (
  url "jdbc:mysql://localhost:3306/ecommerce_ads?useUnicode=true&characterEncoding=utf8&useSSL=false&serverTimezone=Asia/Shanghai",
  dbtable "ecommerce_ads.ads_dau_dnu",
  user "root",
  password "${MYSQL_PASSWORD}",
  driver "com.mysql.cj.jdbc.Driver"
);

INSERT OVERWRITE TABLE ads_dau_dnu_mysql
SELECT dt, dau, dnu, total_pv, pay_users, pay_amount, etl_time
FROM ecom_ads.ads_dau_dnu;

CREATE TEMPORARY VIEW ads_category_metrics_mysql
USING org.apache.spark.sql.jdbc
OPTIONS (
  url "jdbc:mysql://localhost:3306/ecommerce_ads?useUnicode=true&characterEncoding=utf8&useSSL=false&serverTimezone=Asia/Shanghai",
  dbtable "ecommerce_ads.ads_category_metrics",
  user "root",
  password "${MYSQL_PASSWORD}",
  driver "com.mysql.cj.jdbc.Driver"
);

INSERT OVERWRITE TABLE ads_category_metrics_mysql
SELECT dt, category_id, category_name, view_cnt, click_cnt, order_cnt, pay_cnt,
       click_rate, conversion_rate, repurchase_rate, order_user_cnt,
       repurchase_user_cnt, pay_amount, etl_time
FROM ecom_ads.ads_category_metrics;

CREATE TEMPORARY VIEW ads_user_retention_mysql
USING org.apache.spark.sql.jdbc
OPTIONS (
  url "jdbc:mysql://localhost:3306/ecommerce_ads?useUnicode=true&characterEncoding=utf8&useSSL=false&serverTimezone=Asia/Shanghai",
  dbtable "ecommerce_ads.ads_user_retention",
  user "root",
  password "${MYSQL_PASSWORD}",
  driver "com.mysql.cj.jdbc.Driver"
);

INSERT OVERWRITE TABLE ads_user_retention_mysql
SELECT cohort_date, cohort_size, d1_cnt, d1_rate, d7_cnt, d7_rate,
       d2_rate, d3_rate, d4_rate, d5_rate, d6_rate, etl_time
FROM ecom_ads.ads_user_retention;
