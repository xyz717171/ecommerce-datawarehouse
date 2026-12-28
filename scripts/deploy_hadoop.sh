#!/usr/bin/env bash
# 集群一键部署与初始化脚本（在 Hadoop/Hive/Spark/MySQL 已启动的机器上执行）
set -euo pipefail
BIZ_DATE=${1:-2026-12-28}
BASE_DIR=$(cd "$(dirname "$0")/.." && pwd)
HIVE=/opt/module/hive/bin/hive

echo "[1/5] 初始化 HDFS 仓库目录"
hdfs dfs -mkdir -p /warehouse/ecommerce/{ods,dim,dwd,dws,ads}
hdfs dfs -mkdir -p /data/ecommerce/raw/spool
hdfs dfs -mkdir -p /warehouse/ecommerce/ods/ods_user_behavior_log/dt=${BIZ_DATE}

echo "[2/5] 装载 ODS 维度快照（CSV 表头需与 DDL 一致）"
hdfs dfs -put -f "${BASE_DIR}/data/raw/dim/dim_user.csv"       "/warehouse/ecommerce/ods/ods_user_info/dt=${BIZ_DATE}/"
hdfs dfs -put -f "${BASE_DIR}/data/raw/dim/dim_product.csv"    "/warehouse/ecommerce/ods/ods_product_info/dt=${BIZ_DATE}/"
hdfs dfs -put -f "${BASE_DIR}/data/raw/dim/dim_category.csv"   "/warehouse/ecommerce/ods/ods_category_info/dt=${BIZ_DATE}/"
hdfs dfs -put -f "${BASE_DIR}/data/raw/behavior_logs.jsonl" \
  "/warehouse/ecommerce/ods/ods_user_behavior_log/dt=${BIZ_DATE}/behavior.jsonl"

echo "[3/5] 执行 Hive 分层 DDL（ODS -> DIM -> DWD -> DWS -> ADS）"
for f in $(find "${BASE_DIR}/sql" -name '*.sql' | grep -v '06_mysql' | sort); do
  echo "  -> $f"
  "$HIVE" -f "$f" -hivevar biz_date="${BIZ_DATE}" 2>&1 | grep -E "FAILED|Error" && exit 1 || true
done

echo "[4/5] 初始化 MySQL 应用库"
mysql -uroot -proot < "${BASE_DIR}/sql/06_mysql/create_mysql_tables.sql"

echo "[5/5] 提交 Spark 作业并导出 ADS"
SPARK_JAR="${BASE_DIR}/spark/target/spark-ecommerce-dw-1.0.0.jar"
spark-submit --master yarn --deploy-mode cluster --class com.dsj.ecommerce.OdsToDwdJob "$SPARK_JAR" "$BIZ_DATE"
spark-submit --master yarn --deploy-mode cluster --class com.dsj.ecommerce.DwdToDwsJob "$SPARK_JAR" "$BIZ_DATE"
spark-submit --master yarn --deploy-mode cluster \
  --jars "${BASE_DIR}/spark/target/mysql-connector-java-8.0.33.jar" \
  --class com.dsj.ecommerce.AdsMetricsJob "$SPARK_JAR" "$BIZ_DATE"
echo "ALL DONE: ${BIZ_DATE}"
