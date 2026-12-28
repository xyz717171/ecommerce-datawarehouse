#!/usr/bin/env bash
# 简易 crontab 调度入口（无 DolphinScheduler/Azkaban 环境时使用）
# 每日 02:30 处理前一日数据：
#   30 2 * * * bash /opt/ecommerce/scheduler/crontab_scheduler.sh $(date -d "yesterday" +%Y-%m-%d) >> /opt/ecommerce/logs/cron.log 2>&1
set -euo pipefail
BIZ_DATE=${1:-$(date -d "yesterday" +%Y-%m-%d)}
BASE_DIR=${BASE_DIR:-/opt/ecommerce}
JAR=${BASE_DIR}/jars/spark-ecommerce-dw-1.0.0.jar

echo "=== start offline DW for ${BIZ_DATE} at $(date) ==="
bash "${BASE_DIR}/scripts/ods_load.sh" "${BIZ_DATE}"
spark-submit --master yarn --deploy-mode cluster --class com.dsj.ecommerce.OdsToDwdJob "${JAR}" "${BIZ_DATE}"
spark-submit --master yarn --deploy-mode cluster --class com.dsj.ecommerce.DwdToDwsJob "${JAR}" "${BIZ_DATE}"
spark-submit --master yarn --deploy-mode cluster \
  --jars "${BASE_DIR}/jars/mysql-connector-java-8.0.33.jar" \
  --class com.dsj.ecommerce.AdsMetricsJob "${JAR}" "${BIZ_DATE}"
echo "=== finished offline DW for ${BIZ_DATE} at $(date) ==="
