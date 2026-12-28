#!/usr/bin/env bash
# ============================================================================
# 集群一键部署与初始化脚本（Hadoop / Hive / Spark / MySQL 已启动）
#
# 用法：
#   bash scripts/deploy_hadoop.sh all           # 按拆分出的全部日期顺序处理（2026-12-15 ~ 2026-12-28）
#   bash scripts/deploy_hadoop.sh 2026-12-28    # 只处理某一天（等价于调度系统每日 T+1 跑一次）
#
# 处理流程（每个业务日期）：
#   1) 维度快照 CSV 装载到 HDFS ODS 目录
#   2) 行为日志经 Flume（spooldir -> File Channel -> HDFS）采集到 ODS 目录；
#      未安装 Flume 时自动降级为 hdfs dfs -put（日志中有明确提示）
#   3) Hive 执行 ODS 建表/注册分区 -> DIM 快照 -> DWD 清洗与宽表 -> DWS 轻度汇总
#   4) 全部日期跑完后执行 ADS 指标（Hive 版本），再由 Spark（AdsMetricsJob）
#      用 Spark SQL 重算 ADS 并导出 MySQL（两套等价实现，可互为口径校验）
#
# 可覆盖的环境变量：
#   HIVE=/opt/module/hive/bin/hive  FLUME_HOME=/opt/module/flume
#   SPARK_SUBMIT=spark-submit       HDFS_URI=hdfs://nameservice1
#   MYSQL_CMD="mysql -uroot -proot"
# ============================================================================
set -euo pipefail

ARG=${1:-all}
BASE_DIR=$(cd "$(dirname "$0")/.." && pwd)
HIVE=${HIVE:-hive}
FLUME_HOME=${FLUME_HOME:-/opt/module/flume}
SPARK_SUBMIT=${SPARK_SUBMIT:-spark-submit}
HDFS_URI=${HDFS_URI:-hdfs://nameservice1}
MYSQL_CMD=${MYSQL_CMD:-mysql -uroot -proot}
ODS=${HDFS_URI}/warehouse/ecommerce/ods
SPARK_JAR=${BASE_DIR}/spark/target/spark-ecommerce-dw-1.0.0.jar

log() { echo "[$(date '+%H:%M:%S')] $*"; }

hive_file() {  # $1 = sql 文件, $2 = 业务日期
  log "hive -f ${1#${BASE_DIR}/} (biz_date=$2)"
  "$HIVE" -f "$1" -hivevar biz_date="$2"
}

# ---------------------------------------------------------------------------
# Flume 单日采集：复制到 spooldir，按模板生成当日配置（固定 dt 分区、缩短滚动间隔），
# 等待 HDFS 上出现已关闭（非 .tmp）的当日文件后停止 agent
# ---------------------------------------------------------------------------
collect_with_flume() {
  local biz="$1" src="$2"
  local spool="${BASE_DIR}/data/spool/${biz}"
  local chk_dir="${BASE_DIR}/data/flume/checkpoint/${biz}"
  local data_dir="${BASE_DIR}/data/flume/data/${biz}"
  local log_file="${BASE_DIR}/data/spool/flume-${biz}.log"
  local conf="${BASE_DIR}/data/spool/flume-${biz}.conf"
  rm -rf "$spool"
  mkdir -p "$spool" "$chk_dir" "$data_dir"
  cp "$src" "${spool}/behavior-${biz}.jsonl"

  # 由 collect/flume-conf.properties 模板派生当日配置
  sed -e "s#^agent1.sources.r1.spoolDir = .*#agent1.sources.r1.spoolDir = ${spool}#" \
      -e "s#^agent1.channels.c1.checkpointDir = .*#agent1.channels.c1.checkpointDir = ${chk_dir}#" \
      -e "s#^agent1.channels.c1.dataDirs = .*#agent1.channels.c1.dataDirs = ${data_dir}#" \
      -e "s#^agent1.sinks.k1.hdfs.path = .*#agent1.sinks.k1.hdfs.path = ${ODS}/ods_user_behavior_log/dt=${biz}#" \
      -e "s#^agent1.sinks.k1.hdfs.rollInterval = .*#agent1.sinks.k1.hdfs.rollInterval = 10#" \
      "${BASE_DIR}/collect/flume-conf.properties" > "$conf"

  log "Flume 采集 ${biz} -> ${ODS}/ods_user_behavior_log/dt=${biz}（日志：${log_file}）"
  "$FLUME_HOME/bin/flume-ng" agent -n agent1 -c "$FLUME_HOME/conf" -f "$conf" \
      -Dflume.root.logger=INFO,LOGFILE -Dflume.log.dir="${BASE_DIR}/data/spool" \
      > "$log_file" 2>&1 &
  local pid=$!
  local ok=0
  for _ in $(seq 1 40); do
    if hdfs dfs -ls "${ODS}/ods_user_behavior_log/dt=${biz}" 2>/dev/null \
        | grep "behavior-" | grep -vq "\.tmp"; then
      ok=1
      break
    fi
    sleep 3
  done
  kill "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
  if [ "$ok" -ne 1 ]; then
    echo "Flume 采集超时：请检查 ${log_file}（常见原因：HDFS_URI 配置、NameNode 未就绪、Flume 无写权限）" >&2
    exit 1
  fi
}

# ---------------------------------------------------------------------------
# 0) 准备数据：缺失时生成 12 万条日志，并按事件日期拆分
# ---------------------------------------------------------------------------
cd "$BASE_DIR"
if [ ! -f data/raw/behavior_logs.jsonl ]; then
  log "未找到原始日志，调用生成器生成 120,000 条"
  python data-generator/generate_behavior_logs.py --target-events 120000
fi
if [ ! -f data/raw/behavior_logs/split_summary.json ]; then
  log "按事件日期拆分日志（生成 data/raw/behavior_logs/dt=YYYY-MM-DD/behavior.jsonl）"
  python scripts/split_logs_by_date.py
fi

if [ "$ARG" = "all" ]; then
  DATES=$(ls data/raw/behavior_logs | sed -n 's/^dt=//p' | sort)
else
  DATES="$ARG"
fi
if [ -z "$DATES" ]; then
  echo "没有可处理的业务日期：请先执行 python scripts/split_logs_by_date.py" >&2
  exit 1
fi
log "待处理日期：$(echo "$DATES" | tr '\n' ' ')"

# ---------------------------------------------------------------------------
# 1) 初始化 HDFS 目录
# ---------------------------------------------------------------------------
log "初始化 HDFS 仓库目录"
hdfs dfs -mkdir -p "${ODS}/ods_user_behavior_log" "${ODS}/ods_user_info" \
  "${ODS}/ods_product_info" "${ODS}/ods_category_info"

HAVE_FLUME=0
[ -x "${FLUME_HOME}/bin/flume-ng" ] && HAVE_FLUME=1
if [ "$HAVE_FLUME" -ne 1 ]; then
  log "未检测到 ${FLUME_HOME}/bin/flume-ng，本次降级为 hdfs dfs -put 直接装载（采集配置仍保留在 collect/flume-conf.properties）"
fi

# ---------------------------------------------------------------------------
# 2) 按日期递增顺序处理：导入维表 -> 采集日志 -> Hive ODS/DIM/DWD/DWS
#    日期必须递增：复购特征（dt <= 当日）与留存中间表依赖历史分区
# ---------------------------------------------------------------------------
for BIZ_DATE in $DATES; do
  DAY_FILE="${BASE_DIR}/data/raw/behavior_logs/dt=${BIZ_DATE}/behavior.jsonl"
  [ -f "$DAY_FILE" ] || { echo "缺少 ${DAY_FILE}，请先执行 python scripts/split_logs_by_date.py" >&2; exit 1; }

  log "==================== 业务日期 ${BIZ_DATE} ===================="

  # 2.1 维度快照装载（生产环境由 collect/sqoop_import_dims.sh 从业务库导入）
  for dim in dim_user dim_product dim_category; do
    case "$dim" in
      dim_user)     tbl=ods_user_info ;;
      dim_product)  tbl=ods_product_info ;;
      dim_category) tbl=ods_category_info ;;
    esac
    hdfs dfs -mkdir -p "${ODS}/${tbl}/dt=${BIZ_DATE}"
    hdfs dfs -put -f "${BASE_DIR}/data/raw/dim/${dim}.csv" "${ODS}/${tbl}/dt=${BIZ_DATE}/"
  done

  # 2.2 行为日志采集（Flume 优先，缺失时降级直传）
  if [ "$HAVE_FLUME" -eq 1 ]; then
    collect_with_flume "$BIZ_DATE" "$DAY_FILE"
  else
    hdfs dfs -mkdir -p "${ODS}/ods_user_behavior_log/dt=${BIZ_DATE}"
    hdfs dfs -put -f "$DAY_FILE" "${ODS}/ods_user_behavior_log/dt=${BIZ_DATE}/behavior-${BIZ_DATE}.jsonl"
  fi

  # 2.3 Hive 分层建模与 ETL（SQL 已改造为幂等：CREATE IF NOT EXISTS + 按分区覆盖写）
  for f in "${BASE_DIR}"/sql/01_ods/*.sql; do hive_file "$f" "$BIZ_DATE"; done
  for f in "${BASE_DIR}"/sql/03_dim/*.sql; do hive_file "$f" "$BIZ_DATE"; done
  for f in "${BASE_DIR}"/sql/02_dwd/*.sql; do hive_file "$f" "$BIZ_DATE"; done
  for f in "${BASE_DIR}"/sql/04_dws/*.sql; do hive_file "$f" "$BIZ_DATE"; done
done

LAST_DATE=$(echo "$DATES" | tail -1)

# ---------------------------------------------------------------------------
# 3) ADS 指标（Hive 版本，需全部日期的 DWS 分区就绪）
# ---------------------------------------------------------------------------
log "==================== ADS 指标（基准日期 ${LAST_DATE}） ===================="
for f in "${BASE_DIR}"/sql/05_ads/*.sql; do hive_file "$f" "$LAST_DATE"; done

# ---------------------------------------------------------------------------
# 4) 初始化 MySQL 并导出 ADS（Spark SQL 计算 + JDBC 幂等写入）
# ---------------------------------------------------------------------------
log "初始化 MySQL 应用库表"
$MYSQL_CMD < "${BASE_DIR}/sql/06_mysql/create_mysql_tables.sql"

log "提交 Spark AdsMetricsJob（Spark SQL 重算 ADS 并导出 MySQL）"
"$SPARK_SUBMIT" --master yarn --deploy-mode cluster \
  --class com.dsj.ecommerce.AdsMetricsJob "$SPARK_JAR" "$LAST_DATE"

log "ALL DONE: 业务日期最大值 ${LAST_DATE}，MySQL ecommerce_ads.ads_* 已刷新"
