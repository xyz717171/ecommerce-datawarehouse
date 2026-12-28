#!/usr/bin/env bash
# ============================================================================
# 生产环境维度快照导入（Sqoop）：业务库 MySQL -> HDFS ODS 分区
#
# 说明：
#   - 课程演示环境没有业务库，deploy_hadoop.sh 使用生成器产出的快照 CSV 装载；
#     真实环境中用本脚本替代，写入路径与 ODS 外部表完全一致（dt=业务日期）。
#   - Sqoop 导出的文件无表头，脚本会关闭对应外部表的 skip.header.line.count。
#   - 分区注册由后续 deploy_hadoop.sh 中 sql/01_ods/*.sql 的
#     ALTER TABLE ... ADD IF NOT EXISTS PARTITION 完成。
#
# 用法：bash collect/sqoop_import_dims.sh 2026-12-28
# 可用环境变量覆盖：MYSQL_HOST / MYSQL_DB / MYSQL_USER / MYSQL_PASS / ODS
# ============================================================================
set -euo pipefail

BIZ_DATE=${1:-2026-12-28}
MYSQL_HOST=${MYSQL_HOST:-mysql}
MYSQL_DB=${MYSQL_DB:-ecommerce}
MYSQL_USER=${MYSQL_USER:-root}
MYSQL_PASS=${MYSQL_PASS:-root}
ODS=${ODS:-hdfs://nameservice1/warehouse/ecommerce/ods}
HIVE=${HIVE:-hive}

import_dim() {
  local table="$1" target="$2" columns="$3"
  echo "[sqoop] ${table} -> ${ODS}/${target}/dt=${BIZ_DATE}"
  sqoop import \
    --connect "jdbc:mysql://${MYSQL_HOST}:3306/${MYSQL_DB}?useSSL=false&characterEncoding=utf8" \
    --username "$MYSQL_USER" --password "$MYSQL_PASS" \
    --table "$table" --columns "$columns" \
    --target-dir "${ODS}/${target}/dt=${BIZ_DATE}" \
    --delete-target-dir --fields-terminated-by ',' --lines-terminated-by '\n' -m 4
  # Sqoop 输出无表头，关闭跳过首行属性
  "$HIVE" -e "ALTER TABLE ecom_ods.${target} SET TBLPROPERTIES('skip.header.line.count'='0');"
}

import_dim user_info     ods_user_info     user_id,user_name,register_date,gender,age,city,device_type
import_dim product_info  ods_product_info  product_id,product_name,category_id,brand,price,shelf_date
import_dim category_info ods_category_info category_id,category_name,parent_id

echo "[sqoop] 维度快照导入完成，请继续执行 deploy_hadoop.sh 完成分区注册与 ETL"
