-- ============================================================================
-- ODS 贴源层：用户信息快照（由 Sqoop 从业务库 MySQL 每日全量导入）
-- ============================================================================
USE ecom_ods;

DROP TABLE IF EXISTS ods_user_info;
CREATE EXTERNAL TABLE ods_user_info (
    user_id        STRING,
    user_name      STRING,
    register_date  STRING,
    gender         STRING,
    age            INT,
    city           STRING,
    device_type    STRING
)
PARTITIONED BY (dt STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/warehouse/ecommerce/ods/ods_user_info'
TBLPROPERTIES ('skip.header.line.count'='1');

-- Sqoop 导入示例：
-- sqoop import --connect jdbc:mysql://mysql:3306/ecommerce \
--   --username root --password xxx --table user_info \
--   --target-dir /warehouse/ecommerce/ods/ods_user_info/dt=2026-12-28 \
--   --fields-terminated-by ',' --delete-target-dir -m 4
