-- ============================================================================
-- ODS 贴源层：用户信息快照（由 Sqoop 从业务库 MySQL 每日全量导入）
-- ============================================================================
USE ecom_ods;

CREATE EXTERNAL TABLE IF NOT EXISTS ods_user_info (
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

-- 注册当日快照分区（数据由 Sqoop / 生成器装载至该目录）
ALTER TABLE ods_user_info ADD IF NOT EXISTS PARTITION (dt='${biz_date}')
LOCATION '/warehouse/ecommerce/ods/ods_user_info/dt=${biz_date}';

-- Sqoop 导入示例：
-- sqoop import --connect jdbc:mysql://mysql:3306/ecommerce \
--   --username root --password xxx --table user_info \
--   --target-dir /warehouse/ecommerce/ods/ods_user_info/dt=${biz_date} \
--   --fields-terminated-by ',' --delete-target-dir -m 4
