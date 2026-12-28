-- ============================================================================
-- ODS 贴源层：品类信息快照
-- ============================================================================
USE ecom_ods;

CREATE EXTERNAL TABLE IF NOT EXISTS ods_category_info (
    category_id    STRING,
    category_name  STRING,
    parent_id      STRING
)
PARTITIONED BY (dt STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/warehouse/ecommerce/ods/ods_category_info'
TBLPROPERTIES ('skip.header.line.count'='1');

-- 注册当日快照分区
ALTER TABLE ods_category_info ADD IF NOT EXISTS PARTITION (dt='${biz_date}')
LOCATION '/warehouse/ecommerce/ods/ods_category_info/dt=${biz_date}';
