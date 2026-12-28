-- ============================================================================
-- ODS 贴源层：商品信息快照
-- ============================================================================
USE ecom_ods;

CREATE EXTERNAL TABLE IF NOT EXISTS ods_product_info (
    product_id    STRING,
    product_name  STRING,
    category_id   STRING,
    brand         STRING,
    price         DECIMAL(10,2),
    shelf_date    STRING
)
PARTITIONED BY (dt STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/warehouse/ecommerce/ods/ods_product_info'
TBLPROPERTIES ('skip.header.line.count'='1');

-- 注册当日快照分区
ALTER TABLE ods_product_info ADD IF NOT EXISTS PARTITION (dt='${biz_date}')
LOCATION '/warehouse/ecommerce/ods/ods_product_info/dt=${biz_date}';
