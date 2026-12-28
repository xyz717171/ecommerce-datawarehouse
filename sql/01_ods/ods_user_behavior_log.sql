-- ============================================================================
-- ODS 贴源层：用户行为日志原始表（与 Flume 落地路径一一对应）
-- 存储格式：TEXTFILE + JsonSerDe，按 dt 分区，保留原始脏数据不清洗
-- ============================================================================
CREATE DATABASE IF NOT EXISTS ecom_ods;
USE ecom_ods;

CREATE EXTERNAL TABLE IF NOT EXISTS ods_user_behavior_log (
    event_id          STRING,                 -- 事件唯一ID（用于去重）
    user_id           STRING,                 -- 用户ID（可能为 NULL，DWD 层过滤）
    product_id        STRING,                 -- 商品ID
    category_id       STRING,                 -- 品类ID
    event_type        STRING,                 -- view/click/cart/order/pay（含非法值）
    event_time        BIGINT,                 -- 毫秒时间戳（含越界值）
    page_duration_ms  BIGINT,                 -- 页面停留毫秒（含负值）
    session_id        STRING,                 -- 会话ID
    device_type       STRING,                 -- 终端类型
    city              STRING,                 -- 城市
    client_ip         STRING,                 -- 客户端IP
    properties        STRUCT<source:STRING, page_no:INT, is_hot_item:BOOLEAN>
)
PARTITIONED BY (dt STRING)
ROW FORMAT SERDE 'org.apache.hive.hcatalog.data.JsonSerDe'
STORED AS TEXTFILE
LOCATION '/warehouse/ecommerce/ods/ods_user_behavior_log'
TBLPROPERTIES ('compression.codec'='org.apache.hadoop.io.compress.GzipCodec');

-- 注册当日分区（Flume 落地目录为 dt=yyyy-MM-dd，与 HDFS 路径保持一致）
-- 通过 hivevar 传入 biz_date；IF NOT EXISTS 保证每日重复执行不报错、不删除历史分区
ALTER TABLE ods_user_behavior_log ADD IF NOT EXISTS PARTITION (dt='${biz_date}')
LOCATION '/warehouse/ecommerce/ods/ods_user_behavior_log/dt=${biz_date}';
