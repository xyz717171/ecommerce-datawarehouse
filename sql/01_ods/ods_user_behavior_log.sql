-- ============================================================================
-- ODS 贴源层：用户行为日志原始表（与 Flume 落地路径一一对应）
-- 存储格式：TEXTFILE + JsonSerDe，按 dt 分区，保留原始脏数据不清洗
-- ============================================================================
CREATE DATABASE IF NOT EXISTS ecom_ods;
USE ecom_ods;

DROP TABLE IF EXISTS ods_user_behavior_log;
CREATE EXTERNAL TABLE ods_user_behavior_log (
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

-- 加载指定日期分区（Flume 落地目录为 dt=yyyy-MM-dd）
ALTER TABLE ods_user_behavior_log ADD PARTITION (dt='2026-12-15')
LOCATION '/warehouse/ecommerce/ods/ods_user_behavior_log/dt=2026-12-15';
-- 生产环境由调度系统动态枚举分区，示例：
-- MSCK REPAIR TABLE ods_user_behavior_log;
