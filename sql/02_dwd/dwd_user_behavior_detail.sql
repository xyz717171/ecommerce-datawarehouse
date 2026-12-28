-- ============================================================================
-- DWD 明细层：清洗后的用户行为明细事实表
-- 清洗规则：
--   1) 去重：按 event_id 分区，取 event_time 最新的一条（幂等重跑）
--   2) 空值处理：user_id/product_id/event_type/event_time 为空则剔除；
--      session_id/city/device_type 为空填充默认值 'UNKNOWN'
--   3) 异常值过滤：event_type 不在白名单、event_time 不在 [2020-01-01, 当前时间+1天]、
--      page_duration_ms < 0 或 > 3600000 的记录剔除
--   4) 标准化：毫秒时间戳转 timestamp，派生 dt/hh，properties 扁平化
-- ============================================================================
CREATE DATABASE IF NOT EXISTS ecom_dwd;
USE ecom_dwd;

DROP TABLE IF EXISTS dwd_user_behavior_detail;
CREATE TABLE dwd_user_behavior_detail (
    event_id          STRING COMMENT '事件ID（清洗后唯一）',
    user_id           STRING COMMENT '用户ID',
    product_id        STRING COMMENT '商品ID',
    category_id       STRING COMMENT '品类ID',
    event_type        STRING COMMENT '标准化事件类型 view/click/cart/order/pay',
    event_time        TIMESTAMP COMMENT '事件时间',
    event_ts          BIGINT COMMENT '事件毫秒时间戳',
    page_duration_ms  BIGINT COMMENT '页面停留时长(ms)',
    session_id        STRING COMMENT '会话ID',
    device_type       STRING COMMENT '终端类型',
    city              STRING COMMENT '城市',
    client_ip         STRING COMMENT '客户端IP',
    source            STRING COMMENT '流量来源',
    page_no           INT COMMENT '页面序号',
    is_hot_item       INT COMMENT '是否热门商品 1/0',
    etl_time          TIMESTAMP COMMENT 'ETL处理时间'
)
PARTITIONED BY (dt STRING COMMENT '行为日期 yyyy-MM-dd')
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY', 'orc.bloom.filter.columns'='event_id,user_id,product_id');

-- 调度参数：${biz_date} 为业务日期，例如 2026-12-28
INSERT OVERWRITE TABLE dwd_user_behavior_detail PARTITION (dt='${biz_date}')
WITH valid_src AS (
    -- 先做空值与异常值过滤，再按 event_id 去重，
    -- 避免脏数据（如越界时间戳）抢占去重窗口导致有效记录被误删
    SELECT *
    FROM ecom_ods.ods_user_behavior_log
    WHERE dt = '${biz_date}'
      AND event_id IS NOT NULL AND event_id <> ''
      AND user_id IS NOT NULL AND user_id <> ''
      AND product_id IS NOT NULL AND product_id <> ''
      AND event_type IS NOT NULL
      AND LOWER(TRIM(event_type)) IN ('view', 'click', 'cart', 'order', 'pay')
      AND event_time IS NOT NULL
      AND event_time >= 1577836800000                       -- 2020-01-01 00:00:00 UTC
      AND event_time <= UNIX_TIMESTAMP() * 1000 + 86400000  -- 不允许未来超过 1 天
      AND page_duration_ms IS NOT NULL
      AND page_duration_ms >= 0 AND page_duration_ms <= 3600000
),
dedup AS (
    SELECT *,
           ROW_NUMBER() OVER (
               PARTITION BY event_id
               ORDER BY event_time DESC, user_id DESC
           ) AS rn
    FROM valid_src
),
cleaned AS (
    SELECT
        event_id,
        user_id,
        product_id,
        category_id,
        LOWER(TRIM(event_type)) AS event_type,
        event_time,
        COALESCE(NULLIF(session_id, ''), 'UNKNOWN') AS session_id,
        COALESCE(NULLIF(device_type, ''), 'UNKNOWN') AS device_type,
        COALESCE(NULLIF(city, ''), 'UNKNOWN') AS city,
        client_ip,
        page_duration_ms,
        properties.source AS source,
        properties.page_no AS page_no,
        IF(properties.is_hot_item, 1, 0) AS is_hot_item
    FROM dedup
    WHERE rn = 1
)
SELECT
    event_id,
    user_id,
    product_id,
    category_id,
    event_type,
    FROM_UNIXTIME(CAST(event_time / 1000 AS BIGINT), 'yyyy-MM-dd HH:mm:ss') AS event_time,
    event_time AS event_ts,
    page_duration_ms,
    session_id,
    device_type,
    city,
    client_ip,
    COALESCE(source, 'UNKNOWN') AS source,
    page_no,
    is_hot_item,
    CURRENT_TIMESTAMP() AS etl_time
FROM cleaned;
